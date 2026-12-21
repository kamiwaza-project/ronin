//! `job status`: the job list without an ID; with one, the job view, or its
//! `-json`/`-t` aggregate (`docs/protocol/cli.md`, "`job status <id>`").

use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::{Value, json};

use ronin_api::Client;
use tokio::runtime::Runtime;

use super::{
    ERR_JOB_STATUS_ARGS, ERR_QUERYING_JOBS, Env, HELP_HINT_STATUS, JobStatusArgs, cell, connect,
    eval_list::placement_failures,
    finish, get_list, get_value,
    job_deployments::deployed,
    job_lookup, newest,
    status::{date, job_list, nanos, time_zone},
};
use crate::lookup::{CliError, alloc_table, ns_query};
use crate::output::{Format, columns, fill, format_flags, go_json, kv, render_typed, short_id};
use crate::report;

/// The hint after the job view (`cli-job-reads/job-status`), with the page
/// `jobs/<id>@<namespace>`.
pub const HINT_JOB: &str = "View job details and metrics in the Web UI";

/// The Go type of the aggregate list, which `-t` errors name
/// (`cli-job-reads/job-status-template`; an item's is `command.JobJson`,
/// `job-status-all-template`).
pub const JOB_JSON_TYPE: &str = "[]command.JobJson";

/// Prefix of a failed read after the job lookup, followed by the error.
///
/// Provisional (CLI core plan Q14): unrecorded; it follows the recorded
/// `Error querying jobs:`.
pub const ERR_QUERYING_JOB: &str = "Error querying job:";

/// `job status`: the job list without an argument, the job view with one.
pub fn job_status(a: &JobStatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    match a.args.as_slice() {
        [] if a.json == Some(true) || a.template.is_some() => all_jobs(a, env, out, err),
        [] => job_list(&a.global, env, out, err),
        [id] => show(a, id, env, out, err),
        _ => report(err, &format!("{ERR_JOB_STATUS_ARGS}\n{HELP_HINT_STATUS}")),
    }
}

/// The job view, or with `-json`/`-t` the aggregate, of the job `id` names.
fn show(a: &JobStatusArgs, id: &str, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    // Provisional: the format flags are checked before any request; when the
    // reference checks them is unrecorded for `job status <id>`.
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    let (conn, id, ns) = match job_lookup(&a.global, id, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let tz = time_zone(env);
    let read = reader(&conn, &id, &ns);
    let text = if format == Format::Table {
        table(&read, a, &tz)
    } else {
        read("", None)
            .and_then(|_| Ok(vec![job_json(&read)?]))
            .and_then(|data| aggregate(&data, &format))
    };
    match text {
        Ok(text) => {
            let hint = (format == Format::Table).then(|| format!("jobs/{id}@{ns}"));
            finish(
                &text,
                hint.as_deref().map(|page| (HINT_JOB, page)),
                &conn,
                env,
                out,
                err,
            )
        }
        Err(e) => e.print(out, err),
    }
}

/// `job status -json`/`-t` without an ID: the aggregate of every job in the
/// list, in its order; no job read, the namespace of each stub
/// (`cli-job-reads/job-status-all-json`, `job-status-all-template`).
fn all_jobs(a: &JobStatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    // Provisional: the format flags are checked before any request (unrecorded).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let text = get_list(&conn.0, &conn.1, "/v1/jobs", &[], ERR_QUERYING_JOBS)
        .map_err(CliError::Failed)
        .and_then(|(jobs, _)| {
            jobs.iter()
                .map(|j| job_json(&reader(&conn, &cell(j, "ID"), &cell(j, "Namespace"))))
                .collect::<Result<Vec<_>, _>>()
        })
        .and_then(|data| aggregate(&data, &format));
    match text {
        Ok(text) => finish(&text, None, &conn, env, out, err),
        Err(e) => e.print(out, err),
    }
}

/// A read under `/v1/job/<id>`: the suffix, and the `all=` it sends, if any.
type Read<'a> = dyn Fn(&str, Option<bool>) -> Result<Value, CliError> + 'a;

/// The reads under `/v1/job/<id>`, with the namespace `ns`.
fn reader<'a>(
    (rt, client): &'a (Runtime, Client),
    id: &'a str,
    ns: &'a str,
) -> impl Fn(&str, Option<bool>) -> Result<Value, CliError> + 'a {
    move |suffix: &str, all: Option<bool>| {
        let mut query = ns_query(ns);
        query.extend(all.map(|all| ("all", all.to_string())));
        get_value(
            rt,
            client,
            &format!("/v1/job/{id}{suffix}"),
            &query,
            ERR_QUERYING_JOB,
        )
        .map_err(CliError::Failed)
    }
}

/// The job view, from the reads in the recorded order: the job,
/// allocations, evaluations, deployment and summary (`cli-job-reads/job-status`);
/// `-short` reads and prints the job alone, `-evals` adds the evaluations
/// as `-verbose` does, `-all-allocs` sends `all=true`
/// (`cli-phase1-flags/job-status-short`, `job-status-evals`, `job-status-all-allocs`).
fn table(read: &Read<'_>, a: &JobStatusArgs, tz: &TimeZone) -> Result<String, CliError> {
    let verbose = a.verbose == Some(true);
    let job = read("", None)?;
    let set = |key: &str| job.get(key).is_some_and(|v| !v.is_null()).to_string();
    let datacenters: Vec<String> = job
        .get("Datacenters")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|d| d.as_str().unwrap_or_default().to_owned())
        .collect();
    let mut blocks = vec![kv(&[
        ("ID", cell(&job, "ID")),
        ("Name", cell(&job, "Name")),
        ("Submit Date", date(nanos(&job, "SubmitTime"), tz)),
        ("Type", cell(&job, "Type")),
        ("Priority", cell(&job, "Priority")),
        // shortcut: several datacenters are joined by ",", unrecorded; check once a recording has two.
        ("Datacenters", datacenters.join(",")),
        ("Namespace", cell(&job, "Namespace")),
        ("Node Pool", cell(&job, "NodePool")),
        ("Status", cell(&job, "Status")),
        ("Periodic", set("Periodic")),
        ("Parameterized", set("ParameterizedJob")),
    ])];
    if a.short == Some(true) {
        return Ok(blocks.concat());
    }
    let allocs = read("/allocations", Some(a.all_allocs == Some(true)))?;
    let evals = read("/evaluations", None)?;
    let deployment = read("/deployment", None)?;
    let summary = read("/summary", None)?;
    let mut rows = vec![
        std::iter::once("Task Group")
            .chain(SUMMARY)
            .map(str::to_owned)
            .collect(),
    ];
    let groups = summary.get("Summary").and_then(Value::as_object);
    rows.extend(groups.into_iter().flatten().map(|(group, s)| {
        std::iter::once(group.clone())
            .chain(SUMMARY.map(|k| cell(s, k)))
            .collect()
    }));
    blocks.push(format!("Summary\n{}", columns(&rows)));
    if verbose || a.evals == Some(true) {
        let mut rows = vec![
            [
                "ID",
                "Priority",
                "Triggered By",
                "Status",
                "Placement Failures",
            ]
            .map(str::to_owned)
            .to_vec(),
        ];
        rows.extend(newest(&evals).iter().map(|e| {
            vec![
                short_id(&cell(e, "ID"), verbose).to_owned(),
                cell(e, "Priority"),
                cell(e, "TriggeredBy"),
                cell(e, "Status"),
                placement_failures(e),
            ]
        }));
        blocks.push(format!("Evaluations\n{}", columns(&rows)));
    }
    if !deployment.is_null() {
        let head = kv(&[
            ("ID", short_id(&cell(&deployment, "ID"), verbose).to_owned()),
            ("Status", cell(&deployment, "Status")),
            ("Description", cell(&deployment, "StatusDescription")),
        ]);
        blocks.push(format!(
            "Latest Deployment\n{head}\n{}",
            deployed(&deployment, tz)
        ));
    }
    // shortcut: a job without allocations prints the header alone, unrecorded; check once recorded.
    let allocs = alloc_table(&newest(&allocs), verbose, verbose, Timestamp::now(), tz);
    blocks.push(format!("Allocations\n{allocs}"));
    Ok(blocks.join("\n"))
}

/// The `Summary` columns after `Task Group`, named as the body names them
/// (`cli-job-reads/job-status`).
const SUMMARY: [&str; 7] = [
    "Queued", "Starting", "Running", "Failed", "Complete", "Lost", "Unknown",
];

/// One job's item of the `-json`/`-t` aggregate, from the reads in the
/// recorded order after the job: the summary, allocations, deployment and
/// evaluations (`cli-job-reads/job-status-json`, `job-status-all-json`).
fn job_json(read: &Read<'_>) -> Result<Value, CliError> {
    let summary = read("/summary", None)?;
    let allocs = read("/allocations", Some(false))?;
    let deployment = read("/deployment", None)?;
    let evals = read("/evaluations", None)?;
    Ok(json!({
        "Allocations": fill(&Value::Array(newest(&allocs)), Some("AllocListStub")),
        "Evaluations": fill(&Value::Array(newest(&evals)), Some("Evaluation")),
        "LatestDeployment": fill(&deployment, Some("Deployment")),
        "Summary": fill(&summary, Some("JobSummary")),
    }))
}

/// The `-json`/`-t` aggregate of `items`, a list of [`JOB_JSON_TYPE`].
fn aggregate(items: &[Value], format: &Format) -> Result<String, CliError> {
    let data = Value::Array(items.to_vec());
    match format {
        Format::Template(t) => render_typed(t, &data, JOB_JSON_TYPE).map_err(CliError::Failed),
        _ => Ok(go_json(&data, None)),
    }
}
