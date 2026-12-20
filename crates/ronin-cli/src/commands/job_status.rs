//! `job status`: the job list without an ID; with one, the job view, or its
//! `-json`/`-t` aggregate (`docs/protocol/cli.md`, "`job status <id>`").

use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::{Value, json};

use super::{
    ERR_JOB_STATUS_ARGS, ERR_NOT_BUILT, Env, HELP_HINT_STATUS, JobStatusArgs, cell,
    eval_list::placement_failures,
    finish, get_value,
    job_deployments::deployed,
    job_lookup, newest,
    status::{date, job_list, nanos, time_zone},
};
use crate::lookup::{CliError, alloc_table};
use crate::output::{Format, columns, fill, format_flags, go_json, kv, render_template, short_id};
use crate::report;

/// The hint after the job view (`cli-job-reads/job-status`), with the page
/// `jobs/<id>@<namespace>`.
pub const HINT_JOB: &str = "View job details and metrics in the Web UI";

/// The Go type `-t` names when a field is missing on the aggregate list
/// (`cli-job-reads/job-status-template`).
pub const JOB_JSON_TYPE: &str = "[]command.JobJson";

/// Prefix of a failed read after the job lookup, followed by the error.
///
/// Provisional (CLI core plan Q14): unrecorded; it follows the recorded
/// `Error querying jobs:`.
pub const ERR_QUERYING_JOB: &str = "Error querying job:";

/// `job status`: the job list without an argument, the job view with one.
pub fn job_status(a: &JobStatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    match a.args.as_slice() {
        // shortcut: the per-job aggregate without an ID is unrecorded; build it once a recording shows its requests.
        [] if a.json == Some(true) || a.template.is_some() => report(err, ERR_NOT_BUILT),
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
    let (conn, id, ns) = match job_lookup(&a.global, id, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let tz = time_zone(env);
    let (rt, client) = &conn;
    let base = format!("/v1/job/{id}");
    let read = |suffix: &str, all: bool| {
        let mut query = vec![("namespace", ns.clone())];
        if all {
            query.push(("all", "false".to_owned()));
        }
        get_value(
            rt,
            client,
            &format!("{base}{suffix}"),
            &query,
            ERR_QUERYING_JOB,
        )
        .map_err(CliError::Failed)
    };
    let text = if format == Format::Table {
        table(&read, a.verbose == Some(true), &tz)
    } else {
        aggregate(&read, &format)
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

/// A read under `/v1/job/<id>`: the suffix, and whether it sends `all=false`.
type Read<'a> = dyn Fn(&str, bool) -> Result<Value, CliError> + 'a;

/// The job view, from the reads in the recorded order: the job,
/// allocations, evaluations, deployment and summary (`cli-job-reads/job-status`).
fn table(read: &Read<'_>, verbose: bool, tz: &TimeZone) -> Result<String, CliError> {
    let job = read("", false)?;
    let allocs = read("/allocations", true)?;
    let evals = read("/evaluations", false)?;
    let deployment = read("/deployment", false)?;
    let summary = read("/summary", false)?;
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
    if verbose {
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
                short_id(&cell(e, "ID"), true).to_owned(),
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
    let allocs = alloc_table(&newest(&allocs), verbose, Timestamp::now(), tz);
    blocks.push(format!("Allocations\n{allocs}"));
    Ok(blocks.join("\n"))
}

/// The `Summary` columns after `Task Group`, named as the body names them
/// (`cli-job-reads/job-status`).
const SUMMARY: [&str; 7] = [
    "Queued", "Starting", "Running", "Failed", "Complete", "Lost", "Unknown",
];

/// The `-json`/`-t` aggregate: an array of one object, from the reads in
/// the recorded order: the job, summary, allocations, deployment and
/// evaluations (`cli-job-reads/job-status-json`).
fn aggregate(read: &Read<'_>, format: &Format) -> Result<String, CliError> {
    read("", false)?;
    let summary = read("/summary", false)?;
    let allocs = read("/allocations", true)?;
    let deployment = read("/deployment", false)?;
    let evals = read("/evaluations", false)?;
    let data = json!([{
        "Allocations": fill(&Value::Array(newest(&allocs)), Some("AllocListStub")),
        "Evaluations": fill(&Value::Array(newest(&evals)), Some("Evaluation")),
        "LatestDeployment": fill(&deployment, Some("Deployment")),
        "Summary": fill(&summary, Some("JobSummary")),
    }]);
    match format {
        Format::Template(t) => render_template(t, &data).map_err(|e| {
            // gotmpl names a list `list`; Go names the CLI's own type.
            CliError::Failed(e.replace(" in type list", &format!(" in type {JOB_JSON_TYPE}")))
        }),
        _ => Ok(go_json(&data, None)),
    }
}
