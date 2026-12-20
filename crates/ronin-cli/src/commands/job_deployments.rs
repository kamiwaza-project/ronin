//! `job deployments` (`docs/protocol/cli.md`, "`job allocs`, `job
//! deployments`").

use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::Value;

use super::{
    ERR_JOB_ARG, ERR_QUERYING_JOB, Env, JobDeploymentsArgs, cell, finish, formatted, get_value,
    job_lookup, newest,
    status::{date, time_zone},
};
use crate::lookup::ns_query;
use crate::output::{columns, format_flags, kv, short_id};
use crate::report;

/// `job deployments <job>`: the deployments, newest first; with `-latest`
/// the latest one (`cli-job-reads/job-deployments`, `job-deployments-latest`,
/// `job-deployments-json`). No hint.
pub fn job_deployments(
    a: &JobDeploymentsArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    // Provisional: the format flags are checked before any request (unrecorded).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let (rt, client) = &conn;
    let verbose = a.verbose == Some(true);
    let latest = a.latest == Some(true);
    let mut query = ns_query(&ns);
    let path = if latest {
        format!("/v1/job/{id}/deployment")
    } else {
        query.push(("all", (a.all == Some(true)).to_string()));
        format!("/v1/job/{id}/deployments")
    };
    let body = match get_value(rt, client, &path, &query, ERR_QUERYING_JOB) {
        Ok(body) => body,
        Err(e) => return report(err, &e),
    };
    let body = if latest {
        body
    } else {
        Value::Array(newest(&body))
    };
    let text = formatted(&format, &body, "Deployment").unwrap_or_else(|| {
        Ok(if latest {
            latest_block(&body, verbose, &time_zone(env))
        } else {
            table(&body, verbose)
        })
    });
    match text {
        Ok(text) => finish(&text, None, &conn, env, out, err),
        Err(e) => report(err, &e),
    }
}

/// The deployment table (`cli-job-reads/job-deployments`).
fn table(deployments: &Value, verbose: bool) -> String {
    let mut rows = vec![
        ["ID", "Job ID", "Job Version", "Status", "Description"]
            .map(str::to_owned)
            .to_vec(),
    ];
    rows.extend(deployments.as_array().into_iter().flatten().map(|d| {
        vec![
            short_id(&cell(d, "ID"), verbose).to_owned(),
            cell(d, "JobID"),
            cell(d, "JobVersion"),
            cell(d, "Status"),
            cell(d, "StatusDescription"),
        ]
    }));
    columns(&rows)
}

/// `-latest`: the key block, a blank line and [`deployed`]
/// (`cli-job-reads/job-deployments-latest`). A job without a deployment
/// prints nothing (provisional, unrecorded).
pub(crate) fn latest_block(d: &Value, verbose: bool, tz: &TimeZone) -> String {
    if d.is_null() {
        return String::new();
    }
    let head = kv(&[
        ("ID", short_id(&cell(d, "ID"), verbose).to_owned()),
        ("Job ID", cell(d, "JobID")),
        ("Job Version", cell(d, "JobVersion")),
        ("Status", cell(d, "Status")),
        ("Description", cell(d, "StatusDescription")),
    ]);
    format!("{head}\n{}", deployed(d, tz))
}

/// `Deployed` and its table, one row per task group
/// (`cli-job-reads/job-status`, `job-deployments-latest`). `Progress
/// Deadline` is `RequireProgressBy` to the second in `tz` (provisional: the
/// recordings ran in UTC).
pub(super) fn deployed(d: &Value, tz: &TimeZone) -> String {
    let mut rows = vec![
        [
            "Task Group",
            "Desired",
            "Placed",
            "Healthy",
            "Unhealthy",
            "Progress Deadline",
        ]
        .map(str::to_owned)
        .to_vec(),
    ];
    let groups = d.get("TaskGroups").and_then(Value::as_object);
    rows.extend(groups.into_iter().flatten().map(|(group, s)| {
        let deadline = s
            .get("RequireProgressBy")
            .and_then(Value::as_str)
            .and_then(|t| t.parse::<Timestamp>().ok());
        vec![
            group.clone(),
            cell(s, "DesiredTotal"),
            cell(s, "PlacedAllocs"),
            cell(s, "HealthyAllocs"),
            cell(s, "UnhealthyAllocs"),
            date(deadline, tz),
        ]
    }));
    format!("Deployed\n{}", columns(&rows))
}
