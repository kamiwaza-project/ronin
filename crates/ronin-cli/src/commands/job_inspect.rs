//! `job inspect` (`docs/protocol/cli.md`, "`job inspect`, `job history`").

use std::io::Write;

use serde_json::{Value, json};

use super::{ERR_JOB_ARG, ERR_QUERYING_JOB, Env, JobInspectArgs, finish, get_value, job_lookup};
use crate::lookup::ns_query;
use crate::output::{fill, go_json, render_typed};
use crate::{ERR_HCL, report};

/// The Go type `-t` runs over and names in its errors
/// (`cli-job-reads/job-inspect-template`).
pub const JOB_TYPE: &str = "*api.Job";

/// `-version <n>` names no version of the job; followed by the number.
///
/// Provisional (CLI core plan Q14): unrecorded.
pub const ERR_NO_VERSION: &str = "Error: no version of the job is numbered";

/// `job inspect <job>`: `{"Job": <job>}` as `-json` prints it; `-t` over the
/// job itself; `-version` picks a version from the versions list
/// (`cli-job-reads/job-inspect`, `job-inspect-template-id`,
/// `job-inspect-version`); `-json` the job alone
/// (`cli-phase1-flags/job-inspect-json`). No hint. `-hcl` and `-with-vars`
/// answer [`ERR_HCL`] before any request (CLI core plan R2).
pub fn job_inspect(
    a: &JobInspectArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    if a.hcl == Some(true) || a.with_vars == Some(true) {
        return report(err, ERR_HCL);
    }
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let (rt, client) = &conn;
    let job = match a.version {
        None => get_value(
            rt,
            client,
            &format!("/v1/job/{id}"),
            &ns_query(&ns),
            ERR_QUERYING_JOB,
        ),
        Some(n) => {
            let mut query = ns_query(&ns);
            query.push(("diffs", "false".to_owned()));
            get_value(
                rt,
                client,
                &format!("/v1/job/{id}/versions"),
                &query,
                ERR_QUERYING_JOB,
            )
            .and_then(|body| version(&body, n))
        }
    };
    let text = job.and_then(|job| {
        let job = fill(&job, Some("Job"));
        match &a.template {
            Some(t) => render_typed(t, &job, JOB_TYPE),
            // shortcut: -json with -t prints the template, unrecorded; check once recorded.
            None if a.json == Some(true) => Ok(go_json(&job, None)),
            None => Ok(go_json(&json!({ "Job": job }), None)),
        }
    });
    match text {
        Ok(text) => finish(&text, None, &conn, env, out, err),
        Err(e) => report(err, &e),
    }
}

/// The job numbered `n` in a `/versions` answer.
fn version(body: &Value, n: u64) -> Result<Value, String> {
    body.get("Versions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|v| v.get("Version").and_then(Value::as_u64) == Some(n))
        .cloned()
        .ok_or_else(|| format!("{ERR_NO_VERSION} {n}"))
}
