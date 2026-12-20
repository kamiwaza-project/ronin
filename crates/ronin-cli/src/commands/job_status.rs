//! `job status`: the job list without an ID; with one, the prefix lookup
//! (the job view itself is C2).

use std::io::Write;

use super::{
    ERR_JOB_STATUS_ARGS, ERR_NOT_BUILT, ERR_QUERYING_JOBS, Env, HELP_HINT_STATUS, JobStatusArgs,
    connect, get_list, status::job_list,
};
use crate::report;

/// No job matches the prefix; followed by the quoted prefix and `found`.
///
/// Provisional: unrecorded, the CLI core plan's text for C1.
pub const ERR_NO_JOB: &str = "No job(s) with prefix or ID";

/// `job status`: the job list without an argument, the prefix lookup with
/// one.
pub fn job_status(a: &JobStatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    match a.args.as_slice() {
        // The per-job aggregate of `-json` and `-t` is C2.
        [] if a.json == Some(true) || a.template.is_some() => report(err, ERR_NOT_BUILT),
        [] => job_list(&a.global, env, out, err),
        [id] => lookup(a, id, env, err),
        _ => report(err, &format!("{ERR_JOB_STATUS_ARGS}\n{HELP_HINT_STATUS}")),
    }
}

/// `GET /v1/jobs?per_page=20&prefix=<id>` (CLI core plan, "Observed").
fn lookup(a: &JobStatusArgs, id: &str, env: Env<'_>, err: &mut dyn Write) -> u8 {
    let (rt, client) = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let query = [("per_page", "20".to_owned()), ("prefix", id.to_owned())];
    match get_list(&rt, &client, "/v1/jobs", &query, ERR_QUERYING_JOBS) {
        Err(e) => report(err, &e),
        // shortcut: Rust's {:?} quoting stands in for Go's %q; differs only for unusual characters, fix once recorded.
        Ok((jobs, _)) if jobs.is_empty() => report(err, &format!("{ERR_NO_JOB} {id:?} found")),
        Ok(_) => report(err, ERR_NOT_BUILT),
    }
}
