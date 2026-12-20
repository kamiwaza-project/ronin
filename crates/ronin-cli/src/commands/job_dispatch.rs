//! `job dispatch` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use serde_json::json;

use super::job_run::job_page;
use super::{ERR_JOB_ARG, Env, HINT_RUN, JobFollowArgs, cell, follow, job_lookup, put};
use crate::output::{self, kv, short_id};
use crate::report;

/// The lookup's filter: parameterized parent jobs only
/// (`cli-job-writes/dispatch`).
pub const DISPATCH_FILTER: &str = "ParentID == \"\" and ParameterizedJob is not nil";

/// The key of the dispatched job's ID (`cli-job-writes/dispatch`).
pub const DISPATCHED: &str = "Dispatched Job ID";

/// Prefix of a failed dispatch, followed by the error.
///
/// Provisional (CLI core plan Q19): unrecorded.
pub const ERR_DISPATCHING: &str = "Error dispatching the job:";

/// `job dispatch <job>`: the lookup among parameterized jobs, `PUT
/// /v1/job/<id>/dispatch`, then, with hints on, `GET /v1/agent/self`; prints
/// the dispatched job's ID and the evaluation's, then the monitor, then the
/// hint naming the dispatched job (`cli-job-writes/dispatch`).
///
/// Provisional (Q19): no payload argument and no `-meta`; the body sends
/// what the recording shows.
pub fn job_dispatch(
    a: &JobFollowArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, Some(DISPATCH_FILTER), env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let body = json!({
        "JobID": id,
        "Payload": null,
        "Meta": {},
        "IdPrefixTemplate": "",
        "Priority": 0,
    });
    let path = format!("/v1/job/{id}/dispatch");
    let dispatched = match put(&conn, &path, &ns, Some(&body), ERR_DISPATCHING) {
        Ok(answer) => answer,
        Err(e) => return report(err, &e),
    };
    let child = cell(&dispatched, "DispatchedJobID");
    let eval = cell(&dispatched, "EvalID");
    let url = job_page(&conn, &a.global, env, &child, &ns);
    let rows = [
        (DISPATCHED, child),
        (
            "Evaluation ID",
            short_id(&eval, a.verbose == Some(true)).to_owned(),
        ),
    ];
    if let Err(e) = writeln!(out, "{}", kv(&rows)) {
        return report(err, &e.to_string());
    }
    let code = follow(&conn, &eval, a.verbose, env, out, err);
    if let Some(url) = url {
        output::hint(err, HINT_RUN, &url);
        // After the monitor the hint ends with a blank line, as recorded.
        let _ = writeln!(err);
    }
    code
}
