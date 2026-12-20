//! `job eval` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use serde_json::json;

use super::{ERR_JOB_ARG, Env, JobEvalArgs, cell, finish, follow, job_lookup, put};
use crate::output::short_id;
use crate::report;

/// What `-detach` prints, followed by the quoted short evaluation ID and a
/// space (`cli-job-writes/eval-detach`).
pub const CREATED_EVAL: &str = "Created eval ID:";

/// Prefix of a failed evaluation request, followed by the error.
///
/// Provisional (CLI core plan Q19): unrecorded.
pub const ERR_EVALUATING: &str = "Error evaluating the job:";

/// `job eval <job>`: the lookup, `PUT /v1/job/<id>/evaluate`, then the
/// monitor, or with `-detach` [`CREATED_EVAL`] (`cli-job-writes/eval-detach`,
/// `eval-monitor`). No hint.
///
/// Provisional (Q19): `-force-reschedule` sets `EvalOptions.ForceReschedule`,
/// recorded at `false` only.
pub fn job_eval(a: &JobEvalArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let body = json!({
        "JobID": id,
        "EvalOptions": {"ForceReschedule": a.force_reschedule == Some(true)},
        "Region": "",
        "Namespace": "",
        "SecretID": "",
    });
    let path = format!("/v1/job/{id}/evaluate");
    let eval = match put(&conn, &path, &ns, Some(&body), ERR_EVALUATING) {
        Ok(answer) => cell(&answer, "EvalID"),
        Err(e) => return report(err, &e),
    };
    if a.detach == Some(true) {
        // The trailing space is recorded.
        let short = short_id(&eval, a.verbose == Some(true));
        return finish(
            &format!("{CREATED_EVAL} \"{short}\" \n"),
            None,
            &conn,
            env,
            out,
            err,
        );
    }
    follow(&conn, &eval, a.verbose, env, out, err)
}
