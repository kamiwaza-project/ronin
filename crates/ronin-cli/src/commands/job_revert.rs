//! `job revert` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use serde_json::json;

use super::{ERR_NUMBER, Env, JobFollowArgs, cell, detached, follow, job_lookup, put};
use crate::report;

/// `job revert` without exactly two arguments.
///
/// Provisional (CLI core plan Q19): unrecorded; it follows `ERR_JOB_ARG`.
pub const ERR_REVERT_ARGS: &str = "This command takes two arguments: <job> <version>";

/// Prefix of a failed revert, followed by the error.
///
/// Provisional (Q19): unrecorded.
pub const ERR_REVERTING: &str = "Error reverting the job:";

/// `job revert <job> <version>`: the lookup, `PUT /v1/job/<id>/revert`,
/// then the monitor (`cli-job-writes/revert`), or with `-detach` the
/// evaluation ID (`cli-phase1-flags/revert-detach`). No hint. The version
/// is a number (provisional, Q19: no version tags).
pub fn job_revert(a: &JobFollowArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let [prefix, version] = a.args.as_slice() else {
        return report(err, ERR_REVERT_ARGS);
    };
    let Ok(version) = version.parse::<u64>() else {
        return report(err, &format!("{ERR_NUMBER} {version:?}"));
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let body = json!({
        "JobID": id,
        "JobVersion": version,
        "EnforcePriorVersion": null,
        "Region": "",
        "Namespace": "",
        "SecretID": "",
    });
    let path = format!("/v1/job/{id}/revert");
    match put(&conn, &path, &ns, Some(&body), ERR_REVERTING) {
        Ok(reverted) if a.detach == Some(true) => {
            detached("", &cell(&reverted, "EvalID"), out, err)
        }
        Ok(reverted) => follow(&conn, &cell(&reverted, "EvalID"), a.verbose, env, out, err),
        Err(e) => report(err, &e),
    }
}
