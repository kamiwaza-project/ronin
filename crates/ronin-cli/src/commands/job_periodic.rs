//! `job periodic force` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use super::{ERR_JOB_ARG, Env, JobFollowArgs, cell, detached, follow, job_lookup, put};
use crate::report;

/// The lookup's filter: periodic jobs only (`cli-job-writes/periodic-force`).
pub const PERIODIC_FILTER: &str = "Periodic is not nil";

/// The line before the evaluation ID of `-detach`
/// (`cli-phase1-flags/periodic-force-detach`).
pub const FORCED: &str = "Force periodic successful";

/// Prefix of a failed launch, followed by the error.
///
/// Provisional (CLI core plan Q19): unrecorded.
pub const ERR_FORCING: &str = "Error forcing a periodic launch:";

/// `job periodic force <job>`: the lookup among periodic jobs, `PUT
/// /v1/job/<id>/periodic/force` without a body, then the monitor
/// (`cli-job-writes/periodic-force`), or with `-detach` [`FORCED`] and the
/// evaluation ID (`cli-phase1-flags/periodic-force-detach`). No hint.
pub fn job_periodic_force(
    a: &JobFollowArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, Some(PERIODIC_FILTER), env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let path = format!("/v1/job/{id}/periodic/force");
    match put(&conn, &path, &ns, None, ERR_FORCING) {
        Ok(forced) if a.detach == Some(true) => {
            detached(&format!("{FORCED}\n"), &cell(&forced, "EvalID"), out, err)
        }
        Ok(forced) => follow(&conn, &cell(&forced, "EvalID"), a.verbose, env, out, err),
        Err(e) => report(err, &e),
    }
}
