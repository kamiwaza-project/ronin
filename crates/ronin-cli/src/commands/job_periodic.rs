//! `job periodic force` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use super::{ERR_JOB_ARG, Env, JobFollowArgs, cell, follow, job_lookup, put};
use crate::report;

/// The lookup's filter: periodic jobs only (`cli-job-writes/periodic-force`).
pub const PERIODIC_FILTER: &str = "Periodic is not nil";

/// Prefix of a failed launch, followed by the error.
///
/// Provisional (CLI core plan Q19): unrecorded.
pub const ERR_FORCING: &str = "Error forcing a periodic launch:";

/// `job periodic force <job>`: the lookup among periodic jobs, `PUT
/// /v1/job/<id>/periodic/force` without a body, then the monitor
/// (`cli-job-writes/periodic-force`). No hint.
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
        Ok(forced) => follow(&conn, &cell(&forced, "EvalID"), a.verbose, env, out, err),
        Err(e) => report(err, &e),
    }
}
