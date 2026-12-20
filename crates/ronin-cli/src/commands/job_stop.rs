//! `job stop` and `stop` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use super::{
    ERR_JOB_ARG, ERR_QUERYING_JOB, Env, JobStopArgs, answer, cell, finish, follow, get_value,
    job_lookup,
};
use crate::lookup::ns_query;
use crate::report;

/// Prefix of a failed stop, followed by the error.
///
/// Provisional (CLI core plan Q19): unrecorded.
pub const ERR_STOPPING: &str = "Error stopping the job:";

/// `job stop <job>`: the lookup, `GET /v1/job/<id>`, then `DELETE
/// /v1/job/<id>` with the flags as its query, then the monitor; `-detach`
/// prints the full evaluation ID instead (`cli-job-writes/stop`,
/// `stop-purge`, `stop-detach`). No hint, and no prompt (Q19).
///
/// Provisional (Q19): `-global`, `-no-shutdown-delay` and
/// `-eval-priority` fill the query parameters of their names, which the
/// recordings only show at their defaults.
pub fn job_stop(a: &JobStopArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let (rt, client) = &conn;
    let path = format!("/v1/job/{id}");
    let mut query = ns_query(&ns);
    let on = |flag: Option<bool>| (flag == Some(true)).to_string();
    let stopped = get_value(rt, client, &path, &query, ERR_QUERYING_JOB).and_then(|_| {
        query.extend([
            ("eval_priority", a.eval_priority.unwrap_or(0).to_string()),
            ("global", on(a.all_regions)),
            ("no_shutdown_delay", on(a.no_shutdown_delay)),
            ("purge", on(a.purge)),
        ]);
        answer(rt.block_on(client.delete(&path, &query)), ERR_STOPPING)
    });
    let eval = match stopped {
        Ok(answer) => cell(&answer, "EvalID"),
        Err(e) => return report(err, &e),
    };
    if a.detach == Some(true) {
        return finish(&format!("{eval}\n"), None, &conn, env, out, err);
    }
    follow(&conn, &eval, a.verbose, env, out, err)
}
