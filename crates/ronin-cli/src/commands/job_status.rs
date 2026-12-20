//! `job status`: the job list without an ID; with one, the prefix lookup
//! (the job view itself is C2).

use std::io::Write;

use super::{
    ERR_JOB_STATUS_ARGS, ERR_NOT_BUILT, Env, HELP_HINT_STATUS, JobStatusArgs, connect,
    status::{job_list, time_zone},
};
use crate::{lookup, report};

/// `job status`: the job list without an argument, the prefix lookup with
/// one.
pub fn job_status(a: &JobStatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    match a.args.as_slice() {
        // The per-job aggregate of `-json` and `-t` is C2.
        [] if a.json == Some(true) || a.template.is_some() => report(err, ERR_NOT_BUILT),
        [] => job_list(&a.global, env, out, err),
        [id] => lookup(a, id, env, out, err),
        _ => report(err, &format!("{ERR_JOB_STATUS_ARGS}\n{HELP_HINT_STATUS}")),
    }
}

/// The prefix lookup ([`lookup::job_id`]); the job view is C2 Task 8.
fn lookup(
    a: &JobStatusArgs,
    id: &str,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let (rt, client) = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let ns = a.global.config(env).namespace;
    match rt.block_on(lookup::job_id(&client, id, ns.as_deref(), &time_zone(env))) {
        Ok(_) => report(err, ERR_NOT_BUILT),
        Err(e) => e.print(out, err),
    }
}
