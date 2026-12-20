//! `job allocs` (`docs/protocol/cli.md`, "`job allocs`, `job deployments`").

use std::io::Write;

use jiff::Timestamp;
use serde_json::Value;

use super::{
    ERR_JOB_ARG, ERR_QUERYING_JOB, Env, JobAllocsArgs, finish, formatted, get_value, job_lookup,
    newest, status::time_zone,
};
use crate::lookup::{alloc_table, ns_query};
use crate::output::format_flags;
use crate::report;

/// `job allocs <job>`: the job, then its allocations, newest first
/// (`cli-job-reads/job-allocs`, `job-allocs-verbose`, `job-allocs-all`,
/// `job-allocs-json`). No hint.
pub fn job_allocs(a: &JobAllocsArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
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
    let path = format!("/v1/job/{id}");
    let all = a.all == Some(true);
    let mut query = ns_query(&ns);
    let allocs = get_value(rt, client, &path, &query, ERR_QUERYING_JOB).and_then(|_| {
        query.push(("all", all.to_string()));
        get_value(
            rt,
            client,
            &format!("{path}/allocations"),
            &query,
            ERR_QUERYING_JOB,
        )
    });
    let allocs = match allocs {
        Ok(list) => newest(&list),
        Err(e) => return report(err, &e),
    };
    let text =
        formatted(&format, &Value::Array(allocs.clone()), "AllocListStub").unwrap_or_else(|| {
            // shortcut: no allocations print the header alone, unrecorded; check once recorded.
            let verbose = a.verbose == Some(true);
            Ok(alloc_table(
                &allocs,
                verbose,
                verbose,
                Timestamp::now(),
                &time_zone(env),
            ))
        });
    match text {
        Ok(text) => finish(&text, None, &conn, env, out, err),
        Err(e) => report(err, &e),
    }
}
