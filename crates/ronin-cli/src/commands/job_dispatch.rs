//! `job dispatch` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value, json};

use super::job_run::job_page;
use super::{Env, HINT_RUN, JobDispatchArgs, cell, follow, job_lookup, put};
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

/// `job dispatch` without one or two arguments.
///
/// Provisional (Q19): unrecorded; it follows `ERR_JOB_ARG`.
pub const ERR_DISPATCH_ARGS: &str =
    "This command takes one or two arguments: <job> [<input source>]";

/// Prefix of a payload file that cannot be read, followed by the operating
/// system's text.
///
/// Provisional (Q19): unrecorded.
pub const ERR_PAYLOAD: &str = "Error reading the payload:";

/// `job dispatch <job> [<file>]`: the lookup among parameterized jobs, `PUT
/// /v1/job/<id>/dispatch`, then, with hints on, `GET /v1/agent/self`;
/// prints the dispatched job's ID and the evaluation's, then the monitor,
/// then the hint naming the dispatched job (`cli-job-writes/dispatch`).
/// The file's bytes go as the base64 `Payload` and the `-meta` pairs as
/// `Meta`; `-detach` prints the two IDs alone, without the hint
/// (`cli-phase1-flags/dispatch-*`).
// shortcut: `-` reads a file named `-`, not stdin, and a -meta without `=` gets an empty value; unrecorded, check once recorded.
pub fn job_dispatch(
    a: &JobDispatchArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let f = &a.follow;
    let (prefix, payload) = match f.args.as_slice() {
        [prefix] => (prefix, Value::Null),
        [prefix, file] => match std::fs::read(file) {
            Ok(bytes) => (prefix, STANDARD.encode(bytes).into()),
            Err(e) => return report(err, &format!("{ERR_PAYLOAD} {e}")),
        },
        _ => return report(err, ERR_DISPATCH_ARGS),
    };
    let meta: Map<String, Value> = a
        .meta
        .iter()
        .map(|m| {
            let (k, v) = m.split_once('=').unwrap_or((m, ""));
            (k.to_owned(), v.into())
        })
        .collect();
    let (conn, id, ns) = match job_lookup(&f.global, prefix, Some(DISPATCH_FILTER), env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let body = json!({
        "JobID": id,
        "Payload": payload,
        "Meta": meta,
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
    let detach = f.detach == Some(true);
    let url = (!detach)
        .then(|| job_page(&conn, &f.global, env, &child, &ns))
        .flatten();
    let rows = [
        (DISPATCHED, child),
        (
            "Evaluation ID",
            short_id(&eval, f.verbose == Some(true)).to_owned(),
        ),
    ];
    // The monitor follows after a blank line (`cli-job-writes/dispatch`).
    let gap = if detach { "" } else { "\n" };
    if let Err(e) = write!(out, "{}{gap}", kv(&rows)) {
        return report(err, &e.to_string());
    }
    if detach {
        return 0;
    }
    let code = follow(&conn, &eval, f.verbose, env, out, err);
    if let Some(url) = url {
        output::hint(err, HINT_RUN, &url);
        // After the monitor the hint ends with a blank line, as recorded.
        let _ = writeln!(err);
    }
    code
}
