//! `job scale` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use serde_json::json;

use super::{
    ERR_NUMBER, ERR_QUERYING_JOB, Env, JobFollowArgs, answer, cell, follow, get_value, job_lookup,
};
use crate::lookup::ns_query;
use crate::report;

/// The `Message` of a scaling request (`cli-job-writes/scale`).
pub const SCALE_MESSAGE: &str = "submitted using the Nomad CLI";

/// `job scale` without exactly three arguments.
///
/// Provisional (CLI core plan Q19): unrecorded; it follows `ERR_JOB_ARG`.
pub const ERR_SCALE_ARGS: &str = "This command takes three arguments: <job> <group> <count>";

/// Prefix of a failed scaling request, followed by the error.
///
/// Provisional (Q19): unrecorded.
pub const ERR_SCALING: &str = "Error scaling the job:";

/// `job scale <job> <group> <count>`: the lookup, `GET /v1/job/<id>/scale`,
/// `PUT /v1/job/<id>/scale`, `GET /v1/job/<id>`, then the monitor
/// (`cli-job-writes/scale`). No hint, and no prompt (Q19).
pub fn job_scale(a: &JobFollowArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let [prefix, group, count] = a.args.as_slice() else {
        return report(err, ERR_SCALE_ARGS);
    };
    let Ok(count) = count.parse::<i64>() else {
        return report(err, &format!("{ERR_NUMBER} {count:?}"));
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let (rt, client) = &conn;
    let path = format!("/v1/job/{id}");
    let query = ns_query(&ns);
    let body = json!({
        "Count": count,
        "Target": {"Group": group, "Job": id},
        "Message": SCALE_MESSAGE,
        "Error": false,
        "Meta": null,
        "Region": "",
        "Namespace": "",
        "SecretID": "",
        "PolicyOverride": false,
        "JobModifyIndex": 0,
    });
    let scale = format!("{path}/scale");
    let scaled = get_value(rt, client, &scale, &query, ERR_QUERYING_JOB)
        .and_then(|_| {
            answer(
                rt.block_on(client.put(&scale, &query, Some(&body))),
                ERR_SCALING,
            )
        })
        .and_then(|scaled| get_value(rt, client, &path, &query, ERR_QUERYING_JOB).map(|_| scaled));
    match scaled {
        Ok(scaled) => follow(&conn, &cell(&scaled, "EvalID"), a.verbose, env, out, err),
        Err(e) => report(err, &e),
    }
}
