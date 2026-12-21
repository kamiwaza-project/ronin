//! `job scale` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use serde_json::{Value, json};

use super::{
    ERR_NUMBER, ERR_QUERYING_JOB, Env, JobScaleArgs, cell, detached, follow, get_value, job_lookup,
    put,
};
use crate::lookup::ns_query;
use crate::report;

/// The `Message` of a scaling request (`cli-job-writes/scale`).
pub const SCALE_MESSAGE: &str = "submitted using the Nomad CLI";

/// The line before the evaluation ID of `-detach`
/// (`cli-phase1-flags/scale-detach`).
pub const SCALED: &str = "Job scale successful";

/// `job scale` without two or three arguments.
///
/// Provisional (CLI core plan Q19): unrecorded; it follows `ERR_JOB_ARG`.
pub const ERR_SCALE_ARGS: &str =
    "This command takes two or three arguments: <job> [<group>] <count>";

/// `job scale <job> <count>` for a job without exactly one task group.
///
/// Provisional (Q19): unrecorded.
pub const ERR_SCALE_GROUP: &str = "Error: the job has more than one task group; name one";

/// Prefix of a failed scaling request, followed by the error
/// (`cli-phase1-flags/scale-check-index`).
pub const ERR_SCALING: &str = "Error submitting scaling request:";

/// `job scale <job> [<group>] <count>`: the lookup, `GET
/// /v1/job/<id>/scale`, `PUT /v1/job/<id>/scale`, `GET /v1/job/<id>`, then
/// the monitor (`cli-job-writes/scale`), or with `-detach` [`SCALED`] and
/// the evaluation ID. Without a group, the one group of the scale status;
/// `-check-index` goes as `JobModifyIndex` (`cli-phase1-flags/scale-*`).
/// No hint, and no prompt (Q19).
pub fn job_scale(a: &JobScaleArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let f = &a.follow;
    let (prefix, group, count) = match f.args.as_slice() {
        [prefix, group, count] => (prefix, Some(group), count),
        [prefix, count] => (prefix, None, count),
        _ => return report(err, ERR_SCALE_ARGS),
    };
    let Ok(count) = count.parse::<i64>() else {
        return report(err, &format!("{ERR_NUMBER} {count:?}"));
    };
    let (conn, id, ns) = match job_lookup(&f.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let (rt, client) = &conn;
    let path = format!("/v1/job/{id}");
    let query = ns_query(&ns);
    let scale = format!("{path}/scale");
    let scaled = get_value(rt, client, &scale, &query, ERR_QUERYING_JOB)
        .and_then(|status| match group {
            Some(g) => Ok(g.clone()),
            None => only_group(&status),
        })
        .and_then(|group| {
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
                "JobModifyIndex": a.check_index.unwrap_or(0),
            });
            put(&conn, &scale, &ns, Some(&body), ERR_SCALING)
        })
        .and_then(|scaled| get_value(rt, client, &path, &query, ERR_QUERYING_JOB).map(|_| scaled));
    match scaled {
        Ok(scaled) if f.detach == Some(true) => {
            detached(&format!("{SCALED}\n"), &cell(&scaled, "EvalID"), out, err)
        }
        Ok(scaled) => follow(&conn, &cell(&scaled, "EvalID"), f.verbose, env, out, err),
        Err(e) => report(err, &e),
    }
}

/// The name of the one task group in a scale status
/// (`cli-phase1-flags/scale-no-group`).
fn only_group(status: &Value) -> Result<String, String> {
    match status.get("TaskGroups").and_then(Value::as_object) {
        Some(groups) if groups.len() == 1 => Ok(groups.keys().cloned().collect()),
        _ => Err(ERR_SCALE_GROUP.to_owned()),
    }
}
