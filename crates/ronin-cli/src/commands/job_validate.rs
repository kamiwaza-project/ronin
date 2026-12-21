//! `job validate` (`docs/protocol/cli.md`, "Job writes").

use std::io::Write;

use serde_json::{Value, json};

use super::{Env, JobValidateArgs, connect, jobspec};
use crate::report;

/// What a valid job prints (`cli-job-writes/validate`).
pub const VALIDATION_OK: &str = "Job validation successful";

/// The line before the agent's `Error` text for an invalid job
/// (`cli-job-writes/validate-invalid`).
pub const VALIDATION_ERRORS: &str = "Job validation errors:";

/// Prefix of a failed validation request, followed by the error.
///
/// Provisional (CLI core plan Q17, "Job files"): unrecorded.
pub const ERR_VALIDATING: &str = "Error validating the job:";

/// `job validate -json <file>`: `PUT /v1/validate/job` with the job; exit 1
/// with the agent's `Error` text when it is not empty. No hint. The HCL-only
/// flags answer [`ERR_HCL`](crate::ERR_HCL) before any request (CLI core
/// plan R2).
pub fn job_validate(
    a: &JobValidateArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let answer = a
        .hcl
        .refuse()
        .and_then(|()| jobspec::read(a.json, &a.args))
        .and_then(|(_, _, job)| {
            let (rt, client) = connect(&a.global, env)?;
            let body = json!({"Job": job, "Region": "", "Namespace": "", "SecretID": ""});
            let resp = rt
                .block_on(client.put("/v1/validate/job", &[], Some(&body)))
                .map_err(|e| format!("{ERR_VALIDATING} {e}"))?;
            serde_json::from_slice::<Value>(&resp.body).map_err(|e| format!("{ERR_VALIDATING} {e}"))
        });
    let answer = match answer {
        Ok(answer) => answer,
        Err(e) => return report(err, &e),
    };
    match answer.get("Error").and_then(Value::as_str) {
        // The agent's text keeps its trailing newlines, as recorded.
        Some(e) if !e.is_empty() => {
            let _ = write!(err, "{VALIDATION_ERRORS}\n{e}\n");
            1
        }
        _ => match writeln!(out, "{VALIDATION_OK}") {
            Ok(()) => 0,
            Err(e) => report(err, &e.to_string()),
        },
    }
}
