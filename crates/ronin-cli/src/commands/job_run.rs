//! `job run` and `run` (`docs/protocol/cli.md`, "Job writes", "The
//! monitor").

use std::io::Write;

use ronin_api::ApiError;
use serde_json::{Map, Value, json};

use super::{Env, JobRunArgs, cell, connect, jobspec};
use crate::monitor::monitor;
use crate::output;
use crate::report;

/// The first line of `-detach` (`cli-job-writes/run-detach`).
pub const REGISTERED: &str = "Job registration successful";

/// The second line of `-detach`, followed by the full evaluation ID
/// (`cli-job-writes/run-detach`).
pub const EVAL_ID: &str = "Evaluation ID:";

/// The line after the agent's refusal of a `-check-index` write
/// (`cli-job-writes/run-check-index`).
pub const JOB_NOT_UPDATED: &str = "Job not updated";

/// The hint after `job run` (`cli-job-writes/run-detach`, `run-monitor`).
pub const HINT_RUN: &str = "View this job in the Web UI";

/// Prefix of a failed registration without `-check-index`, followed by the
/// error.
///
/// Provisional (CLI core plan Q17, "Job files"): unrecorded.
pub const ERR_REGISTERING: &str = "Error registering the job:";

/// `job run -json <file>`: `PUT /v1/jobs` with the file's text and job,
/// then, with hints on, `GET /v1/agent/self`, then the monitor (or the
/// `-detach` lines) and the hint. With `-check-index` an answer outside 2xx
/// prints its body and [`JOB_NOT_UPDATED`].
///
/// Provisional (Q17, "Job files"): `-policy-override`, `-preserve-counts`
/// and a non-zero `-eval-priority` add `PolicyOverride`, `PreserveCounts`
/// and `EvalPriority` to the body, the public API docs' names, which no
/// recording sends; an answer without an evaluation prints [`REGISTERED`]
/// alone; the hint names the job's namespace, else the configured one,
/// else `default`, and the job ID unescaped.
pub fn job_run(a: &JobRunArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let (_, source, job) = match jobspec::read(a.json, &a.args) {
        Ok(file) => file,
        Err(e) => return report(err, &e),
    };
    let (rt, client) = match connect(&a.global, env) {
        Ok(conn) => conn,
        Err(e) => return report(err, &e),
    };
    let on = |flag: Option<bool>| (flag == Some(true)).then_some(Value::Bool(true));
    let submission =
        json!({"Source": source, "Format": "json", "VariableFlags": null, "Variables": ""});
    let body: Map<String, Value> = [
        ("Submission", Some(submission)),
        ("Job", Some(job.clone())),
        ("Region", Some("".into())),
        ("Namespace", Some("".into())),
        ("SecretID", Some("".into())),
        ("EnforceIndex", a.check_index.map(|_| Value::Bool(true))),
        ("JobModifyIndex", a.check_index.map(Value::from)),
        ("PolicyOverride", on(a.policy_override)),
        ("PreserveCounts", on(a.preserve_counts)),
        (
            "EvalPriority",
            a.eval_priority.filter(|&p| p != 0).map(Value::from),
        ),
    ]
    .into_iter()
    .filter_map(|(k, v)| Some((k.to_owned(), v?)))
    .collect();
    let body = Value::Object(body);
    let answer = match rt.block_on(client.put("/v1/jobs", &[], Some(&body))) {
        Err(ApiError::Status { body, .. }) if a.check_index.is_some() => {
            return report(err, &format!("{}\n{JOB_NOT_UPDATED}", body.trim_end()));
        }
        other => match other
            .map_err(|e| e.to_string())
            .and_then(|resp| serde_json::from_slice::<Value>(&resp.body).map_err(|e| e.to_string()))
        {
            Ok(answer) => answer,
            Err(e) => return report(err, &format!("{ERR_REGISTERING} {e}")),
        },
    };
    let ns = Some(cell(&job, "Namespace"))
        .filter(|n| !n.is_empty())
        .or(a.global.config(env).namespace)
        .unwrap_or_else(|| "default".to_owned());
    let url = output::hints_on(env)
        .then(|| rt.block_on(output::ui_base(&client)))
        .flatten()
        .map(|base| format!("{base}/ui/jobs/{}@{ns}", cell(&job, "ID")));
    let eval = cell(&answer, "EvalID");
    let (code, text) = if a.detach == Some(true) {
        (0, format!("{REGISTERED}\n{EVAL_ID} {eval}\n"))
    } else if eval.is_empty() {
        (0, format!("{REGISTERED}\n"))
    } else {
        let verbose = a.verbose == Some(true);
        (
            rt.block_on(monitor(&client, &eval, verbose, out, err, env)),
            String::new(),
        )
    };
    if let Err(e) = write!(out, "{text}") {
        return report(err, &e.to_string());
    }
    if let Some(url) = url {
        output::hint(err, HINT_RUN, &url);
        // After the monitor the hint ends with a blank line, as recorded.
        if text.is_empty() {
            let _ = writeln!(err);
        }
    }
    code
}
