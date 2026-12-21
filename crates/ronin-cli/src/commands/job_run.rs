//! `job run` and `run` (`docs/protocol/cli.md`, "Job writes", "The
//! monitor").

use std::io::Write;

use ronin_api::{ApiError, Client};
use serde_json::{Map, Value, json};
use tokio::runtime::Runtime;

use super::{Env, JobRunArgs, cell, connect, jobspec};
use crate::global::Global;
use crate::monitor::monitor;
use crate::output;
use crate::{ERR_HCL, report};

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
/// alone; the hint as [`job_page`] has it.
///
/// `-consul-namespace` and `-vault-namespace` set the job's
/// `ConsulNamespace` and `VaultNamespace`, `-preserve-resources` adds
/// `"PreserveResources": true`; `-output` prints the job and sends nothing
/// (`cli-phase1-flags/run-*`). The HCL-only `-var`, `-var-file` and
/// `-hcl2-strict` answer [`ERR_HCL`] before anything else (CLI core plan R2).
pub fn job_run(a: &JobRunArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    if !a.var.is_empty() || !a.var_file.is_empty() || a.hcl2_strict.is_some() {
        return report(err, ERR_HCL);
    }
    let (_, source, mut job) = match jobspec::read(a.json, &a.args) {
        Ok(file) => file,
        Err(e) => return report(err, &e),
    };
    if let Some(fields) = job.as_object_mut() {
        for (key, flag) in [
            ("ConsulNamespace", &a.consul_namespace),
            ("VaultNamespace", &a.vault_namespace),
        ] {
            if let Some(ns) = flag {
                fields.insert(key.to_owned(), ns.as_str().into());
            }
        }
    }
    if a.output == Some(true) {
        return match write!(out, "{}", jobspec::output(&job)) {
            Ok(()) => 0,
            Err(e) => report(err, &e.to_string()),
        };
    }
    let conn = match connect(&a.global, env) {
        Ok(conn) => conn,
        Err(e) => return report(err, &e),
    };
    let (rt, client) = &conn;
    let on = |flag: Option<bool>| (flag == Some(true)).then_some(Value::Bool(true));
    let submission =
        json!({"Source": source, "Format": "json", "VariableFlags": null, "Variables": ""});
    let body: Map<String, Value> = [
        ("Submission", Some(submission)),
        ("Job", Some(job.clone())),
        ("PreserveResources", on(a.preserve_resources)),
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
    let url = job_page(
        &conn,
        &a.global,
        env,
        &cell(&job, "ID"),
        &cell(&job, "Namespace"),
    );
    let eval = cell(&answer, "EvalID");
    let (code, text) = if a.detach == Some(true) {
        (0, format!("{REGISTERED}\n{EVAL_ID} {eval}\n"))
    } else if eval.is_empty() {
        (0, format!("{REGISTERED}\n"))
    } else {
        let verbose = a.verbose == Some(true);
        (
            rt.block_on(monitor(client, &eval, verbose, out, err, env)),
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

/// With hints on, the Web UI page of the job `id` for the hint after a
/// write, read after `GET /v1/agent/self` ([`output::ui_base`]):
/// `<address>/ui/jobs/<id>@<ns>`, `ns` else the configured namespace, else
/// `default`. A child job's `/` is escaped (`cli-job-writes/dispatch`).
// shortcut: only `/` is escaped, the one character recorded; escape the rest like a path segment once recorded.
pub(super) fn job_page(
    (rt, client): &(Runtime, Client),
    global: &Global,
    env: Env<'_>,
    id: &str,
    ns: &str,
) -> Option<String> {
    let ns = Some(ns.to_owned())
        .filter(|n| !n.is_empty())
        .or(global.config(env).namespace)
        .unwrap_or_else(|| "default".to_owned());
    let base = output::hints_on(env)
        .then(|| rt.block_on(output::ui_base(client)))
        .flatten()?;
    Some(format!("{base}/ui/jobs/{}@{ns}", id.replace('/', "%2F")))
}
