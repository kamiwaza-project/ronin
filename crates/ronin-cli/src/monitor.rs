//! The evaluation and deployment monitor of `job run`, `job eval`, `job
//! scale`, `job revert`, `job stop`, `job dispatch` and `job periodic force`
//! (`docs/protocol/cli.md`, "The monitor").

use std::io::Write;

use jiff::Timestamp;
use ronin_api::{ApiError, Client, Response};
use serde_json::Value;

use crate::commands::job_deployments::latest_block;
use crate::commands::status::{date, time_zone};
use crate::commands::{Env, cell};
use crate::lookup::{ERR_QUERYING_EVAL, newest_first};
use crate::output::short_id;
use crate::report;

/// Prefix of a failed deployment read, followed by the error.
///
/// Provisional (CLI core plan Q19): no recording has one.
pub const ERR_QUERYING_DEPLOYMENT: &str = "Error querying deployment:";

/// An answer the monitor would block on carries no `X-Nomad-Index` (or 0),
/// after [`ERR_QUERYING_EVAL`] or [`ERR_QUERYING_DEPLOYMENT`]: a blocking
/// read at index 0 returns at once, so following it would spin.
///
/// Provisional (CLI core plan Q19): a compatible agent always sends the
/// header (spec 04, BQ-1); no recording lacks it.
pub const ERR_NO_INDEX: &str = "the answer carries no X-Nomad-Index to wait on";

/// Follows the evaluation `eval_id`, then the deployment it names, and
/// returns the exit code: 1 for a failed deployment
/// (`cli-job-writes/run-failing`), 0 otherwise. Times are the local clock
/// in the `TZ` of `env`; `verbose` prints full IDs.
///
/// Provisional (Q19), unrecorded: an evaluation still `pending` is read
/// again with blocking reads; one that ends other than `complete` stops the
/// monitor with exit 1; a failed read prints [`ERR_QUERYING_EVAL`] or
/// [`ERR_QUERYING_DEPLOYMENT`] and the error, with exit 1, and so does an
/// answer to block on without an index ([`ERR_NO_INDEX`]).
pub async fn monitor(
    client: &Client,
    eval_id: &str,
    verbose: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
    env: Env<'_>,
) -> u8 {
    match follow(client, eval_id, verbose, out, env).await {
        Ok(code) => code,
        Err(e) => report(err, &e),
    }
}

async fn follow(
    client: &Client,
    eval_id: &str,
    verbose: bool,
    out: &mut dyn Write,
    env: Env<'_>,
) -> Result<u8, String> {
    let tz = time_zone(env);
    let now = || date(Some(Timestamp::now()), &tz);
    let id = |id: &str| short_id(id, verbose).to_owned();
    let mut emit = |text: String| out.write_all(text.as_bytes()).map_err(|e| e.to_string());

    emit(format!(
        "==> {}: Monitoring evaluation \"{}\"\n",
        now(),
        id(eval_id)
    ))?;
    let path = format!("/v1/evaluation/{eval_id}");
    let related = [("related", "true".to_owned())];
    let (mut eval, mut index) = read(client.get(&path, &related).await, ERR_QUERYING_EVAL)?;
    while cell(&eval, "Status") == "pending" {
        (eval, index) = read(
            client
                .get_blocking(&path, &related, wait_on(index, ERR_QUERYING_EVAL)?)
                .await,
            ERR_QUERYING_EVAL,
        )?;
    }
    let (allocs, _) = read(
        client.get(&format!("{path}/allocations"), &[]).await,
        ERR_QUERYING_EVAL,
    )?;

    let status = cell(&eval, "Status");
    let deployment = cell(&eval, "DeploymentID");
    let mut lines = vec![format!(
        "Evaluation triggered by job \"{}\"",
        cell(&eval, "JobID")
    )];
    if !deployment.is_empty() {
        lines.push(format!(
            "Evaluation within deployment: \"{}\"",
            id(&deployment)
        ));
    }
    // Provisional: an allocation the evaluation placed is `created`, one it
    // found is `modified`; newest first, as recorded (`cli-job-writes/scale`).
    let since = eval.get("CreateIndex").and_then(Value::as_u64);
    for a in newest_first(allocs.as_array().map_or(&[], Vec::as_slice)) {
        let created = a.get("CreateIndex").and_then(Value::as_u64) > since;
        lines.push(format!(
            "Allocation \"{}\" {}: node \"{}\", group \"{}\"",
            id(&cell(&a, "ID")),
            if created { "created" } else { "modified" },
            id(&cell(&a, "NodeID")),
            cell(&a, "TaskGroup"),
        ));
    }
    // Printed although the first read showed the final status, as recorded.
    lines.push(format!(
        "Evaluation status changed: \"pending\" -> \"{status}\""
    ));
    for line in lines {
        emit(format!("    {}: {line}\n", now()))?;
    }
    emit(format!(
        "==> {}: Evaluation \"{}\" finished with status \"{status}\"\n",
        now(),
        id(eval_id)
    ))?;
    if status != "complete" {
        return Ok(1);
    }
    if deployment.is_empty() {
        return Ok(0);
    }

    emit(format!(
        "==> {}: Monitoring deployment \"{}\"\n",
        now(),
        id(&deployment)
    ))?;
    let path = format!("/v1/deployment/{deployment}");
    let stale = [("stale", String::new())];
    let (mut d, mut index) = read(client.get(&path, &stale).await, ERR_QUERYING_DEPLOYMENT)?;
    loop {
        // The four spaces are recorded.
        emit(format!(
            "    \n{}\n{}",
            now(),
            latest_block(&d, verbose, &tz)
        ))?;
        if cell(&d, "Status") != "running" {
            return Ok(u8::from(cell(&d, "Status") == "failed"));
        }
        (d, index) = read(
            client
                .get_blocking(&path, &stale, wait_on(index, ERR_QUERYING_DEPLOYMENT)?)
                .await,
            ERR_QUERYING_DEPLOYMENT,
        )?;
    }
}

/// The index to block on: an answer without one (0) is an error,
/// [`ERR_NO_INDEX`] after `what`.
fn wait_on(index: u64, what: &str) -> Result<u64, String> {
    if index == 0 {
        return Err(format!("{what} {ERR_NO_INDEX}"));
    }
    Ok(index)
}

/// A read's body as JSON and its index (0 without one); the error is
/// `what` and the error.
fn read(resp: Result<Response, ApiError>, what: &str) -> Result<(Value, u64), String> {
    let resp = resp.map_err(|e| format!("{what} {e}"))?;
    let body = serde_json::from_slice(&resp.body).map_err(|e| format!("{what} {e}"))?;
    Ok((body, resp.index.unwrap_or_default()))
}
