//! The drain monitor of `node drain` (`docs/protocol/cli.md`, "The drain
//! monitor"). Apart from the job monitor ([`crate::monitor`]): its lines
//! and its requests differ.

use std::collections::HashMap;
use std::io::Write;

use jiff::Timestamp;
use ronin_api::Client;
use serde_json::Value;

use crate::commands::status::{date, time_zone};
use crate::commands::{ERR_QUERYING_NODES, Env, cell, live};
use crate::monitor::{read, wait_on};
use crate::report;

/// Follows the drain of the node `id`, set at the Raft index `index`,
/// after the lines `first`, and returns the exit code: 0 once the drain is complete
/// (`cli-nodes/drain-monitor-alloc`, `drain-monitor-empty`). Each line
/// starts with the local time in the `TZ` of `env`.
///
/// Sequential, unlike the reference's two watchers side by side (Q21): it
/// reads the node's allocations (`?stale=`, then blocking reads) until none
/// runs, then blocks on the node from `index` until its `DrainStrategy` is
/// gone. So `Drain complete` is the last line, as recorded.
///
/// A drain cancelled while allocations run prints `Drain complete`, and
/// the monitor goes on until they stop (`cli-cluster/drain-cancelled`).
/// Known difference (Q21): the reference's node watcher prints the line at
/// the cancel; this sequential monitor sees the cancel only when a blocking
/// allocation read changed nothing (the agent holds one up to
/// `ronin_api::BLOCKING_WAIT`, 300 s) and then reads the node (`?stale=`).
/// In the recorded case the allocation ended first, so ronin printed the
/// line after the allocation lines; the normaliser hides the order. A
/// service allocation keeps it waiting after a cancel (unrecorded).
///
/// Provisional (Q21), unrecorded: an allocation's first read is its
/// baseline, so only later changes print; the node read after a blocking
/// read that changed nothing; a failed read prints [`ERR_QUERYING_NODES`]
/// and the error, with exit 1, and so does an answer to block on without
/// an index ([`crate::monitor::ERR_NO_INDEX`]).
pub async fn drain_monitor(
    client: &Client,
    id: &str,
    index: u64,
    first: &[String],
    out: &mut dyn Write,
    err: &mut dyn Write,
    env: Env<'_>,
) -> u8 {
    match follow(client, id, index, first, out, env).await {
        Ok(()) => 0,
        Err(e) => report(err, &e),
    }
}

async fn follow(
    client: &Client,
    id: &str,
    index: u64,
    first: &[String],
    out: &mut dyn Write,
    env: Env<'_>,
) -> Result<(), String> {
    let tz = time_zone(env);
    let mut emit = |line: String| {
        writeln!(out, "{}: {line}", date(Some(Timestamp::now()), &tz)).map_err(|e| e.to_string())
    };
    for line in first {
        emit(line.clone())?;
    }

    let stale = [("stale", String::new())];
    let what = ERR_QUERYING_NODES;
    let node_path = format!("/v1/node/{id}");
    let path = format!("{node_path}/allocations");
    let (mut allocs, mut at) = read(client.get(&path, &stale).await, what)?;
    let mut before: HashMap<String, Value> = HashMap::new();
    let mut done = false;
    loop {
        let list = allocs.as_array().map_or(&[][..], Vec::as_slice);
        for alloc in list {
            let alloc_id = cell(alloc, "ID");
            if let Some(old) = before.get(&alloc_id) {
                for change in changes(old, alloc) {
                    emit(format!("Alloc \"{alloc_id}\" {change}"))?;
                }
            }
            before.insert(alloc_id, alloc.clone());
        }
        if !list.iter().any(live) {
            break;
        }
        let resp = client.get_blocking(&path, &stale, wait_on(at, what)?).await;
        let (next, next_at) = read(resp, what)?;
        // Nothing changed while it blocked: the drain may be gone.
        if !done
            && next == allocs
            && !draining(&read(client.get(&node_path, &stale).await, what)?.0)
        {
            done = true;
            emit(format!("Drain complete for node {id}"))?;
        }
        (allocs, at) = (next, next_at);
    }
    emit(format!("All allocations on node \"{id}\" have stopped"))?;
    if done {
        return Ok(());
    }

    let mut at = index;
    loop {
        let (node, next) = read(
            client
                .get_blocking(&node_path, &stale, wait_on(at, what)?)
                .await,
            what,
        )?;
        if !draining(&node) {
            break;
        }
        at = next;
    }
    emit(format!("Drain complete for node {id}"))
}

/// Whether `node` still has a `DrainStrategy`.
pub(crate) fn draining(node: &Value) -> bool {
    node.get("DrainStrategy").is_some_and(|d| !d.is_null())
}

/// What changed from `old` to `new` of one allocation, in the recorded
/// order: marked for migration, draining (desired `stop`), then the client
/// status (`cli-nodes/drain-monitor-alloc`).
fn changes(old: &Value, new: &Value) -> Vec<String> {
    let migrate = |a: &Value| a.pointer("/DesiredTransition/Migrate") == Some(&Value::Bool(true));
    let stop = |a: &Value| cell(a, "DesiredStatus") == "stop";
    let (from, to) = (cell(old, "ClientStatus"), cell(new, "ClientStatus"));
    let mut lines = Vec::new();
    if migrate(new) && !migrate(old) {
        lines.push("marked for migration".to_owned());
    }
    if stop(new) && !stop(old) {
        lines.push("draining".to_owned());
    }
    if from != to {
        lines.push(format!("status {from} -> {to}"));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // req: CLI-004 (only what changed prints, in the recorded order;
    // cli-nodes/drain-monitor-alloc)
    #[test]
    fn allocation_changes() {
        let running = json!({"ClientStatus": "running", "DesiredStatus": "run"});
        assert_eq!(changes(&running, &running), Vec::<String>::new());
        let moving = json!({"DesiredTransition": {"Migrate": true}, "DesiredStatus": "stop"});
        assert_eq!(changes(&moving, &moving), Vec::<String>::new());
        let lost = json!({"ClientStatus": "lost", "DesiredStatus": "run"});
        assert_eq!(changes(&running, &lost), ["status running -> lost"]);
        let stopped = json!({"DesiredTransition": {"Migrate": true}, "DesiredStatus": "stop",
                             "ClientStatus": "complete"});
        assert_eq!(
            changes(&running, &stopped),
            [
                "marked for migration",
                "draining",
                "status running -> complete"
            ]
        );
    }
}
