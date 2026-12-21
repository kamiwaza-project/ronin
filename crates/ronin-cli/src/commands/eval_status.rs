//! `eval status` (`docs/protocol/cli.md`, "`eval status`").

use std::fmt::Write as _;
use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::Value;

use super::{
    ERR_ONE_ARG, Env, EvalStatusArgs, cell, connect,
    eval_list::placement_failures,
    finish, follow, formatted, get_value, newest,
    status::{date, nanos, time_zone},
};
use crate::lookup::{ERR_QUERYING_EVAL, alloc_table, eval_id};
use crate::output::{NONE, ago, columns, format_flags, kv, short_id};
use crate::report;

/// The hint after the evaluation, with the page
/// `evaluations?currentEval=<full id>` (`cli-alloc-eval/eval-status`).
pub const HINT_EVAL: &str = "View evaluation details in the Web UI";

/// `eval status <eval>`: the evaluation's key block and sections; `-json`
/// and `-t` the evaluation (`cli-alloc-eval/eval-status*`); `-monitor`
/// follows it as `job run` does, without a hint
/// (`cli-phase1-flags/eval-status-monitor`).
pub fn eval_status(
    a: &EvalStatusArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, &format!("{ERR_ONE_ARG} <eval>"));
    };
    // Provisional: the format flags are checked before any request (unrecorded).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let (rt, client) = &conn;
    // The evaluation reads carry no namespace (`cli-alloc-eval/eval-status`).
    let id = match rt.block_on(eval_id(client, prefix)) {
        Ok((id, _)) => id,
        Err(e) => return e.print(out, err),
    };
    // shortcut: -monitor wins over -json and -t, unrecorded; check once recorded.
    if a.monitor == Some(true) {
        return follow(&conn, &id, a.verbose, env, out, err);
    }
    let path = format!("/v1/evaluation/{id}");
    let related = [("related", "true".to_owned())];
    let eval = match get_value(rt, client, &path, &related, ERR_QUERYING_EVAL) {
        Ok(eval) => eval,
        Err(e) => return report(err, &e),
    };
    if let Some(text) = formatted(&format, &eval, "Evaluation") {
        return match text {
            Ok(text) => finish(&text, None, &conn, env, out, err),
            Err(e) => report(err, &e),
        };
    }
    let path = format!("{path}/allocations");
    let allocs = match get_value(rt, client, &path, &[], ERR_QUERYING_EVAL) {
        Ok(allocs) => newest(&allocs),
        Err(e) => return report(err, &e),
    };
    let text = view(&eval, &allocs, a.verbose == Some(true), &time_zone(env));
    let page = format!("evaluations?currentEval={id}");
    finish(&text, Some((HINT_EVAL, &page)), &conn, env, out, err)
}

/// The `Plan Annotations` columns and their keys; `-verbose` shows them all,
/// otherwise the first five (`cli-alloc-eval/eval-status`, `eval-status-verbose`).
const PLAN: [(&str, &str); 12] = [
    ("Ignore", "Ignore"),
    ("Place", "Place"),
    ("Stop", "Stop"),
    ("InPlace", "InPlaceUpdate"),
    ("Destructive", "DestructiveUpdate"),
    ("Migrate", "Migrate"),
    ("Canary", "Canary"),
    ("Preemptions", "Preemptions"),
    ("Reschedule Now", "RescheduleNow"),
    ("Reschedule Later", "RescheduleLater"),
    ("Disconnect", "Disconnect"),
    ("Reconnect", "Reconnect"),
];

/// The view: the key block, `Related Evaluations`, `Plan Annotations`,
/// `Failed Placements` and `Placed Allocations`, each when there is
/// something to show (`cli-alloc-eval/eval-status`, `eval-status-blocked`).
fn view(eval: &Value, allocs: &[Value], verbose: bool, tz: &TimeZone) -> String {
    let now = Timestamp::now();
    let id = |v: &Value, key| id_cell(v, key, verbose);
    let when = |key| {
        if verbose {
            date(nanos(eval, key), tz)
        } else {
            ago(eval.get(key).and_then(Value::as_i64).unwrap_or(0), now)
        }
    };
    let status = cell(eval, "Status");
    let description = cell(eval, "StatusDescription");
    let mut blocks = vec![kv(&[
        ("ID", id(eval, "ID")),
        ("Create Time", when("CreateTime")),
        ("Modify Time", when("ModifyTime")),
        ("Status", status.clone()),
        // An empty description shows the status (`eval-status`).
        (
            "Status Description",
            if description.is_empty() {
                status
            } else {
                description
            },
        ),
        ("Type", cell(eval, "Type")),
        ("TriggeredBy", cell(eval, "TriggeredBy")),
        ("Job ID", cell(eval, "JobID")),
        ("Namespace", cell(eval, "Namespace")),
        ("Priority", cell(eval, "Priority")),
        ("Placement Failures", placement_failures(eval)),
        ("Previous Eval", id(eval, "PreviousEval")),
        ("Next Eval", id(eval, "NextEval")),
        ("Blocked Eval", id(eval, "BlockedEval")),
    ])];
    let related = newest(eval.get("RelatedEvals").unwrap_or(&Value::Null));
    if !related.is_empty() {
        blocks.push(related_table(&related, verbose));
    }
    if let Some(groups) = eval
        .pointer("/PlanAnnotations/DesiredTGUpdates")
        .and_then(Value::as_object)
    {
        blocks.push(plan_table(groups, verbose));
    }
    if let Some(failed) = eval
        .get("FailedTGAllocs")
        .and_then(Value::as_object)
        .filter(|f| !f.is_empty())
    {
        let mut text = String::from("Failed Placements\n");
        for (group, m) in failed {
            text.push_str(&failed_group(group, m));
        }
        blocks.push(text);
        let blocked = cell(eval, "BlockedEval");
        if !blocked.is_empty() {
            blocks.push(format!(
                "Evaluation {:?} waiting for additional capacity to place remainder\n",
                short_id(&blocked, verbose)
            ));
        }
    }
    // shortcut: no allocations leave the section out, as recorded for a failed placement; check once a recording has none without failures.
    if !allocs.is_empty() {
        let table = alloc_table(allocs, verbose, false, now, tz);
        blocks.push(format!("Placed Allocations\n{table}"));
    }
    blocks.join("\n")
}

/// An ID cell: short unless `verbose`, `<none>` when empty.
fn id_cell(v: &Value, key: &str, verbose: bool) -> String {
    let id = cell(v, key);
    if id.is_empty() {
        NONE.to_owned()
    } else {
        short_id(&id, verbose).to_owned()
    }
}

/// `Related Evaluations` (`cli-alloc-eval/eval-status-blocked`).
fn related_table(related: &[Value], verbose: bool) -> String {
    let mut rows = vec![
        [
            "ID",
            "Priority",
            "Triggered By",
            "Node ID",
            "Status",
            "Description",
        ]
        .map(str::to_owned)
        .to_vec(),
    ];
    rows.extend(related.iter().map(|e| {
        vec![
            id_cell(e, "ID", verbose),
            cell(e, "Priority"),
            cell(e, "TriggeredBy"),
            id_cell(e, "NodeID", verbose),
            cell(e, "Status"),
            cell(e, "StatusDescription"),
        ]
    }));
    format!("Related Evaluations\n{}", columns(&rows))
}

/// `Plan Annotations`, one row per task group.
fn plan_table(groups: &serde_json::Map<String, Value>, verbose: bool) -> String {
    let plan = if verbose { &PLAN[..] } else { &PLAN[..5] };
    let mut header = vec!["Task Group".to_owned()];
    header.extend(plan.iter().map(|(h, _)| (*h).to_owned()));
    let mut rows = vec![header];
    rows.extend(groups.iter().map(|(group, u)| {
        let mut row = vec![group.clone()];
        row.extend(plan.iter().map(|(_, k)| cell(u, k)));
        row
    }));
    format!("Plan Annotations\n{}", columns(&rows))
}

/// One task group of `Failed Placements`: the count, then a line for the
/// exhausted nodes and for each exhausted dimension
/// (`cli-alloc-eval/eval-status-blocked`).
// shortcut: filtered nodes, classes and quotas are left out, and the count is CoalescedFailures + 1 with "allocation" for one; check once recorded.
pub(crate) fn failed_group(group: &str, m: &Value) -> String {
    let count = m
        .get("CoalescedFailures")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        + 1;
    let noun = if count == 1 {
        "allocation"
    } else {
        "allocations"
    };
    let mut text = format!("Task Group {group:?} (failed to place {count} {noun}):\n");
    let exhausted = m.get("NodesExhausted").and_then(Value::as_u64).unwrap_or(0);
    if exhausted > 0 {
        let _ = writeln!(text, "  * Resources exhausted on {exhausted} nodes");
    }
    for (dim, n) in m
        .get("DimensionExhausted")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        let _ = writeln!(text, "  * Dimension {dim:?} exhausted on {n} nodes");
    }
    text
}
