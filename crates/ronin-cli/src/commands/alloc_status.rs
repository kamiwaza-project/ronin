//! `alloc status` (`docs/protocol/cli.md`, "`alloc status`").

use std::fmt::Write as _;
use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::Value;

use super::{
    AllocStatusArgs, ERR_ONE_ARG, Env, cell, connect, finish, formatted, get_value,
    status::{date, nanos, time_zone},
};
use crate::lookup::{ERR_QUERYING_ALLOC, alloc_id, ns_query};
use crate::output::{NONE, ago, columns, format_flags, kv, short_id};
use crate::report;

/// The hint after the allocation, with the page `allocations/<full id>`
/// (`cli-alloc-eval/alloc-status`).
pub const HINT_ALLOC: &str = "View allocation details in the Web UI";

/// What a time the allocation has not reached prints (`Finished At`,
/// `Last Restart`; `cli-alloc-eval/alloc-status`).
const NOT_YET: &str = "N/A";

/// `alloc status <alloc>`: the allocation's key block and task sections,
/// with `-verbose` its placement metrics; `-short` a task table; `-json`
/// and `-t` the allocation (`cli-alloc-eval/alloc-status*`).
pub fn alloc_status(
    a: &AllocStatusArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, &format!("{ERR_ONE_ARG} <alloc>"));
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
    let (id, ns) = match rt.block_on(alloc_id(client, prefix)) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let path = format!("/v1/allocation/{id}");
    let alloc = match get_value(rt, client, &path, &ns_query(&ns), ERR_QUERYING_ALLOC) {
        Ok(alloc) => alloc,
        Err(e) => return report(err, &e),
    };
    if let Some(text) = formatted(&format, &alloc, "Allocation") {
        return match text {
            Ok(text) => finish(&text, None, &conn, env, out, err),
            Err(e) => report(err, &e),
        };
    }
    let verbose = a.verbose == Some(true);
    let tz = time_zone(env);
    let now = Timestamp::now();
    let page = format!("allocations/{id}");
    let hint = Some((HINT_ALLOC, page.as_str()));
    if a.short == Some(true) {
        // Provisional (Q12): -short gets the hint too; recorded with hints off only.
        return finish(
            &short(&alloc, verbose, now, &tz),
            hint,
            &conn,
            env,
            out,
            err,
        );
    }
    // Client routes (Q12): a failed read leaves out what needs it.
    let client_read = |what: &str| {
        let path = format!("/v1/client/allocation/{id}/{what}");
        get_value(rt, client, &path, &[], "").ok()
    };
    // Read as the reference reads it; it answered null, so what checks print is unrecorded.
    let _ = client_read("checks");
    let stats = client_read("stats");
    let text = view(&alloc, stats.as_ref(), verbose, now, &tz);
    finish(&text, hint, &conn, env, out, err)
}

/// A time at `key`: relative, or to the second in `tz` with `verbose`.
fn when(item: &Value, key: &str, verbose: bool, now: Timestamp, tz: &TimeZone) -> String {
    if verbose {
        date(nanos(item, key), tz)
    } else {
        ago(item.get(key).and_then(Value::as_i64).unwrap_or(0), now)
    }
}

/// The task states, by task name.
fn tasks(alloc: &Value) -> impl Iterator<Item = (&String, &Value)> {
    alloc
        .get("TaskStates")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
}

/// The events of a task state, oldest first.
fn events(state: &Value) -> &[Value] {
    state
        .get("Events")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

/// `-short`: `ID`, `Name`, `Created`, `Modified`, then `Tasks`
/// (`cli-alloc-eval/alloc-status-short`).
fn short(alloc: &Value, verbose: bool, now: Timestamp, tz: &TimeZone) -> String {
    let head = kv(&[
        ("ID", cell(alloc, "ID")),
        ("Name", cell(alloc, "Name")),
        ("Created", when(alloc, "CreateTime", verbose, now, tz)),
        ("Modified", when(alloc, "ModifyTime", verbose, now, tz)),
    ]);
    let mut rows = vec![
        ["Name", "State", "Last Event", "Time", "Lifecycle"]
            .map(str::to_owned)
            .to_vec(),
    ];
    let lifecycles = alloc.pointer("/AllocatedResources/TaskLifecycles");
    rows.extend(tasks(alloc).map(|(name, state)| {
        let last = events(state).last().unwrap_or(&Value::Null);
        // shortcut: a task with a lifecycle prints its hook, unrecorded; check once recorded.
        let lifecycle = lifecycles
            .and_then(|l| l.get(name))
            .and_then(|l| l.get("Hook"))
            .and_then(Value::as_str)
            .unwrap_or("main");
        vec![
            name.clone(),
            cell(state, "State"),
            cell(last, "Type"),
            date(nanos(last, "Time"), tz),
            lifecycle.to_owned(),
        ]
    }));
    format!("{head}\nTasks\n{}", columns(&rows))
}

/// The full view: the key block, each task's sections, and with `verbose`
/// the placement metrics (`cli-alloc-eval/alloc-status`, `alloc-status-verbose`,
/// `alloc-status-stopped`).
fn view(
    alloc: &Value,
    stats: Option<&Value>,
    verbose: bool,
    now: Timestamp,
    tz: &TimeZone,
) -> String {
    let id = |key| short_id(&cell(alloc, key), verbose).to_owned();
    let desired = cell(alloc, "DesiredDescription");
    let mut rows = vec![
        ("ID", cell(alloc, "ID")),
        ("Eval ID", id("EvalID")),
        ("Name", cell(alloc, "Name")),
        ("Node ID", id("NodeID")),
        ("Node Name", cell(alloc, "NodeName")),
        ("Job ID", cell(alloc, "JobID")),
        // The allocation holds its job; the version is the job's.
        (
            "Job Version",
            cell(alloc.get("Job").unwrap_or(&Value::Null), "Version"),
        ),
        ("Client Status", cell(alloc, "ClientStatus")),
        ("Client Description", cell(alloc, "ClientDescription")),
        ("Desired Status", cell(alloc, "DesiredStatus")),
        (
            "Desired Description",
            if desired.is_empty() {
                NONE.to_owned()
            } else {
                desired
            },
        ),
        ("Created", when(alloc, "CreateTime", verbose, now, tz)),
        ("Modified", when(alloc, "ModifyTime", verbose, now, tz)),
    ];
    if !cell(alloc, "DeploymentID").is_empty() {
        rows.push(("Deployment ID", id("DeploymentID")));
        rows.push(("Deployment Health", health(alloc)));
    }
    let metrics = alloc.get("Metrics").unwrap_or(&Value::Null);
    if verbose {
        rows.extend([
            ("Evaluated Nodes", cell(metrics, "NodesEvaluated")),
            ("Filtered Nodes", cell(metrics, "NodesFiltered")),
            ("Exhausted Nodes", cell(metrics, "NodesExhausted")),
            (
                "Allocation Time",
                go_duration(
                    metrics
                        .get("AllocationTime")
                        .and_then(Value::as_u64)
                        .unwrap_or(0),
                ),
            ),
            ("Failures", cell(metrics, "CoalescedFailures")),
        ]);
    }
    let mut blocks = vec![kv(&rows)];
    for (name, state) in tasks(alloc) {
        blocks.extend(task(alloc, name, state, stats, tz));
    }
    if verbose && let Some(scores) = placement(metrics) {
        blocks.push(scores);
    }
    blocks.join("\n")
}

/// `Deployment Health`: `healthy` (recorded); `unhealthy` and, before the
/// deployment decided, `unset` are provisional (CLI core plan Q12).
fn health(alloc: &Value) -> String {
    match alloc
        .pointer("/DeploymentStatus/Healthy")
        .and_then(Value::as_bool)
    {
        Some(true) => "healthy",
        Some(false) => "unhealthy",
        None => "unset",
    }
    .to_owned()
}

/// A task's blocks: its state and `Task Resources` (left out without
/// `/stats`, Q12), `Task Events`, `Recent Events` (newest first).
fn task(
    alloc: &Value,
    name: &str,
    state: &Value,
    usage: Option<&Value>,
    tz: &TimeZone,
) -> Vec<String> {
    let mut head = format!("Task {name:?} is {:?}\n", cell(state, "State"));
    if let Some(usage) = usage {
        let _ = write!(head, "Task Resources:\n{}", resources(alloc, name, usage));
    }
    let at = |key| {
        let time = state
            .get(key)
            .and_then(Value::as_str)
            .and_then(|t| t.parse::<Timestamp>().ok());
        time.map_or_else(|| NOT_YET.to_owned(), |t| date(Some(t), tz))
    };
    let task_events = kv(&[
        ("Started At", at("StartedAt")),
        ("Finished At", at("FinishedAt")),
        ("Total Restarts", cell(state, "Restarts")),
        ("Last Restart", at("LastRestart")),
    ]);
    let mut rows = vec![["Time", "Type", "Description"].map(str::to_owned).to_vec()];
    // shortcut: every event is listed; the reference may cut long lists, unrecorded.
    rows.extend(events(state).iter().rev().map(|e| {
        vec![
            date(nanos(e, "Time"), tz),
            cell(e, "Type"),
            cell(e, "DisplayMessage"),
        ]
    }));
    vec![
        head,
        format!("Task Events:\n{task_events}"),
        format!("Recent Events:\n{}", columns(&rows)),
    ]
}

/// The `Task Resources` table: CPU and memory used out of the task's own,
/// the group's disk, addresses (`cli-alloc-eval/alloc-status`).
// shortcut: Addresses stays empty, as recorded for a task without a network; fill it once a recording has ports.
fn resources(alloc: &Value, name: &str, stats: &Value) -> String {
    let own = alloc
        .pointer("/AllocatedResources/Tasks")
        .and_then(|t| t.get(name))
        .unwrap_or(&Value::Null);
    let usage = stats
        .get("Tasks")
        .and_then(|t| t.get(name))
        .and_then(|t| t.get("ResourceUsage"))
        .unwrap_or(&Value::Null);
    let number = |v: &Value, ptr: &str| v.pointer(ptr).and_then(Value::as_f64).unwrap_or(0.0);
    let mib = |mb: f64| ibytes(mb * 1024.0 * 1024.0);
    let cpu = format!(
        "{:.0}/{} MHz",
        number(usage, "/CpuStats/TotalTicks"),
        number(own, "/Cpu/CpuShares")
    );
    let memory = format!(
        "{}/{}",
        ibytes(number(usage, "/MemoryStats/RSS")),
        mib(number(own, "/Memory/MemoryMB"))
    );
    let disk = mib(number(alloc, "/AllocatedResources/Shared/DiskMB"));
    columns(&[
        ["CPU", "Memory", "Disk", "Addresses"]
            .map(str::to_owned)
            .to_vec(),
        vec![cpu, memory, disk, String::new()],
    ])
}

/// Bytes in binary units: `0 B`, `1.4 MiB`, `32 MiB` (one decimal below 10).
///
/// Recorded whole: `0 B`, `32 MiB`, `300 MiB`, `12 GiB`, `92 GiB`
/// (`cli-alloc-eval/alloc-status`, `cli-nodes/node-status-alloc`; 12 GiB is
/// 11.6 rounded). Provisional (CLI core plan Q12, Q20): the one-decimal form,
/// `KiB` and `TiB`; the used memory is masked in the recordings (`<measured>`).
pub(super) fn ibytes(bytes: f64) -> String {
    let units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < units.len() {
        value /= 1024.0;
        unit += 1;
    }
    let unit = units.get(unit).copied().unwrap_or("B");
    if unit != "B" && value < 10.0 {
        format!("{value:.1} {unit}")
    } else {
        format!("{value:.0} {unit}")
    }
}

/// Nanoseconds as a Go duration: `96.625µs`, `1.5ms`, `0s`.
///
/// Provisional (CLI core plan Q12): `Allocation Time` is masked in the
/// recordings (`<measured>`).
fn go_duration(nanos: u64) -> String {
    let (unit, size, digits) = match nanos {
        // 0 falls through to seconds: `0s`, as Go prints it.
        1..1_000 => ("ns", 1, 0),
        1_000..1_000_000 => ("µs", 1_000, 3),
        1_000_000..1_000_000_000 => ("ms", 1_000_000, 6),
        _ => ("s", 1_000_000_000, 9),
    };
    let fraction = format!("{:0digits$}", nanos % size);
    let fraction = fraction.trim_end_matches('0');
    let dot = if fraction.is_empty() { "" } else { "." };
    format!("{}{dot}{fraction}{unit}", nanos / size)
}

/// `Placement Metrics`: per scored node its scores and `final score`, the
/// scorer names from the first node (`cli-alloc-eval/alloc-status-verbose`).
fn placement(metrics: &Value) -> Option<String> {
    let nodes = metrics.get("ScoreMetaData")?.as_array()?;
    let names: Vec<String> = nodes
        .first()?
        .get("Scores")?
        .as_object()?
        .keys()
        .cloned()
        .collect();
    let mut header = vec!["Node".to_owned()];
    header.extend(names.iter().cloned());
    header.push("final score".to_owned());
    let mut rows = vec![header];
    let score = |v: Option<&Value>| g3(v.and_then(Value::as_f64).unwrap_or(0.0));
    rows.extend(nodes.iter().map(|n| {
        let mut row = vec![cell(n, "NodeID")];
        row.extend(
            names
                .iter()
                .map(|k| score(n.get("Scores").and_then(|s| s.get(k)))),
        );
        row.push(score(n.get("NormScore")));
        row
    }));
    Some(format!("Placement Metrics\n{}", columns(&rows)))
}

/// A score to three significant digits, trailing zeros cut: `0.0192`, `0`
/// (`cli-alloc-eval/alloc-status-verbose`).
// shortcut: Go's %.3g switches to an exponent below 1e-4; scores that small print as fixed decimals here.
fn g3(v: f64) -> String {
    if v == 0.0 || !v.is_finite() {
        return "0".to_owned();
    }
    // log10 of a finite non-zero f64 lies within ±400.
    #[allow(clippy::cast_possible_truncation)]
    let magnitude = v.abs().log10().floor() as i32;
    let decimals = usize::try_from(2 - magnitude).unwrap_or(0);
    let text = format!("{v:.decimals$}");
    if text.contains('.') {
        text.trim_end_matches('0').trim_end_matches('.').to_owned()
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CLI-003 (Task Resources sizes, Allocation Time and placement
    // scores in the reference's forms, cli-alloc-eval/alloc-status-verbose)
    #[test]
    fn measured_formats() {
        for (bytes, want) in [
            (0.0, "0 B"),
            (1023.0, "1023 B"),
            (1024.0, "1.0 KiB"),
            (1_468_006.0, "1.4 MiB"),
            (33_554_432.0, "32 MiB"),
            (10_240.0, "10 KiB"),
            (2f64.powi(51), "2048 TiB"),
            (1e15, "909 TiB"),
        ] {
            assert_eq!(ibytes(bytes), want);
        }
        for (nanos, want) in [
            (0, "0s"),
            (7, "7ns"),
            (1_000, "1µs"),
            (96_625, "96.625µs"),
            (1_500_000, "1.5ms"),
            (2_000_000_000, "2s"),
        ] {
            assert_eq!(go_duration(nanos), want);
        }
        for (v, want) in [
            (0.0, "0"),
            (0.019_186_934, "0.0192"),
            (0.5, "0.5"),
            (-0.25, "-0.25"),
            (12.34, "12.3"),
            (123.4, "123"),
            (f64::NAN, "0"),
        ] {
            assert_eq!(g3(v), want, "{v}");
        }
        let metrics = serde_json::json!({"ScoreMetaData": [{"NodeID": "n", "NormScore": 0.5, "Scores": {"b": 0.25, "a": 0.0}}]});
        assert_eq!(
            placement(&metrics).unwrap(),
            "Placement Metrics\nNode  a  b     final score\nn     0  0.25  0.5\n"
        );
        assert_eq!(placement(&serde_json::json!({"ScoreMetaData": []})), None);
        assert_eq!(
            placement(&serde_json::json!({"ScoreMetaData": [{"Scores": null}]})),
            None
        );
    }
}
