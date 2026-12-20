//! `job history` (`docs/protocol/cli.md`, "`job inspect`, `job history`").

use std::fmt::Write as _;
use std::io::Write;

use serde_json::Value;

use super::{
    ERR_JOB_ARG, ERR_QUERYING_JOB, Env, JobHistoryArgs, cell, finish, get_value, job_lookup,
    status::{date, nanos, time_zone},
};
use crate::lookup::ns_query;
use crate::output::{go_json, kv};
use crate::report;

/// `job history <job>`: a key block per version, newest first as the agent
/// lists them; `-p` adds each version's diff to the one before, `-full`
/// the job; `-json` prints the versions (`cli-job-reads/job-history`,
/// `job-history-p`, `job-history-full`, `job-history-json`). No hint.
pub fn job_history(
    a: &JobHistoryArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let diffs = a.p == Some(true);
    let mut query = ns_query(&ns);
    query.push(("diffs", diffs.to_string()));
    let path = format!("/v1/job/{id}/versions");
    let body = match get_value(&conn.0, &conn.1, &path, &query, ERR_QUERYING_JOB) {
        Ok(body) => body,
        Err(e) => return report(err, &e),
    };
    let versions = body.get("Versions").cloned().unwrap_or(Value::Null);
    let text = if a.json == Some(true) {
        go_json(&versions, Some("Job"))
    } else {
        let tz = time_zone(env);
        let diffs = body.get("Diffs").and_then(Value::as_array);
        let blocks: Vec<String> = versions
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(i, v)| {
                let mut rows = vec![
                    ("Version", cell(v, "Version")),
                    ("Stable", cell(v, "Stable")),
                    ("Submit Date", date(nanos(v, "SubmitTime"), &tz)),
                ];
                // The oldest version has no diff (`job-history-p`).
                let diff = diffs.and_then(|d| d.get(i));
                if diff.is_some() {
                    rows.push(("Diff", String::new()));
                }
                // shortcut: -p with -full puts the diff before the job, unrecorded; check once recorded.
                if a.full == Some(true) {
                    rows.push(("Full", "JSON Job:".to_owned()));
                }
                let mut block = kv(&rows);
                if let Some(d) = diff {
                    block.push_str(&job_diff(d));
                }
                if a.full == Some(true) {
                    block.push_str(&go_json(v, Some("Job")));
                }
                block
            })
            .collect();
        blocks.join("\n")
    };
    finish(&text, None, &conn, env, out, err)
}

/// A job diff as `-p` prints it: the job, its fields, then each task group
/// and task with their fields, a marker before each line
/// (`cli-job-reads/job-history-p`).
fn job_diff(d: &Value) -> String {
    let mut out = String::new();
    line(&mut out, 0, d, &format!("Job: {:?}", cell(d, "ID")));
    fields(&mut out, 0, d);
    for g in list(d, "TaskGroups") {
        line(
            &mut out,
            0,
            g,
            &format!("Task Group: {:?}", cell(g, "Name")),
        );
        fields(&mut out, 2, g);
        for t in list(g, "Tasks") {
            line(&mut out, 2, t, &format!("Task: {:?}", cell(t, "Name")));
            fields(&mut out, 4, t);
        }
    }
    out
}

/// The items of the list at `key`; none when it is null.
fn list<'a>(v: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    v.get(key).and_then(Value::as_array).into_iter().flatten()
}

/// The field lines of a diff object: `<marker><name>: "<old>" => "<new>"`.
// shortcut: added and deleted fields print like edited ones, and Objects are left out; check once recorded.
fn fields(out: &mut String, indent: usize, d: &Value) {
    for f in list(d, "Fields") {
        let text = format!(
            "{}: {:?} => {:?}",
            cell(f, "Name"),
            cell(f, "Old"),
            cell(f, "New")
        );
        line(out, indent, f, &text);
    }
}

/// One diff line: `indent` spaces, the marker of the object's `Type`, the
/// text. `Edited` is `+/- `, `None` four spaces (recorded); `Added` `+   `
/// and `Deleted` `-   ` are provisional (CLI core plan Q14).
fn line(out: &mut String, indent: usize, d: &Value, text: &str) {
    let marker = match cell(d, "Type").as_str() {
        "Edited" => "+/- ",
        "Added" => "+   ",
        "Deleted" => "-   ",
        _ => "    ",
    };
    let _ = writeln!(out, "{:indent$}{marker}{text}", "");
}
