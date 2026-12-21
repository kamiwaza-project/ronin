//! `job history` (`docs/protocol/cli.md`, "`job inspect`, `job history`").

use std::fmt::Write as _;
use std::io::Write;

use serde_json::Value;

use super::{
    ERR_JOB_ARG, ERR_QUERYING_JOB, Env, JobHistoryArgs, cell, finish, formatted, get_value,
    job_inspect::ERR_NO_VERSION,
    job_lookup,
    status::{date, nanos, time_zone},
};
use crate::lookup::ns_query;
use crate::output::{format_flags, go_json, kv};
use crate::report;

/// `-diff-version` without `-p`, before any request
/// (`cli-phase1-flags/history-diff-version`).
pub const ERR_DIFF_WITHOUT_P: &str = "-diff-tag and -diff-version can only be used with -p";

/// `job history <job>`: a key block per version, newest first as the agent
/// lists them; `-p` adds each version's diff to the one before, `-full`
/// the job; `-json` prints the versions (`cli-job-reads/job-history`,
/// `job-history-p`, `job-history-full`, `job-history-json`). `-version`
/// prints one version's block, `-t` runs over the versions, `-p
/// -diff-version <n>` diffs every version with version `n`, which gets no
/// diff itself (`cli-phase1-flags/history-version`, `history-template`,
/// `history-p-diff-version`). No hint.
pub fn job_history(
    a: &JobHistoryArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let diffs = a.p == Some(true);
    if a.diff_version.is_some() && !diffs {
        return report(err, ERR_DIFF_WITHOUT_P);
    }
    let [prefix] = a.args.as_slice() else {
        return report(err, ERR_JOB_ARG);
    };
    // Provisional: the format flags are checked before any request (unrecorded).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    let (conn, id, ns) = match job_lookup(&a.global, prefix, None, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let mut query = ns_query(&ns);
    query.push(("diffs", diffs.to_string()));
    query.extend(a.diff_version.map(|n| ("diff_version", n.to_string())));
    let path = format!("/v1/job/{id}/versions");
    let body = match get_value(&conn.0, &conn.1, &path, &query, ERR_QUERYING_JOB) {
        Ok(body) => body,
        Err(e) => return report(err, &e),
    };
    let versions = body.get("Versions").cloned().unwrap_or(Value::Null);
    let wanted = |v: &Value| {
        a.version
            .is_none_or(|n| v.get("Version") == Some(&n.into()))
    };
    let text = if let Some(text) = formatted(&format, &versions, "Job") {
        // shortcut: -version is ignored with -json and -t, unrecorded; check once recorded.
        match text {
            Ok(text) => text,
            Err(e) => return report(err, &e),
        }
    } else if let Some(n) = a.version
        && !versions.as_array().into_iter().flatten().any(wanted)
    {
        return report(err, &format!("{ERR_NO_VERSION} {n}"));
    } else {
        let tz = time_zone(env);
        let diffs = body.get("Diffs").and_then(Value::as_array);
        let blocks: Vec<String> = versions
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, v)| wanted(v))
            .map(|(i, v)| {
                let mut rows = vec![
                    ("Version", cell(v, "Version")),
                    ("Stable", cell(v, "Stable")),
                    ("Submit Date", date(nanos(v, "SubmitTime"), &tz)),
                ];
                // The oldest version has no diff (`job-history-p`), nor
                // the one -diff-version names (`history-p-diff-version`).
                let base = a
                    .diff_version
                    .is_some_and(|n| v.get("Version") == Some(&n.into()));
                let diff = diffs.and_then(|d| d.get(i)).filter(|_| !base);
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
