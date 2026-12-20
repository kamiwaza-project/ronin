//! `job plan` (`docs/protocol/cli.md`, "`job plan`").

use std::fmt::Write as _;
use std::io::Write;

use serde_json::{Value, json};

use super::{Env, JobPlanArgs, cell, connect, jobspec};
use crate::report;

/// The dry-run section's first line (`cli-job-writes/plan-new`).
pub const DRY_RUN: &str = "Scheduler dry-run:";

/// The dry-run line when every task group was placed
/// (`cli-job-writes/plan-new`).
pub const ALL_PLACED: &str = "- All tasks successfully allocated.";

/// The dry-run line when the answer names failed placements
/// (`FailedTGAllocs`).
///
/// Provisional (CLI core plan Q17): unrecorded.
pub const NOT_ALL_PLACED: &str = "- Not every task group could be placed.";

/// The paragraph after the `-check-index` advice, line breaks as recorded
/// (`cli-job-writes/plan-new`).
pub const CHECK_INDEX_ADVICE: &str =
    "When running the job with the check-index flag, the job will only be run if the
job modify index given matches the server-side version. If the index has
changed, another user has modified the job and the plan's results are
potentially invalid.";

/// The marker of a `Deleted` diff.
///
/// Provisional (Q17): no recorded plan deletes anything.
pub const DELETED: &str = "-";

/// The exit code of every `job plan` error ("Error determining plan
/// results", public `job plan` command page,
/// developer.hashicorp.com/nomad/commands/job/plan; unrecorded).
pub const EXIT_PLAN_ERROR: u8 = 255;

/// Prefix of a failed plan request, followed by the error.
///
/// Provisional (Q17): unrecorded.
pub const ERR_PLANNING: &str = "Error planning the job:";

/// `job plan -json <file>`: `PUT /v1/job/<id>/plan` with the job, then the
/// diff tree (not with `-diff=false`), the dry run and the `-check-index`
/// advice. Exit 1 when the diff has changes, 0 when it has none
/// (`cli-job-writes/plan-new`, `plan-unchanged`, `plan-no-diff`), and
/// [`EXIT_PLAN_ERROR`] after an error. No hint.
///
/// `-verbose` prints the same, as recorded for a `Meta` change
/// (`plan-meta-verbose`). Provisional (Q17): `-policy-override` sends
/// `"PolicyOverride": true`.
pub fn job_plan(a: &JobPlanArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let answer = jobspec::read(a.json, &a.args).and_then(|(path, _, job)| {
        let (rt, client) = connect(&a.global, env)?;
        let body = json!({
            "Job": job, "Diff": true, "PolicyOverride": a.policy_override == Some(true),
            "Region": "", "Namespace": "", "SecretID": "",
        });
        let resp = rt
            .block_on(client.put(
                &format!("/v1/job/{}/plan", cell(&job, "ID")),
                &[],
                Some(&body),
            ))
            .map_err(|e| format!("{ERR_PLANNING} {e}"))?;
        let answer: Value =
            serde_json::from_slice(&resp.body).map_err(|e| format!("{ERR_PLANNING} {e}"))?;
        Ok((path, answer))
    });
    let (path, answer) = match answer {
        Ok(found) => found,
        Err(e) => {
            report(err, &e);
            return EXIT_PLAN_ERROR;
        }
    };
    let diff = answer.get("Diff").unwrap_or(&Value::Null);
    let mut text = if a.diff == Some(false) {
        String::new()
    } else {
        format!("{}\n", tree(diff))
    };
    let failed = answer
        .get("FailedTGAllocs")
        .and_then(Value::as_object)
        .is_some_and(|f| !f.is_empty());
    let index = cell(&answer, "JobModifyIndex");
    let _ = write!(
        text,
        "{DRY_RUN}\n{}\n\nJob Modify Index: {index}\nTo submit the job with version verification run:\n\nnomad job run -check-index {index} {path}\n\n{CHECK_INDEX_ADVICE}\n",
        if failed { NOT_ALL_PLACED } else { ALL_PLACED }
    );
    match write!(out, "{text}") {
        Ok(()) => u8::from(!matches!(cell(diff, "Type").as_str(), "None" | "")),
        Err(e) => {
            report(err, &e.to_string());
            EXIT_PLAN_ERROR
        }
    }
}

/// The diff tree: the job, its fields when edited, each task group with its
/// update counts, its fields when edited, and its tasks (Q17). Each line is
/// indented two spaces per level, then its marker padded to the widest
/// marker of the tree and a space (no padding when no line has one).
///
/// Provisional (Q17): the diff's `Objects` are not printed (no recorded plan
/// edits one); an added or deleted field prints like an edited one.
fn tree(diff: &Value) -> String {
    let mut lines: Vec<(usize, &str, String)> = Vec::new();
    // A node's line; its changed fields follow at `fields`' depth.
    let mut node =
        |depth: usize, fields: usize, d: &Value, what: &str, key: &str, extra: String| {
            lines.push((
                depth,
                marker(d),
                format!("{what}: {:?}{extra}", cell(d, key)),
            ));
            if cell(d, "Type") == "Edited" {
                for f in list(d, "Fields").filter(|f| cell(f, "Type") != "None") {
                    let (old, new) = (cell(f, "Old"), cell(f, "New"));
                    let text = format!("{}: {old:?} => {new:?}{}", cell(f, "Name"), notes(f));
                    lines.push((fields, marker(f), text));
                }
            }
        };
    node(0, 0, diff, "Job", "ID", String::new());
    for g in list(diff, "TaskGroups") {
        let counts: Vec<String> = g
            .get("Updates")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .map(|(k, n)| format!("{n} {k}"))
            .collect();
        let counts = if counts.is_empty() {
            String::new()
        } else {
            format!(" ({})", counts.join(", "))
        };
        node(0, 1, g, "Task Group", "Name", counts);
        for t in list(g, "Tasks") {
            node(1, 2, t, "Task", "Name", notes(t));
        }
    }
    let width = lines.iter().map(|l| l.1.len()).max().unwrap_or(0);
    let mut text = String::new();
    for (depth, mark, line) in lines {
        let pad = if width == 0 {
            String::new()
        } else {
            format!("{mark:<width$} ")
        };
        let _ = writeln!(text, "{}{pad}{line}", "  ".repeat(depth));
    }
    text
}

/// A diff's marker by its `Type` (`cli-job-writes/plan-new`, `plan-meta`;
/// [`DELETED`] provisional).
fn marker(d: &Value) -> &'static str {
    match cell(d, "Type").as_str() {
        "Added" => "+",
        "Deleted" => DELETED,
        "Edited" => "+/-",
        _ => "",
    }
}

/// ` (<annotations>)`, joined by `, ` (provisional for more than one), or
/// nothing.
fn notes(d: &Value) -> String {
    let notes: Vec<&str> = list(d, "Annotations").filter_map(Value::as_str).collect();
    if notes.is_empty() {
        String::new()
    } else {
        format!(" ({})", notes.join(", "))
    }
}

/// The items of the list under `key`; none when it is no list.
fn list<'a>(d: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    d.get(key).and_then(Value::as_array).into_iter().flatten()
}
