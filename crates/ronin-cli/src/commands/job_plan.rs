//! `job plan` (`docs/protocol/cli.md`, "`job plan`").

use std::fmt::Write as _;
use std::io::Write;

use serde_json::{Value, json};

use super::eval_status::failed_group;
use super::{Env, JobPlanArgs, cell, connect, jobspec};
use crate::report;

/// The dry-run section's first line (`cli-job-writes/plan-new`).
pub const DRY_RUN: &str = "Scheduler dry-run:";

/// The dry-run line when every task group was placed
/// (`cli-job-writes/plan-new`).
pub const ALL_PLACED: &str = "- All tasks successfully allocated.";

/// The dry-run line when the answer names failed placements
/// (`FailedTGAllocs`), before each group's `eval status` block indented by
/// two spaces (`cli-job-plan/plan-placement-failed`).
pub const FAILED_PLACEMENTS: &str = "- WARNING: Failed to place all allocations.";

/// The paragraph after the `-check-index` advice, line breaks as recorded
/// (`cli-job-writes/plan-new`).
pub const CHECK_INDEX_ADVICE: &str =
    "When running the job with the check-index flag, the job will only be run if the
job modify index given matches the server-side version. If the index has
changed, another user has modified the job and the plan's results are
potentially invalid.";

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
/// `-verbose` prints the same, as recorded for a `Meta` and a `Config`
/// change (`plan-meta-verbose`, `cli-job-plan/plan-config-verbose`). Provisional (Q17): `-policy-override` sends
/// `"PolicyOverride": true`. The HCL-only flags answer
/// [`ERR_HCL`](crate::ERR_HCL) before any request (CLI core plan R2).
pub fn job_plan(a: &JobPlanArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let answer = a
        .hcl
        .refuse()
        .and_then(|()| jobspec::read(a.json, &a.args))
        .and_then(|(path, _, job)| {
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
    let _ = writeln!(text, "{DRY_RUN}");
    match answer
        .get("FailedTGAllocs")
        .and_then(Value::as_object)
        .filter(|f| !f.is_empty())
    {
        None => {
            let _ = writeln!(text, "{ALL_PLACED}");
        }
        Some(failed) => {
            let _ = writeln!(text, "{FAILED_PLACEMENTS}");
            for (group, m) in failed {
                for line in failed_group(group, m).lines() {
                    let _ = writeln!(text, "  {line}");
                }
            }
        }
    }
    let index = cell(&answer, "JobModifyIndex");
    let _ = write!(
        text,
        "\nJob Modify Index: {index}\nTo submit the job with version verification run:\n\nnomad job run -check-index {index} {path}\n\n{CHECK_INDEX_ADVICE}\n"
    );
    match write!(out, "{text}") {
        Ok(()) => u8::from(!matches!(cell(diff, "Type").as_str(), "None" | "")),
        Err(e) => {
            report(err, &e.to_string());
            EXIT_PLAN_ERROR
        }
    }
}

/// A line of the diff tree: its depth, its marker and its text.
type Line = (usize, &'static str, String);

/// The diff tree (`cli-job-writes/plan-*`, `cli-job-plan/plan-*`, Q17): the
/// job, each task group with its update counts, and its tasks; an edited
/// node's fields and objects follow it one level deeper (the job's at its
/// level). Each line is indented two spaces per level, then its marker padded
/// to the widest marker below the job line and a space (no padding when none
/// has one); the job line pads its own marker. A blank line separates task
/// groups.
fn tree(diff: &Value) -> String {
    let mut lines: Vec<Line> = Vec::new();
    if cell(diff, "Type") == "Edited" {
        details(&mut lines, 0, diff);
    }
    for (i, g) in list(diff, "TaskGroups").enumerate() {
        // Task groups are separated by a blank line (`cli-phase1-flags/plan-group`).
        if i > 0 {
            lines.push((0, "", String::new()));
        }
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
        lines.push((
            0,
            marker(g),
            format!("Task Group: {:?}{counts}", cell(g, "Name")),
        ));
        if cell(g, "Type") == "Edited" {
            details(&mut lines, 1, g);
        }
        for t in list(g, "Tasks") {
            lines.push((
                1,
                marker(t),
                format!("Task: {:?}{}", cell(t, "Name"), notes(t)),
            ));
            if cell(t, "Type") == "Edited" {
                details(&mut lines, 2, t);
            }
        }
    }
    let pad = |mark: &str, width: usize| {
        if width == 0 {
            String::new()
        } else {
            format!("{mark:<width$} ")
        }
    };
    let job = marker(diff);
    let mut text = format!("{}Job: {:?}\n", pad(job, job.len()), cell(diff, "ID"));
    let width = lines.iter().map(|l| l.1.len()).max().unwrap_or(0);
    for (depth, mark, line) in lines {
        if line.is_empty() {
            text.push('\n');
            continue;
        }
        let _ = writeln!(text, "{}{}{line}", "  ".repeat(depth), pad(mark, width));
    }
    text
}

/// The fields of a node at `depth`, names padded so their values line up,
/// then each object as `Name {`, its own fields and objects one level
/// deeper, and `}` (`cli-job-plan/plan-config`, `plan-meta-added`,
/// `plan-placement-failed`). A field prints `"old" => "new"` when edited,
/// its old value when deleted, its new value otherwise.
///
/// Provisional (Q17): only edited objects are recorded; an added or deleted
/// one prints its fields the same way.
fn details(lines: &mut Vec<Line>, depth: usize, node: &Value) {
    let width = list(node, "Fields")
        .map(|f| cell(f, "Name").len() + 1)
        .max()
        .unwrap_or(0);
    for f in list(node, "Fields") {
        let (old, new) = (cell(f, "Old"), cell(f, "New"));
        let value = match cell(f, "Type").as_str() {
            "Edited" => format!("{old:?} => {new:?}"),
            "Deleted" => format!("{old:?}"),
            _ => format!("{new:?}"),
        };
        let name = format!("{}:", cell(f, "Name"));
        lines.push((
            depth,
            marker(f),
            format!("{name:<width$} {value}{}", notes(f)),
        ));
    }
    for o in list(node, "Objects") {
        lines.push((depth, marker(o), format!("{} {{", cell(o, "Name"))));
        details(lines, depth + 1, o);
        lines.push((depth, "", "}".to_owned()));
    }
}

/// A diff's marker by its `Type` (`cli-job-writes/plan-new`, `plan-meta`;
/// `cli-job-plan/plan-meta-removed`).
fn marker(d: &Value) -> &'static str {
    match cell(d, "Type").as_str() {
        "Added" => "+",
        "Deleted" => "-",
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
