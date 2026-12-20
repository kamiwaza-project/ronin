//! `eval list` (`docs/protocol/cli.md`, "Tables", "Pagination").

use std::fmt::Write as _;
use std::io::Write;

use serde_json::Value;

use super::{Env, EvalListArgs, cell, connect, finish, formatted, get_list};
use crate::output::{NONE, columns, format_flags, short_id};
use crate::report;

/// What `eval list` prints for no evaluations (`cli-lists/empty-eval-list`).
pub const NO_EVALS: &str = "No evals found";

/// The hint after the evaluation list (`cli-lists/eval-list`).
pub const HINT_EVALS: &str = "View evaluations in the Web UI";

/// The line before the next page's command (`cli-lists/eval-list-per-page`).
pub const PAGINATED: &str = "Results have been paginated. To get the next page run:";

/// Prefix of a failed evaluation list request, followed by the error.
///
/// Provisional: unrecorded; it follows `Error querying jobs:`.
pub const ERR_QUERYING_EVALS: &str = "Error querying evaluations:";

/// `eval list`. The flags become the query parameters of the public API
/// docs (`job`, `status`, `per_page` recorded; `filter`, `next_token`
/// not).
pub fn eval_list(a: &EvalListArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let query: Vec<(&str, String)> = [
        ("filter", &a.filter),
        ("job", &a.job),
        ("next_token", &a.page_token),
        ("status", &a.status),
    ]
    .into_iter()
    .filter_map(|(k, v)| Some((k, v.clone()?)))
    .chain(a.per_page.map(|n| ("per_page", n.to_string())))
    .collect();
    let (evals, next) = match get_list(
        &conn.0,
        &conn.1,
        "/v1/evaluations",
        &query,
        ERR_QUERYING_EVALS,
    ) {
        Ok(list) => list,
        Err(e) => return report(err, &e),
    };
    // Newest first by CreateIndex (CLI core plan Q14).
    let evals = crate::lookup::newest_first(&evals);
    // The reference sends the request before it checks the format flags
    // (cli-lists/eval-list-json-and-template).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    if let Some(text) = formatted(&format, &Value::Array(evals.clone()), "Evaluation") {
        return match text {
            Ok(text) => finish(&text, None, &conn, env, out, err),
            Err(e) => report(err, &e),
        };
    }
    if evals.is_empty() {
        return finish(&format!("{NO_EVALS}\n"), None, &conn, env, out, err);
    }
    let mut text = eval_table(&evals, a.verbose == Some(true));
    if let Some(token) = next.filter(|t| !t.is_empty()) {
        // shortcut: the command repeats -per-page only, as recorded; other flags are left out until a recording shows them.
        let per_page = a
            .per_page
            .map(|n| format!(" -per-page {n}"))
            .unwrap_or_default();
        let _ = write!(
            text,
            "\n{PAGINATED}\n\nnomad eval list{per_page} -page-token {token}\n"
        );
    }
    finish(
        &text,
        Some((HINT_EVALS, "evaluations")),
        &conn,
        env,
        out,
        err,
    )
}

/// The evaluation table, full IDs with `verbose` (`cli-lists/eval-list`,
/// `cli-alloc-eval/eval-status-ambiguous`).
pub(crate) fn eval_table(evals: &[Value], verbose: bool) -> String {
    let mut rows = vec![
        [
            "ID",
            "Priority",
            "Triggered By",
            "Job ID",
            "Namespace",
            "Node ID",
            "Status",
            "Placement Failures",
        ]
        .map(str::to_owned)
        .to_vec(),
    ];
    rows.extend(evals.iter().map(|e| {
        let node = cell(e, "NodeID");
        vec![
            short_id(&cell(e, "ID"), verbose).to_owned(),
            cell(e, "Priority"),
            cell(e, "TriggeredBy"),
            cell(e, "JobID"),
            cell(e, "Namespace"),
            if node.is_empty() {
                NONE
            } else {
                short_id(&node, verbose)
            }
            .to_owned(),
            cell(e, "Status"),
            placement_failures(e),
        ]
    }));
    columns(&rows)
}

/// The `Placement Failures` cell of an evaluation.
pub(super) fn placement_failures(e: &Value) -> String {
    // shortcut: true when FailedTGAllocs has entries, unrecorded; check once a recording has a failed placement.
    e.get("FailedTGAllocs")
        .and_then(|f| f.as_object())
        .is_some_and(|f| !f.is_empty())
        .to_string()
}
