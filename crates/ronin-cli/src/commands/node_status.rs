//! `node status` without an ID (`docs/protocol/cli.md`, "Tables"); the
//! single node is C4.

use std::io::Write;

use serde_json::Value;

use super::{ERR_NOT_BUILT, Env, NodeStatusArgs, cell, connect, finish, formatted, get_list};
use crate::output::{NONE, columns, format_flags, short_id};
use crate::report;

/// The hint after the node list (`cli-lists/node-status`).
pub const HINT_NODES: &str = "View and manage Nomad clients in the Web UI";

/// Prefix of a failed node list request, followed by the error.
///
/// Provisional: unrecorded; it follows `Error querying jobs:`.
pub const ERR_QUERYING_NODES: &str = "Error querying nodes:";

/// `node status`: the node list; `-verbose` adds `Address` and `Version`
/// (`cli-lists/node-status-verbose`).
pub fn node_status(
    a: &NodeStatusArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    if !a.args.is_empty() {
        return report(err, ERR_NOT_BUILT);
    }
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let nodes = match get_list(&conn.0, &conn.1, "/v1/nodes", &[], ERR_QUERYING_NODES) {
        Ok((nodes, _)) => nodes,
        Err(e) => return report(err, &e),
    };
    // Checked after the request, like `eval list` (unrecorded here).
    let format = match format_flags(a.json == Some(true), a.template.clone()) {
        Ok(f) => f,
        Err(e) => return report(err, e),
    };
    if let Some(text) = formatted(&format, &Value::Array(nodes.clone()), "NodeListStub") {
        return match text {
            Ok(text) => finish(&text, None, &conn, env, out, err),
            Err(e) => report(err, &e),
        };
    }
    let verbose = a.verbose == Some(true);
    let mut header = vec!["ID", "Node Pool", "DC", "Name", "Class"];
    if verbose {
        header.extend(["Address", "Version"]);
    }
    header.extend(["Drain", "Eligibility", "Status"]);
    // shortcut: an empty list prints the header alone, unrecorded; fix once a recording has no node.
    let mut rows = vec![header.into_iter().map(str::to_owned).collect()];
    rows.extend(nodes.iter().map(|n| {
        let class = cell(n, "NodeClass");
        let mut row = vec![
            short_id(&cell(n, "ID"), verbose).to_owned(),
            cell(n, "NodePool"),
            cell(n, "Datacenter"),
            cell(n, "Name"),
            if class.is_empty() {
                NONE.to_owned()
            } else {
                class
            },
        ];
        if verbose {
            row.extend([cell(n, "Address"), cell(n, "Version")]);
        }
        row.extend([
            cell(n, "Drain"),
            cell(n, "SchedulingEligibility"),
            cell(n, "Status"),
        ]);
        row
    }));
    finish(
        &columns(&rows),
        Some((HINT_NODES, "clients")),
        &conn,
        env,
        out,
        err,
    )
}
