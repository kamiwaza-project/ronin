//! `node eligibility` (`docs/protocol/cli.md`, "`node eligibility`, `node
//! drain`").

use std::io::Write;

use serde_json::json;

use super::{ERR_ONE_ARG, Env, NodeEligibilityArgs, node_lookup, put};
use crate::report;

/// Neither or both of `-enable` and `-disable`, before
/// [`HELP_HINT_ELIGIBILITY`] (`cli-nodes/eligibility-both`,
/// `eligibility-neither`).
pub const ERR_ELIGIBILITY_FLAGS: &str = "Either the '-enable' or '-disable' flag must be set";

/// The second line after a `node eligibility` usage error
/// (`cli-nodes/eligibility-both`).
pub const HELP_HINT_ELIGIBILITY: &str = "For additional help try 'nomad node eligibility -help'";

/// Prefix of a failed eligibility write, followed by the error.
///
/// Provisional (CLI core plan Q21): unrecorded.
pub const ERR_ELIGIBILITY: &str = "Error setting the node's eligibility:";

/// `node eligibility -enable|-disable <node>`: the lookup, the node, then
/// `PUT /v1/node/<id>/eligibility` (`cli-nodes/eligibility-enable`,
/// `eligibility-disable`). No hint.
///
/// Provisional (Q21): the flags are checked before the argument count,
/// which reads `This command takes one argument: <node>`.
pub fn node_eligibility(
    a: &NodeEligibilityArgs,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let enable = a.enable == Some(true);
    if enable == (a.disable == Some(true)) {
        return report(
            err,
            &format!("{ERR_ELIGIBILITY_FLAGS}\n{HELP_HINT_ELIGIBILITY}"),
        );
    }
    let [prefix] = a.args.as_slice() else {
        return report(err, &format!("{ERR_ONE_ARG} <node>"));
    };
    let (conn, id) = match node_lookup(&a.global, prefix, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let state = if enable { "eligible" } else { "ineligible" };
    let body = json!({"NodeID": id, "Eligibility": state});
    let path = format!("/v1/node/{id}/eligibility");
    if let Err(e) = put(&conn, &path, "", Some(&body), ERR_ELIGIBILITY) {
        return report(err, &e);
    }
    match writeln!(
        out,
        "Node \"{id}\" scheduling eligibility set: {state} for scheduling"
    ) {
        Ok(()) => 0,
        Err(e) => report(err, &e.to_string()),
    }
}
