//! `node drain` (`docs/protocol/cli.md`, "`node eligibility`, `node
//! drain`"; its monitor is [`crate::drain`]).

use std::io::{BufRead, Write};

use serde_json::{Value, json};

use super::{ERR_ONE_ARG, Env, NodeDrainArgs, node_lookup, put};
use crate::drain::drain_monitor;
use crate::report;

/// Neither or both of `-enable` and `-disable`, before [`HELP_HINT_DRAIN`]
/// (`cli-nodes/drain-both`, `drain-neither`).
pub const ERR_DRAIN_FLAGS: &str =
    "Either the '-enable' or '-disable' flag must be set, unless using '-monitor'";

/// The second line after a `node drain` usage error (`cli-nodes/drain-both`).
pub const HELP_HINT_DRAIN: &str = "For additional help try 'nomad node drain -help'";

/// The confirmation's answer could not be read, followed by the error:
/// `EOF` at the end of the input (`cli-nodes/drain-no-yes`).
pub const ERR_PARSE_ANSWER: &str = "Failed to parse answer:";

/// The confirmation was answered with anything but `y` or `yes`; exit 1.
///
/// Provisional (CLI core plan Q21): only a closed input is recorded.
pub const DRAIN_NOT_CONFIRMED: &str = "Drain not confirmed; the node is unchanged";

/// Prefix of a failed drain write, followed by the error.
///
/// Provisional (Q21): unrecorded.
pub const ERR_DRAINING: &str = "Error setting the node's drain strategy:";

/// `-deadline` when not given: one hour, in nanoseconds
/// (`cli-nodes/drain-detach`).
const DEFAULT_DEADLINE: i64 = 3_600_000_000_000;

/// `node drain -enable|-disable <node>`: the lookup, the node, without
/// `-yes` the confirmation read from `input`, then `PUT
/// /v1/node/<id>/drain`; `-enable` follows the drain with
/// [`drain_monitor`] unless `-detach` (`cli-nodes/drain-detach`,
/// `drain-disable`, `drain-no-yes`, `drain-monitor-alloc`). No hint.
///
/// Provisional (Q21): the flags are checked before the argument count,
/// which reads `This command takes one argument: <node>`; `-disable`
/// without `-yes` asks the recorded question with `disable`; `-deadline`
/// is sent as given, zero and negative values included.
pub fn node_drain(
    a: &NodeDrainArgs,
    env: Env<'_>,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let enable = a.enable == Some(true);
    if enable == (a.disable == Some(true)) {
        return report(err, &format!("{ERR_DRAIN_FLAGS}\n{HELP_HINT_DRAIN}"));
    }
    let [prefix] = a.args.as_slice() else {
        return report(err, &format!("{ERR_ONE_ARG} <node>"));
    };
    let (conn, id) = match node_lookup(&a.global, prefix, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    if a.yes != Some(true) {
        let verb = if enable { "enable" } else { "disable" };
        let prompt =
            format!("Are you sure you want to {verb} drain mode for node \"{id}\"? [y/N] ");
        if let Err(code) = confirm(&prompt, input, out, err) {
            return code;
        }
    }
    let spec = enable.then(
        || json!({"Deadline": a.deadline.unwrap_or(DEFAULT_DEADLINE), "IgnoreSystemJobs": false}),
    );
    let body = json!({"NodeID": id, "DrainSpec": spec, "MarkEligible": true, "Meta": {}});
    let path = format!("/v1/node/{id}/drain");
    let drained = match put(&conn, &path, "", Some(&body), ERR_DRAINING) {
        Ok(answer) => answer,
        Err(e) => return report(err, &e),
    };
    if !enable || a.detach == Some(true) {
        let set = if enable { "set" } else { "unset" };
        return match writeln!(out, "Node \"{id}\" drain strategy {set}") {
            Ok(()) => 0,
            Err(e) => report(err, &e.to_string()),
        };
    }
    let index = drained.get("Index").and_then(Value::as_u64).unwrap_or(0);
    let (rt, client) = &conn;
    rt.block_on(drain_monitor(client, &id, index, out, err, env))
}

/// Prints `prompt` and reads one line of `input`: `y` or `yes` (any case)
/// goes on; the end of the input or a read error prints
/// [`ERR_PARSE_ANSWER`] and the error, any other answer
/// [`DRAIN_NOT_CONFIRMED`]; both are exit code 1.
fn confirm(
    prompt: &str,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), u8> {
    write!(out, "{prompt}")
        .and_then(|()| out.flush())
        .map_err(|e| report(err, &e.to_string()))?;
    let mut answer = String::new();
    match input.read_line(&mut answer) {
        Ok(0) => Err(report(err, &format!("{ERR_PARSE_ANSWER} EOF"))),
        Err(e) => Err(report(err, &format!("{ERR_PARSE_ANSWER} {e}"))),
        Ok(_) if matches!(answer.trim().to_lowercase().as_str(), "y" | "yes") => Ok(()),
        Ok(_) => Err(report(err, DRAIN_NOT_CONFIRMED)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::node_eligibility::node_eligibility;
    use crate::commands::tests::{Broken, serve};
    use crate::commands::{NodeDrainArgs, NodeEligibilityArgs};

    const NODE: &str = r#"[{"ID": "n1"}]"#;

    /// `node drain -enable -detach n1` against `bodies`, answering `input`:
    /// exit code, stdout, stderr.
    fn drain(bodies: Vec<&'static str>, input: &str) -> (u8, String, String) {
        let addr = serve(bodies);
        let a = NodeDrainArgs {
            enable: Some(true),
            detach: Some(true),
            args: vec!["n1".into()],
            ..NodeDrainArgs::default()
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let code = node_drain(&a, &env, &mut input.as_bytes(), &mut out, &mut err);
        let text = |b: Vec<u8>| String::from_utf8(b).unwrap();
        (code, text(out), text(err))
    }

    const PROMPT: &str = "Are you sure you want to enable drain mode for node \"n1\"? [y/N] ";

    // req: CLI-002 (the drain confirmation: `y` or `yes` drains, any other
    // answer changes nothing, a closed input reads as recorded;
    // cli-nodes/drain-no-yes, Q21)
    #[test]
    fn drain_asks_first() {
        for yes in ["y\n", "YES\n", "yes"] {
            assert_eq!(
                drain(vec![NODE, "{}", r#"{"Index": 5}"#], yes),
                (
                    0,
                    format!("{PROMPT}Node \"n1\" drain strategy set\n"),
                    String::new()
                ),
                "{yes:?}"
            );
        }
        for no in ["\n", "n\n", "yess\n"] {
            assert_eq!(
                drain(vec![NODE, "{}"], no),
                (1, PROMPT.to_owned(), format!("{DRAIN_NOT_CONFIRMED}\n")),
                "{no:?}"
            );
        }
        assert_eq!(
            drain(vec![NODE, "{}"], ""),
            (1, PROMPT.to_owned(), format!("{ERR_PARSE_ANSWER} EOF\n"))
        );
        let addr = serve(vec![NODE, "{}"]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let a = NodeDrainArgs {
            disable: Some(true),
            args: vec!["n1".into()],
            ..NodeDrainArgs::default()
        };
        let mut err = Vec::new();
        let mut bad: &[u8] = b"\xff\n";
        assert_eq!(node_drain(&a, &env, &mut bad, &mut Vec::new(), &mut err), 1);
        assert!(String::from_utf8(err).unwrap().starts_with(&format!(
            "{ERR_PARSE_ANSWER} stream did not contain valid UTF-8"
        )),);
    }

    // req: CLI-002 (failed node writes print their provisional prefix and
    // the error, exit 1; Q21)
    #[test]
    fn failed_node_writes() {
        let (code, _, err) = drain(vec![NODE, "{}", "HTTP/1.1 500 x\r\nno"], "y\n");
        assert_eq!(code, 1);
        assert_eq!(
            err,
            format!("{ERR_DRAINING} Unexpected response code: 500 (no)\n")
        );

        let addr = serve(vec![NODE, "{}", "HTTP/1.1 500 x\r\nno"]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let a = NodeEligibilityArgs {
            disable: Some(true),
            args: vec!["n1".into()],
            ..NodeEligibilityArgs::default()
        };
        let mut err = Vec::new();
        assert_eq!(node_eligibility(&a, &env, &mut Vec::new(), &mut err), 1);
        assert_eq!(
            String::from_utf8(err).unwrap(),
            format!(
                "{} Unexpected response code: 500 (no)\n",
                crate::commands::ERR_ELIGIBILITY
            )
        );
    }

    // req: CLI-002 (no node matches: the recorded lookup error, nothing
    // written; cli-nodes/node-status-no-match)
    #[test]
    fn node_writes_look_the_node_up() {
        let (code, out, err) = drain(vec!["[]"], "y\n");
        assert_eq!((code, out.as_str()), (1, ""));
        assert_eq!(err, "No node(s) with prefix \"n1\" found\n");

        let addr = serve(vec!["[]"]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let a = NodeEligibilityArgs {
            enable: Some(true),
            args: vec!["n1".into()],
            ..NodeEligibilityArgs::default()
        };
        let mut err = Vec::new();
        assert_eq!(node_eligibility(&a, &env, &mut Vec::new(), &mut err), 1);
        assert_eq!(err, b"No node(s) with prefix \"n1\" found\n");
    }

    // req: CLI-002 (a stdout that fails ends the node writes with exit 1)
    #[test]
    fn node_writes_report_a_failing_stdout() {
        let run = |bodies: Vec<&'static str>, yes: bool| {
            let addr = serve(bodies);
            let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
            let a = NodeDrainArgs {
                enable: Some(true),
                yes: Some(yes),
                detach: Some(true),
                args: vec!["n1".into()],
                ..NodeDrainArgs::default()
            };
            let mut err = Vec::new();
            let code = node_drain(&a, &env, &mut "y\n".as_bytes(), &mut Broken, &mut err);
            (code, String::from_utf8(err).unwrap())
        };
        // The prompt, then the line after a detached drain.
        assert_eq!(run(vec![NODE, "{}"], false), (1, "closed\n".to_owned()));
        assert_eq!(
            run(vec![NODE, "{}", r#"{"Index": 5}"#], true),
            (1, "closed\n".to_owned())
        );

        let addr = serve(vec![NODE, "{}", "{}"]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let a = NodeEligibilityArgs {
            enable: Some(true),
            args: vec!["n1".into()],
            ..NodeEligibilityArgs::default()
        };
        let mut err = Vec::new();
        assert_eq!(node_eligibility(&a, &env, &mut Broken, &mut err), 1);
        assert_eq!(err, b"closed\n");
    }

    // req: CLI-002 (node drain and node eligibility from their flags to
    // their output: the recorded flag errors, one node, -disable, the
    // monitor; cli-nodes/drain-both, drain-disable, drain-monitor-empty,
    // eligibility-both, eligibility-enable)
    #[test]
    fn node_write_paths() {
        let run = |a: &NodeDrainArgs, bodies: Vec<&'static str>| {
            let addr = serve(bodies);
            let env = |k: &str| match k {
                "NOMAD_ADDR" => Some(addr.clone()),
                "TZ" => Some(String::new()),
                _ => None,
            };
            let (mut out, mut err) = (Vec::new(), Vec::new());
            let code = node_drain(a, &env, &mut "".as_bytes(), &mut out, &mut err);
            let text = |b: Vec<u8>| String::from_utf8(b).unwrap();
            (code, text(out), text(err))
        };
        let node = |enable: bool, disable: bool, args: &[&str]| NodeDrainArgs {
            enable: Some(enable),
            disable: Some(disable),
            yes: Some(true),
            args: args.iter().map(|&a| a.to_owned()).collect(),
            ..NodeDrainArgs::default()
        };
        let flags = format!("{ERR_DRAIN_FLAGS}\n{HELP_HINT_DRAIN}\n");
        assert_eq!(
            run(&node(false, false, &["n1"]), vec![]),
            (1, String::new(), flags)
        );
        let one = format!("{ERR_ONE_ARG} <node>\n");
        assert_eq!(
            run(&node(true, false, &[]), vec![]),
            (1, String::new(), one)
        );
        assert_eq!(
            run(&node(false, true, &["n1"]), vec![NODE, "{}", "{}"]),
            (
                0,
                "Node \"n1\" drain strategy unset\n".to_owned(),
                String::new()
            )
        );
        let bodies = vec![
            NODE,
            "{}",
            r#"{"Index": 5}"#,
            "[]",
            r#"{"DrainStrategy": null}"#,
        ];
        let (code, out, err) = run(&node(true, false, &["n1"]), bodies);
        assert_eq!((code, err.as_str(), out.lines().count()), (0, "", 4));
        assert!(out.ends_with(": Drain complete for node n1\n"), "{out}");

        let eligibility = |enable: bool, disable: bool, args: &[&str], bodies| {
            let addr = serve(bodies);
            let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
            let a = NodeEligibilityArgs {
                enable: Some(enable),
                disable: Some(disable),
                args: args.iter().map(|&a| a.to_owned()).collect(),
                ..NodeEligibilityArgs::default()
            };
            let (mut out, mut err) = (Vec::new(), Vec::new());
            let code = node_eligibility(&a, &env, &mut out, &mut err);
            (
                code,
                String::from_utf8(out).unwrap(),
                String::from_utf8(err).unwrap(),
            )
        };
        let flags = format!(
            "{}\n{}\n",
            crate::commands::ERR_ELIGIBILITY_FLAGS,
            crate::commands::HELP_HINT_ELIGIBILITY
        );
        assert_eq!(
            eligibility(true, true, &["n1"], vec![]),
            (1, String::new(), flags)
        );
        let one = format!("{ERR_ONE_ARG} <node>\n");
        assert_eq!(
            eligibility(true, false, &[], vec![]),
            (1, String::new(), one)
        );
        let set = "Node \"n1\" scheduling eligibility set: eligible for scheduling\n";
        assert_eq!(
            eligibility(true, false, &["n1"], vec![NODE, "{}", "{}"]),
            (0, set.to_owned(), String::new())
        );
    }
}
