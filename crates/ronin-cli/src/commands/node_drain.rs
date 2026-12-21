//! `node drain` (`docs/protocol/cli.md`, "`node eligibility`, `node
//! drain`"; its monitor is [`crate::drain`]).

use std::io::{BufRead, Write};

use serde_json::{Value, json};

use super::{Env, NodeDrainArgs, meta_map, node_arg, node_lookup, put};
use crate::drain::{drain_monitor, draining};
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

/// `-monitor` on a node without a drain; exit 0.
///
/// Provisional (CLI core plan Q24): the text of a probe (`docs/protocol/cli.md`,
/// "Open"), unrecorded; printed on stdout without a time.
pub const NO_DRAIN: &str = "No drain strategy set";

/// Prefix of a failed drain write, followed by the error.
///
/// Provisional (Q21): unrecorded.
pub const ERR_DRAINING: &str = "Error setting the node's drain strategy:";

/// `-deadline` when not given: one hour, in nanoseconds
/// (`cli-nodes/drain-detach`).
const DEFAULT_DEADLINE: i64 = 3_600_000_000_000;

/// `-force`'s deadline: minus one second, in nanoseconds
/// (`cli-phase1-flags/drain-force`).
const FORCE_DEADLINE: i64 = -1_000_000_000;

/// `node drain -enable|-disable <node>`: the lookup, the node, without
/// `-yes` the confirmation read from `input`, then `PUT
/// /v1/node/<id>/drain`; `-enable` follows the drain with
/// [`drain_monitor`] unless `-detach` (`cli-nodes/drain-detach`,
/// `drain-disable`, `drain-no-yes`, `drain-monitor-alloc`). No hint.
/// `-self` in place of the node reads the agent's node first
/// (`cli-phase1-flags/drain-self`); `-monitor` without `-enable` or
/// `-disable` follows the node's drain from its `ModifyIndex`, without
/// asking or writing (`cli-phase1-flags/drain-monitor`).
///
/// Provisional (Q21, Q24): the flags are checked before the argument
/// count, which reads `This command takes one argument: <node>`, also for
/// `-self` with a node; `-disable` without `-yes` asks the recorded
/// question with `disable`; `-deadline` is sent as given, zero and
/// negative values included; `-monitor` with `-enable` or `-disable` is a
/// plain drain.
pub fn node_drain(
    a: &NodeDrainArgs,
    env: Env<'_>,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let (enable, disable) = (a.enable == Some(true), a.disable == Some(true));
    let watch = a.monitor == Some(true) && !enable && !disable;
    if !watch && enable == disable {
        return report(err, &format!("{ERR_DRAIN_FLAGS}\n{HELP_HINT_DRAIN}"));
    }
    let prefix = match node_arg(&a.args, a.this, err) {
        Ok(p) => p,
        Err(code) => return code,
    };
    let (conn, id, node) = match node_lookup(&a.global, prefix, env) {
        Ok(found) => found,
        Err(e) => return e.print(out, err),
    };
    let (rt, client) = &conn;
    if watch {
        if !draining(&node) {
            return match writeln!(out, "{NO_DRAIN}") {
                Ok(()) => 0,
                Err(e) => report(err, &e.to_string()),
            };
        }
        let index = node.get("ModifyIndex").and_then(Value::as_u64).unwrap_or(0);
        let first = [format!(
            "Monitoring node \"{id}\": Ctrl-C to detach monitoring"
        )];
        return rt.block_on(drain_monitor(client, &id, index, &first, out, err, env));
    }
    if a.yes != Some(true) {
        let verb = if enable { "enable" } else { "disable" };
        let prompt =
            format!("Are you sure you want to {verb} drain mode for node \"{id}\"? [y/N] ");
        if let Err(code) = confirm(&prompt, input, out, err) {
            return code;
        }
    }
    let body = drain_body(a, &id);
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
    let first = [
        "Ctrl-C to stop monitoring: will not cancel the node drain".to_owned(),
        format!("Node \"{id}\" drain strategy set"),
    ];
    rt.block_on(drain_monitor(client, &id, index, &first, out, err, env))
}

/// The body of `PUT /v1/node/<id>/drain`: `-force`, `-no-deadline`,
/// `-ignore-system`, `-keep-ineligible` and `-m` as recorded
/// (`cli-phase1-flags/drain-force`, …, `drain-message`).
///
/// Provisional (Q24): `-force` wins over `-no-deadline`, which wins over
/// `-deadline`; `-meta` pairs join `Meta`, where `-m` wins its `message`.
fn drain_body(a: &NodeDrainArgs, id: &str) -> Value {
    let deadline = if a.force == Some(true) {
        FORCE_DEADLINE
    } else if a.no_deadline == Some(true) {
        0
    } else {
        a.deadline.unwrap_or(DEFAULT_DEADLINE)
    };
    let spec = (a.enable == Some(true))
        .then(|| json!({"Deadline": deadline, "IgnoreSystemJobs": a.ignore_system == Some(true)}));
    let mut meta = meta_map(&a.meta);
    if let Some(m) = &a.message {
        meta.insert("message".to_owned(), m.as_str().into());
    }
    json!({"NodeID": id, "DrainSpec": spec, "MarkEligible": a.keep_ineligible != Some(true), "Meta": meta})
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
    use crate::commands::{ERR_ONE_ARG, NodeDrainArgs, NodeEligibilityArgs};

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

    // req: CLI-002 (the drain flags shape the request body as recorded:
    // cli-phase1-flags/drain-force, drain-no-deadline, drain-ignore-system,
    // drain-keep-ineligible, drain-message; their combinations and -meta
    // are provisional, Q24)
    #[test]
    fn drain_body_follows_the_flags() {
        const HOUR: i64 = 3_600_000_000_000;
        let body = |f: &dyn Fn(&mut NodeDrainArgs)| {
            let mut a = NodeDrainArgs {
                enable: Some(true),
                ..NodeDrainArgs::default()
            };
            f(&mut a);
            drain_body(&a, "n1")
        };
        let spec = |deadline: i64, ignore: bool, eligible: bool, meta: Value| {
            json!({"NodeID": "n1", "DrainSpec": {"Deadline": deadline, "IgnoreSystemJobs": ignore},
                   "MarkEligible": eligible, "Meta": meta})
        };
        assert_eq!(body(&|_| {}), spec(HOUR, false, true, json!({})));
        assert_eq!(
            body(&|a| a.deadline = Some(5)),
            spec(5, false, true, json!({}))
        );
        let force = |a: &mut NodeDrainArgs| {
            a.force = Some(true);
            a.no_deadline = Some(true);
            a.deadline = Some(5);
        };
        assert_eq!(body(&force), spec(-1_000_000_000, false, true, json!({})));
        let forever = |a: &mut NodeDrainArgs| {
            a.no_deadline = Some(true);
            a.deadline = Some(5);
        };
        assert_eq!(body(&forever), spec(0, false, true, json!({})));
        assert_eq!(
            body(&|a| a.ignore_system = Some(true)),
            spec(HOUR, true, true, json!({}))
        );
        assert_eq!(
            body(&|a| a.keep_ineligible = Some(true)),
            spec(HOUR, false, false, json!({}))
        );
        let meta = |a: &mut NodeDrainArgs| {
            a.message = Some("maint".into());
            a.meta = vec!["k=v=w".into(), "message=x".into(), "bare".into()];
        };
        assert_eq!(
            body(&meta),
            spec(
                HOUR,
                false,
                true,
                json!({"k": "v=w", "message": "maint", "bare": ""})
            )
        );
        let off = drain_body(
            &NodeDrainArgs {
                disable: Some(true),
                keep_ineligible: Some(true),
                ..NodeDrainArgs::default()
            },
            "n1",
        );
        assert_eq!(
            off,
            json!({"NodeID": "n1", "DrainSpec": null, "MarkEligible": false, "Meta": {}})
        );
    }

    const AGENT: &str = r#"{"stats":{"client":{"node_id":"n1"}}}"#;

    /// `node drain` with `a` against `bodies`, in UTC: exit code, stdout,
    /// stderr.
    fn run(a: &NodeDrainArgs, bodies: Vec<&'static str>) -> (u8, String, String) {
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
    }

    // req: CLI-001 (node drain -self and node eligibility -self change the
    // agent's own node, cli-phase1-flags/drain-self, eligibility-self,
    // eligibility-self-neither; -self with a node or without a client,
    // Q24)
    #[test]
    fn node_writes_on_self() {
        let a = NodeDrainArgs {
            enable: Some(true),
            yes: Some(true),
            detach: Some(true),
            this: Some(true),
            ..NodeDrainArgs::default()
        };
        assert_eq!(
            run(&a, vec![AGENT, NODE, "{}", r#"{"Index": 5}"#]),
            (
                0,
                "Node \"n1\" drain strategy set\n".to_owned(),
                String::new()
            )
        );
        let (code, _, err) = run(&a, vec![r#"{"stats":{}}"#]);
        assert_eq!(
            (code, err),
            (1, format!("{}\n", crate::commands::ERR_NO_CLIENT))
        );
        let both = NodeDrainArgs {
            args: vec!["n1".into()],
            ..a
        };
        assert_eq!(
            run(&both, vec![]),
            (1, String::new(), format!("{ERR_ONE_ARG} <node>\n"))
        );

        let eligibility = |a: &NodeEligibilityArgs, bodies| {
            let addr = serve(bodies);
            let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
            let (mut out, mut err) = (Vec::new(), Vec::new());
            let code = node_eligibility(a, &env, &mut out, &mut err);
            (
                code,
                String::from_utf8(out).unwrap(),
                String::from_utf8(err).unwrap(),
            )
        };
        let a = NodeEligibilityArgs {
            disable: Some(true),
            this: Some(true),
            ..NodeEligibilityArgs::default()
        };
        let set = "Node \"n1\" scheduling eligibility set: ineligible for scheduling\n";
        assert_eq!(
            eligibility(&a, vec![AGENT, NODE, "{}", "{}"]),
            (0, set.to_owned(), String::new())
        );
        let both = NodeEligibilityArgs {
            args: vec!["n1".into()],
            ..a.clone()
        };
        assert_eq!(
            eligibility(&both, vec![]),
            (1, String::new(), format!("{ERR_ONE_ARG} <node>\n"))
        );
        let neither = NodeEligibilityArgs { disable: None, ..a };
        let flags = format!(
            "{}\n{}\n",
            crate::commands::ERR_ELIGIBILITY_FLAGS,
            crate::commands::HELP_HINT_ELIGIBILITY
        );
        assert_eq!(eligibility(&neither, vec![]), (1, String::new(), flags));
    }

    // req: CLI-004 (node drain -monitor follows a drain already set,
    // without asking or writing, from the node's ModifyIndex;
    // cli-phase1-flags/drain-monitor; a node without a drain, probe in
    // docs/protocol/cli.md, Q24)
    #[test]
    fn drain_monitor_only() {
        let a = NodeDrainArgs {
            monitor: Some(true),
            args: vec!["n1".into()],
            ..NodeDrainArgs::default()
        };
        let draining = r#"{"ID": "n1", "ModifyIndex": 7, "DrainStrategy": {"Deadline": 0}}"#;
        let (code, out, err) = run(&a, vec![NODE, draining, "[]", r#"{"DrainStrategy": null}"#]);
        assert_eq!((code, err.as_str()), (0, ""));
        let lines: Vec<&str> = out.lines().map(|l| l.split_once(": ").unwrap().1).collect();
        assert_eq!(
            lines,
            [
                "Monitoring node \"n1\": Ctrl-C to detach monitoring",
                "All allocations on node \"n1\" have stopped",
                "Drain complete for node n1"
            ]
        );
        assert_eq!(
            run(&a, vec![NODE, r#"{"ID": "n1"}"#]),
            (0, format!("{NO_DRAIN}\n"), String::new())
        );
        let addr = serve(vec![NODE, r#"{"ID": "n1"}"#]);
        let env = |k: &str| (k == "NOMAD_ADDR").then(|| addr.clone());
        let mut err = Vec::new();
        let code = node_drain(&a, &env, &mut "".as_bytes(), &mut Broken, &mut err);
        assert_eq!((code, err.as_slice()), (1, &b"closed\n"[..]));
        // With -enable or -disable, -monitor drains as without it.
        for (enable, set) in [(true, "set"), (false, "unset")] {
            let write = NodeDrainArgs {
                enable: Some(enable),
                disable: Some(!enable),
                yes: Some(true),
                detach: Some(true),
                ..a.clone()
            };
            assert_eq!(
                run(&write, vec![NODE, "{}", "{}"]),
                (
                    0,
                    format!("Node \"n1\" drain strategy {set}\n"),
                    String::new()
                )
            );
        }
        let unset = NodeDrainArgs {
            monitor: Some(false),
            ..a
        };
        let (code, _, err) = run(&unset, vec![]);
        assert_eq!(
            (code, err),
            (1, format!("{ERR_DRAIN_FLAGS}\n{HELP_HINT_DRAIN}\n"))
        );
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
