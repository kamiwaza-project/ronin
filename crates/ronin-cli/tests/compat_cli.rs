//! `compat-cli`: the recorded reference CLI runs replayed against
//! `ronin_cli::run` (spec 08, `compat-cli`; `docs/protocol/cli.md`).
//!
//! For each step of `fixtures/cli/recorded/*.json` a fake agent serves the
//! step's exchanges, with concrete values in place of the recording's masks,
//! and `ronin_cli::run` runs the step's arguments with `NOMAD_ADDR` pointing
//! at it (unless the scenario's step brings its own address). ronin's
//! stdout (unless the step is `usage`), stderr and exit code are normalised
//! as the recorder does and compared with the recording, and so are the
//! requests it sent (method, path and query, in order).
//!
//! Steps listed in `fixtures/cli/pending.toml` wait for the milestone named
//! there. They still run, and the replay fails when one passes, so that the
//! list only shrinks.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod support;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde_json::Value;
use support::fake_server::{Exchange, FakeServer, Seen};
use support::normalize::{CLI_ADDR, IdMap, normalize_cli, restore, uuid_count};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/cli")
}

/// Pending steps: scenario → step → the milestone that builds them.
type Pending = BTreeMap<String, BTreeMap<String, String>>;

fn pending() -> Pending {
    let text = std::fs::read_to_string(fixtures().join("pending.toml")).unwrap();
    toml::from_str(&text).unwrap()
}

/// The steps of a scenario that bring their own address.
fn address_overrides(scenario: &str) -> Vec<String> {
    let path = fixtures().join(format!("scenarios/{scenario}.toml"));
    let toml: toml::Value = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    toml.get("step")
        .and_then(toml::Value::as_array)
        .into_iter()
        .flatten()
        .filter(|s| {
            s.get("address_override")
                .and_then(toml::Value::as_bool)
                .unwrap_or(false)
        })
        .filter_map(|s| s.get("name")?.as_str().map(str::to_owned))
        .collect()
}

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn exchange(e: &Value) -> Exchange {
    Exchange {
        method: text(e, "method").to_owned(),
        path: restore(text(e, "path")),
        query: restore(text(e, "query")),
        status: u16::try_from(e["status"].as_u64().unwrap()).unwrap(),
        headers: e["headers"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), restore(v.as_str().unwrap())))
            .collect(),
        body: restore(text(e, "body")),
    }
}

/// Replays one step; returns what differs, empty when it matches.
fn replay(step: &Value, own_address: bool, uuids: usize) -> Vec<String> {
    let server = FakeServer::start(
        step["exchanges"]
            .as_array()
            .unwrap()
            .iter()
            .map(exchange)
            .collect(),
    );
    let mut env: HashMap<String, String> = step["env"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
        .collect();
    // The recordings ran in UTC; an empty TZ is UTC, so the host's zone
    // cannot leak in (a step's own TZ still wins).
    env.entry("TZ".into()).or_default();
    if !own_address {
        env.insert("NOMAD_ADDR".into(), server.url());
    }
    let args = std::iter::once("ronin".to_owned()).chain(
        step["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a.as_str().unwrap().to_owned()),
    );
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let outcome = ronin_cli::run(args, &|k| env.get(k).cloned(), &mut out, &mut err);

    let mut map = IdMap::seeded(uuids);
    let mut norm = |bytes: Vec<u8>| {
        let text = String::from_utf8(bytes).unwrap();
        let text = if own_address {
            text
        } else {
            text.replace(&server.url(), CLI_ADDR)
        };
        normalize_cli(&text, &mut map)
    };
    let (stdout, stderr) = (norm(out), norm(err));
    let mut diffs = Vec::new();
    let exit = step["exit"].as_i64().unwrap();
    if outcome != ronin_cli::Outcome::Exit(u8::try_from(exit).unwrap()) {
        diffs.push(format!("exit: recorded {exit}, ronin {outcome:?}"));
    }
    if stderr != text(step, "stderr") {
        diffs.push(format!(
            "stderr:\n  recorded {:?}\n  ronin    {stderr:?}",
            text(step, "stderr")
        ));
    }
    if !step["usage"].as_bool().unwrap() && stdout != text(step, "stdout") {
        diffs.push(format!(
            "stdout:\n  recorded {:?}\n  ronin    {stdout:?}",
            text(step, "stdout")
        ));
    }
    let recorded: Vec<Seen> = step["exchanges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| Seen {
            method: text(e, "method").to_owned(),
            path: text(e, "path").to_owned(),
            query: text(e, "query").to_owned(),
        })
        .collect();
    let sent: Vec<Seen> = server
        .seen()
        .into_iter()
        .map(|s| Seen {
            method: s.method,
            path: normalize_cli(&s.path, &mut map),
            query: normalize_cli(&s.query, &mut map),
        })
        .collect();
    if sent != recorded {
        diffs.push(format!(
            "requests:\n  recorded {recorded:?}\n  ronin    {sent:?}"
        ));
    }
    diffs
}

// req: CLI-001 (global options and env), CLI-002 (exit codes and error
// texts), CLI-003 (output), CLI-005 (Go flag parsing): the recorded steps
// replay clean
#[test]
fn recordings_replay_against_ronin() {
    let mut pending = pending();
    let mut report = String::new();
    let mut files: Vec<PathBuf> = std::fs::read_dir(fixtures().join("recorded"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no CLI recordings");
    let (mut passed, mut waiting) = (0, 0);
    for file in files {
        let recording: Value =
            serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        let scenario = text(&recording, "name").to_owned();
        let overrides = address_overrides(&scenario);
        let uuids = uuid_count(&recording.to_string());
        let mut waits = pending.remove(&scenario).unwrap_or_default();
        for step in recording["steps"].as_array().unwrap() {
            let name = text(step, "name");
            let diffs = replay(step, overrides.iter().any(|o| o == name), uuids);
            match (waits.remove(name), diffs.is_empty()) {
                (None, true) => passed += 1,
                (Some(_), false) => waiting += 1,
                (None, false) => {
                    let _ = writeln!(report, "{scenario}/{name}:\n{}", diffs.join("\n"));
                }
                (Some(until), true) => {
                    let _ = writeln!(
                        report,
                        "{scenario}/{name} passes; remove it from pending.toml ({until})"
                    );
                }
            }
        }
        for (name, until) in waits {
            let _ = writeln!(
                report,
                "pending.toml: {scenario}/{name} ({until}) is no recorded step"
            );
        }
    }
    for scenario in pending.keys() {
        let _ = writeln!(report, "pending.toml: no recording {scenario}");
    }
    eprintln!("compat-cli: {passed} steps replay clean, {waiting} pending");
    assert!(report.is_empty(), "{report}");
}
