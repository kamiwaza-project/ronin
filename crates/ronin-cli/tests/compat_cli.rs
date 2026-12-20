//! `compat-cli`: the recorded reference CLI runs replayed against
//! `ronin_cli::run` (spec 08, `compat-cli`; `docs/protocol/cli.md`).
//!
//! For each step of `fixtures/cli/recorded/*.json` a fake agent serves the
//! step's exchanges, with concrete values in place of the recording's masks,
//! and `ronin_cli::run` runs the step's arguments with `NOMAD_ADDR` pointing
//! at it (unless the scenario's step brings its own address). ronin's
//! stdout (unless the step is `usage`), stderr and exit code are normalised
//! as the recorder does and compared with the recording, and so are the
//! requests it sent (method, path and query, in order, and each body as
//! JSON, normalised like the recorded one).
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

fn scenario_toml(scenario: &str) -> toml::Value {
    let path = fixtures().join(format!("scenarios/{scenario}.toml"));
    toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The steps of a scenario that bring their own address.
fn address_overrides(scenario: &str) -> Vec<String> {
    scenario_toml(scenario)
        .get("step")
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

/// The scenario's `[normalize] volatile_keys`.
fn volatile_keys(scenario: &str) -> Vec<String> {
    scenario_toml(scenario)
        .get("normalize")
        .and_then(|n| n.get("volatile_keys"))
        .and_then(toml::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|k| k.as_str().map(str::to_owned))
        .collect()
}

/// A request body for comparison: its JSON, so key order and layout do
/// not count; a body that is no JSON (or none) as a string.
fn body(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

/// The body ronin sent, normalised as the recorder normalises request
/// bodies: values under `volatile` keys masked, then the text rules.
// shortcut: a scenario's `time_keys` are not masked here, as no CLI scenario sets them;
// mask them like `volatile` once one does and ronin sends a time under such a key.
fn sent_body(text: &str, volatile: &[String], map: &mut IdMap) -> Value {
    fn mask(v: &mut Value, keys: &[String]) {
        match v {
            Value::Object(m) => {
                for (k, x) in m.iter_mut() {
                    if keys.contains(k) {
                        *x = "<volatile>".into();
                    } else {
                        mask(x, keys);
                    }
                }
            }
            Value::Array(a) => a.iter_mut().for_each(|x| mask(x, keys)),
            _ => {}
        }
    }
    let text = match serde_json::from_str::<Value>(text) {
        Ok(mut v) => {
            mask(&mut v, volatile);
            v.to_string()
        }
        Err(_) => text.to_owned(),
    };
    body(&normalize_cli(&text, map))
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
fn replay(step: &Value, own_address: bool, uuids: usize, volatile: &[String]) -> Vec<String> {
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
            .map(|a| restore(a.as_str().unwrap())),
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
            body: text(e, "request_body").to_owned(),
        })
        .collect();
    let sent: Vec<Seen> = server
        .seen()
        .into_iter()
        .map(|s| Seen {
            method: s.method,
            path: normalize_cli(&s.path, &mut map),
            query: normalize_cli(&s.query, &mut map),
            body: s.body,
        })
        .collect();
    let line = |s: &Seen| format!("{} {}?{}", s.method, s.path, s.query);
    let (recorded_lines, sent_lines): (Vec<String>, Vec<String>) = (
        recorded.iter().map(line).collect(),
        sent.iter().map(line).collect(),
    );
    if sent_lines == recorded_lines {
        for (r, s) in recorded.iter().zip(&sent) {
            let (want, got) = (body(&r.body), sent_body(&s.body, volatile, &mut map));
            if want != got {
                diffs.push(format!(
                    "request body of {} {}:\n  recorded {want}\n  ronin    {got}",
                    r.method, r.path
                ));
            }
        }
    } else {
        diffs.push(format!(
            "requests:\n  recorded {recorded_lines:?}\n  ronin    {sent_lines:?}"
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
        let volatile = volatile_keys(&scenario);
        let uuids = uuid_count(&recording.to_string());
        let mut waits = pending.remove(&scenario).unwrap_or_default();
        for step in recording["steps"].as_array().unwrap() {
            let name = text(step, "name");
            let diffs = replay(step, overrides.iter().any(|o| o == name), uuids, &volatile);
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

// req: CLI-002 (the replay compares request bodies as JSON: a recorded
// body ronin does not send is reported)
#[test]
fn a_wrong_request_body_is_caught() {
    let file = fixtures().join("recorded/cli-lists.json");
    let recording: Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let mut step = recording["steps"][0].clone();
    assert_eq!(text(&step, "name"), "empty-status");
    let uuids = uuid_count(&recording.to_string());
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());
    step["exchanges"][0]["request_body"] = r#"{"Job":{"ID":"web"}}"#.into();
    let diffs = replay(&step, false, uuids, &[]);
    assert_eq!(diffs.len(), 1, "{diffs:?}");
    assert!(
        diffs[0].starts_with("request body of GET /v1/jobs:"),
        "{diffs:?}"
    );
}

// req: CLI-002 (request bodies are normalised like the recorded side:
// JSON key order and layout, the text masks, volatile keys)
#[test]
fn request_bodies_compare_as_normalised_json() {
    let mut map = IdMap::seeded(0);
    let volatile = vec!["stats".to_owned()];
    let sent = sent_body(
        "{\"b\":[1],\"ID\":\"70d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d\",\"x\":{\"stats\":7}}\n",
        &volatile,
        &mut map,
    );
    let recorded = r#"{"x":{"stats":"<volatile>"},"ID":"<uuid:1>","b":[1]}"#;
    assert_eq!(sent, body(recorded));
    assert_ne!(
        sent,
        body(r#"{"x":{"stats":"<volatile>"},"ID":"<uuid:1>","b":[2]}"#)
    );
    assert_eq!(sent_body("", &volatile, &mut map), body(""));
    assert_eq!(body("not json"), Value::String("not json".into()));
}
