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
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ronin_api::{Client, Config};
use ronin_cli::monitor::monitor;
use serde_json::Value;
use support::fake_server::{Exchange, FakeServer, NO_EXCHANGE, Seen};
use support::normalize::{CLI_ADDR, IdMap, normalize_cli, restore, restore_body, uuid_count};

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

/// Where the recorded steps name their job files (`docs/protocol/cli.md`,
/// "Recording procedure").
const JOBS: &str = "/jobs/";

/// An argument naming a recorded job file, pointed at its copy in
/// `fixtures/cli/jobs/`; any other argument as it is.
fn job_file(arg: &str) -> String {
    match arg.strip_prefix(JOBS) {
        Some(name) => format!("{}/{name}", fixtures().join("jobs").display()),
        None => arg.to_owned(),
    }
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
        body: restore_body(text(e, "body")),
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
            .map(|a| job_file(&restore(a.as_str().unwrap()))),
    );
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let get = |k: &str| env.get(k).cloned();
    let outcome = ronin_cli::run(args, &get, &mut std::io::empty(), &mut out, &mut err);

    let mut map = IdMap::seeded(uuids);
    let mut norm = |bytes: Vec<u8>| {
        let text = String::from_utf8(bytes).unwrap();
        let text = if own_address {
            text
        } else {
            text.replace(&server.url(), CLI_ADDR)
        };
        let text = text.replace(&job_file(JOBS), JOBS);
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

/// A step of `cli-job-writes`, and the recording's UUID count.
fn job_writes_step(name: &str) -> (Value, usize) {
    recorded_step("cli-job-writes", name)
}

/// The step `name` of the recording `scenario`, and the number of UUIDs in
/// the recording.
fn recorded_step(scenario: &str, name: &str) -> (Value, usize) {
    let file = fixtures().join(format!("recorded/{scenario}.json"));
    let recording: Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let step = recording["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| text(s, "name") == name)
        .unwrap()
        .clone();
    (step, uuid_count(&recording.to_string()))
}

/// What one run of the monitor did, normalised like a replay.
#[derive(Debug)]
struct Monitored {
    exit: u8,
    stdout: String,
    stderr: String,
    requests: Vec<String>,
}

/// The empty `TZ` of a replay: UTC, as recorded.
fn utc(key: &str) -> Option<String> {
    (key == "TZ").then(String::new)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn client(address: String) -> Client {
    Client::new(Config {
        address,
        ..Config::default()
    })
    .unwrap()
}

/// Runs the monitor on the evaluation `step` reads, against the step's
/// exchanges, writing stdout to `out`.
fn monitor_into(step: &Value, uuids: usize, verbose: bool, out: &mut dyn Write) -> Monitored {
    let exchanges: Vec<Exchange> = step["exchanges"]
        .as_array()
        .unwrap()
        .iter()
        .map(exchange)
        .collect();
    let eval = exchanges
        .iter()
        .find_map(|e| e.path.strip_prefix("/v1/evaluation/"))
        .unwrap()
        .trim_end_matches("/allocations")
        .to_owned();
    let server = FakeServer::start(exchanges);
    let client = client(server.url());
    let mut buf = Vec::new();
    let mut err = Vec::new();
    let exit = runtime().block_on(monitor(&client, &eval, verbose, &mut buf, &mut err, &utc));
    out.write_all(&buf).unwrap();
    let mut map = IdMap::seeded(uuids);
    let stdout = normalize_cli(&String::from_utf8(buf).unwrap(), &mut map);
    let stderr = normalize_cli(&String::from_utf8(err).unwrap(), &mut map);
    let requests = server
        .seen()
        .iter()
        .map(|s| {
            let path = normalize_cli(&s.path, &mut map);
            format!("{} {path}?{}", s.method, normalize_cli(&s.query, &mut map))
        })
        .collect();
    Monitored {
        exit,
        stdout,
        stderr,
        requests,
    }
}

fn monitor_step(step: &Value, uuids: usize, verbose: bool) -> Monitored {
    monitor_into(step, uuids, verbose, &mut std::io::sink())
}

/// The recorded monitor output of a step: its stdout from the first `==>`.
fn recorded_monitor(step: &Value) -> &str {
    let stdout = text(step, "stdout");
    &stdout[stdout.find("==> ").unwrap()..]
}

/// The recorded requests of the monitor: from the evaluation read on.
fn recorded_requests(step: &Value) -> Vec<String> {
    step["exchanges"]
        .as_array()
        .unwrap()
        .iter()
        .skip_while(|e| text(e, "query") != "related=true")
        .map(|e| {
            format!(
                "{} {}?{}",
                text(e, "method"),
                text(e, "path"),
                text(e, "query")
            )
        })
        .collect()
}

/// The steps whose stdout holds the monitor.
const MONITOR_STEPS: [&str; 9] = [
    "run-monitor",
    "eval-monitor",
    "scale",
    "revert",
    "stop",
    "stop-purge",
    "dispatch",
    "periodic-force",
    "run-failing",
];

// req: CLI-004 (the monitor prints the recorded lines and sends the recorded
// reads for every recorded monitor step, cli-job-writes)
#[test]
fn monitor_replays_recorded_steps() {
    for name in MONITOR_STEPS {
        let (step, uuids) = job_writes_step(name);
        let got = monitor_step(&step, uuids, false);
        assert_eq!(got.stdout, recorded_monitor(&step), "{name}");
        assert_eq!(got.stderr, "", "{name}");
        assert_eq!(got.requests, recorded_requests(&step), "{name}");
        assert_eq!(
            i64::from(got.exit),
            step["exit"].as_i64().unwrap(),
            "{name}"
        );
    }
}

// req: CLI-004 (failed placements: the recorded block, then exit 2 without
// a deployment, or the deployment followed to its end; cli-job-plan)
#[test]
fn monitor_reports_failed_placements() {
    for (name, exit) in [
        ("run-placement-failed", 2),
        ("eval-placement-failed", 2),
        ("run-placement-partial", 1),
    ] {
        let (step, uuids) = recorded_step("cli-job-plan", name);
        let got = monitor_step(&step, uuids, false);
        assert_eq!(got.stdout, recorded_monitor(&step), "{name}");
        assert_eq!(got.stderr, "", "{name}");
        assert_eq!(got.requests, recorded_requests(&step), "{name}");
        assert_eq!(
            i64::from(got.exit),
            step["exit"].as_i64().unwrap(),
            "{name}"
        );
        assert_eq!(got.exit, exit, "{name}");
    }
}

// req: CLI-004 (a failed deployment ends the monitor with exit 1 after the
// recorded reads, no further read; cli-job-writes/run-failing)
#[test]
fn monitor_stops_on_failed_deployment() {
    let (step, uuids) = job_writes_step("run-failing");
    let got = monitor_step(&step, uuids, false);
    assert_eq!(got.exit, 1);
    assert!(
        got.stdout
            .ends_with("Status      = failed\nDescription = Failed due to unhealthy allocations\n\nDeployed\nTask Group  Desired  Placed  Healthy  Unhealthy  Progress Deadline\ng           1        1       0        1          2000-01-01T00:00:00Z\n"),
        "{}",
        got.stdout
    );
    assert_eq!(got.requests, recorded_requests(&step));
}

// req: CLI-004 (a batch job's evaluation names no deployment: the eval
// lines only, no deployment read; cli-job-writes/dispatch, periodic-force,
// stop-purge)
#[test]
fn monitor_no_deployment() {
    for name in ["dispatch", "periodic-force", "stop-purge"] {
        let (step, uuids) = job_writes_step(name);
        let got = monitor_step(&step, uuids, false);
        assert_eq!(got.exit, 0, "{name}");
        assert!(
            got.stdout.ends_with("finished with status \"complete\"\n"),
            "{name}: {}",
            got.stdout
        );
        assert!(!got.stdout.contains("deployment"), "{name}");
        assert!(
            got.requests.iter().all(|r| !r.contains("/v1/deployment/")),
            "{name}: {:?}",
            got.requests
        );
    }
}

// req: CLI-004 (-verbose: full IDs in the monitor; provisional, Q19)
#[test]
fn monitor_verbose_prints_full_ids() {
    let (step, uuids) = job_writes_step("scale");
    let got = monitor_step(&step, uuids, true);
    assert_eq!(
        got.stdout,
        recorded_monitor(&step).replace("<id8:", "<uuid:")
    );
}

/// `step` with the body of its evaluation read changed by `f`.
fn with_eval(step: &Value, f: impl Fn(&mut Value)) -> Value {
    let mut step = step.clone();
    for e in step["exchanges"].as_array_mut().unwrap() {
        if e["query"] == "related=true" {
            let mut body: Value = serde_json::from_str(text(e, "body")).unwrap();
            f(&mut body);
            e["body"] = body.to_string().into();
        }
    }
    step
}

// req: CLI-004 (an evaluation still pending is read again with a blocking
// read until it is not; provisional, Q19)
#[test]
fn monitor_waits_for_a_pending_evaluation() {
    let (step, uuids) = job_writes_step("run-monitor");
    let pending = with_eval(&step, |b| b["Status"] = "pending".into());
    let mut again = step["exchanges"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["query"] == "related=true")
        .unwrap()
        .clone();
    let index = text(&again["headers"], "x-nomad-index").to_owned();
    again["query"] = format!("index={index}&related=true").into();
    let mut pending = pending;
    pending["exchanges"].as_array_mut().unwrap().push(again);
    let got = monitor_step(&pending, uuids, false);
    assert_eq!(got.stdout, recorded_monitor(&step));
    assert_eq!(got.exit, 0);
    let mut want = recorded_requests(&step);
    want.insert(
        1,
        format!(
            "{}&related=true",
            want[0].replace("related=true", &format!("index={index}"))
        ),
    );
    assert_eq!(got.requests, want);
}

// req: CLI-004 (an evaluation that ends other than `complete` ends the
// monitor with exit 1 and no deployment read; provisional, Q19)
#[test]
fn monitor_stops_on_an_incomplete_evaluation() {
    let (step, uuids) = job_writes_step("run-monitor");
    let failed = with_eval(&step, |b| b["Status"] = "failed".into());
    let got = monitor_step(&failed, uuids, false);
    assert_eq!(got.exit, 1);
    assert!(
        got.stdout
            .ends_with("Evaluation status changed: \"pending\" -> \"failed\"\n==> 2000-01-01T00:00:00Z: Evaluation \"<id8:3>\" finished with status \"failed\"\n"),
        "{}",
        got.stdout
    );
    assert!(got.requests.iter().all(|r| !r.contains("/v1/deployment/")));
}

/// `step` with an evaluation read whose body is no JSON.
fn garbled(step: &Value) -> Value {
    let mut step = step.clone();
    for e in step["exchanges"].as_array_mut().unwrap() {
        if e["query"] == "related=true" {
            e["body"] = "{".into();
        }
    }
    step
}

/// `step` without the exchanges `drop` picks.
fn without(step: &Value, drop: impl Fn(&Value) -> bool) -> Value {
    let mut step = step.clone();
    step["exchanges"]
        .as_array_mut()
        .unwrap()
        .retain(|e| !drop(e));
    step
}

// req: CLI-002 (a failed read of the monitor prints the error with exit 1;
// the texts are provisional, Q19)
#[test]
fn monitor_read_errors() {
    let (step, uuids) = job_writes_step("run-monitor");
    let missing = format!("Unexpected response code: 404 ({NO_EXCHANGE})\n");
    let cases = [
        (
            without(&step, |e| e["query"] == "related=true"),
            format!("Error querying evaluation: {missing}"),
        ),
        (
            without(&step, |e| text(e, "path").ends_with("/allocations")),
            format!("Error querying evaluation: {missing}"),
        ),
        (
            without(&step, |e| e["query"] == "index=6&stale="),
            format!("Error querying deployment: {missing}"),
        ),
        (
            with_eval(&step, |b| b["Status"] = "pending".into()),
            format!("Error querying evaluation: {missing}"),
        ),
        (
            garbled(&step),
            "Error querying evaluation: EOF while parsing an object at line 1 column 1\n"
                .to_owned(),
        ),
    ];
    for (broken, want) in cases {
        let got = monitor_step(&broken, uuids, false);
        assert_eq!((got.exit, got.stderr.as_str()), (1, want.as_str()));
        assert!(got.stdout.starts_with("==> "), "{}", got.stdout);
    }
}

/// A stdout whose writes fail.
struct Broken;

impl Write for Broken {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("closed"))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// req: CLI-002 (stdout that cannot be written ends the monitor with exit 1)
#[test]
fn monitor_write_error() {
    let client = client("http://127.0.0.1:1".into());
    let mut err = Vec::new();
    let exit = runtime().block_on(monitor(&client, "e", false, &mut Broken, &mut err, &utc));
    assert_eq!(
        (exit, String::from_utf8(err).unwrap()),
        (1, "closed\n".to_owned())
    );
}

// req: CLI-004 (Ctrl-C: the monitor dropped while it waits on a read ends
// without a panic, with what it printed so far; Q19)
#[test]
fn monitor_dropped_midway() {
    // A listener that never accepts: the evaluation read waits forever.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = client(format!("http://{}", listener.local_addr().unwrap()));
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let id = "c0ffee01-1111-4222-8333-000000000001";
    let timed_out = runtime().block_on(async {
        tokio::time::timeout(
            Duration::from_millis(200),
            monitor(&client, id, false, &mut out, &mut err, &utc),
        )
        .await
        .is_err()
    });
    assert!(timed_out);
    let stdout = normalize_cli(&String::from_utf8(out).unwrap(), &mut IdMap::seeded(1));
    assert_eq!(
        stdout,
        "==> 2000-01-01T00:00:00Z: Monitoring evaluation \"<id8:1>\"\n"
    );
    assert_eq!(String::from_utf8(err).unwrap(), "");
}

/// `ronin <args>` against a fake agent without exchanges: exit, stdout,
/// stderr and the requests it got.
fn without_agent(args: &[&str]) -> (ronin_cli::Outcome, String, String, usize) {
    let server = FakeServer::start(vec![]);
    let env = |k: &str| (k == "NOMAD_ADDR").then(|| server.url());
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let words = std::iter::once("ronin".to_owned()).chain(args.iter().map(|a| job_file(a)));
    let outcome = ronin_cli::run(words, &env, &mut std::io::empty(), &mut out, &mut err);
    (
        outcome,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
        server.seen().len(),
    )
}

/// The exit code of a refused job file: 255 for `job plan` ("Error
/// determining plan results", public `job plan` command page), else 1.
fn exit_for(args: &[&str]) -> u8 {
    if args.get(1) == Some(&"plan") { 255 } else { 1 }
}

// req: JS-003 (a jobspec without -json, HCL or not, is refused with ERR_HCL
// and exit 1 (job plan: 255) before any request; CLI core plan Q9)
#[test]
fn hcl_file_refused_without_request() {
    for args in [
        &["job", "run", "/jobs/web.json"][..],
        &["job", "run", "-detach", "web.nomad.hcl"],
        &["job", "plan", "/jobs/web.json"],
        &["job", "validate", "/jobs/web.json"],
        &["run", "/jobs/web.json"],
    ] {
        let want = format!("{}\n", ronin_cli::ERR_HCL);
        assert_eq!(
            without_agent(args),
            (
                ronin_cli::Outcome::Exit(exit_for(args)),
                String::new(),
                want,
                0
            ),
            "{args:?}"
        );
    }
}

// req: JS-003 (the HCL-only flags -var, -var-file and -hcl2-strict of job
// run, job plan and job validate, and job inspect's -hcl and -with-vars,
// answer ERR_HCL before any request; CLI core plan R2)
#[test]
fn hcl_only_flags_refused_without_request() {
    for args in [
        &["job", "run", "-json", "-var", "a=b", "/jobs/web.json"][..],
        &[
            "job",
            "run",
            "-json",
            "-var-file",
            "v.hcl",
            "/jobs/web.json",
        ],
        &["job", "run", "-json", "-hcl2-strict", "/jobs/web.json"],
        &["run", "-json", "-detach", "-var=a=b", "/jobs/web.json"],
        &["job", "inspect", "-hcl", "web"],
        &["job", "inspect", "-with-vars", "web"],
        &["job", "plan", "-json", "-var", "a=b", "/jobs/web.json"],
        &[
            "job",
            "plan",
            "-json",
            "-var-file",
            "v.hcl",
            "/jobs/web.json",
        ],
        &[
            "job",
            "plan",
            "-json",
            "-hcl2-strict=false",
            "/jobs/web.json",
        ],
        &["job", "validate", "-json", "-var=a=b", "/jobs/web.json"],
        &[
            "job",
            "validate",
            "-json",
            "-var-file",
            "v.hcl",
            "/jobs/web.json",
        ],
        &["job", "validate", "-json", "-hcl2-strict", "/jobs/web.json"],
    ] {
        // `job plan` exits with its error code, as for an HCL file.
        let code = if args[1] == "plan" {
            ronin_cli::commands::EXIT_PLAN_ERROR
        } else {
            1
        };
        assert_eq!(
            without_agent(args),
            (
                ronin_cli::Outcome::Exit(code),
                String::new(),
                format!("{}\n", ronin_cli::ERR_HCL),
                0
            ),
            "{args:?}"
        );
    }
}

// req: JS-003 (a job file that is no valid JSON prints the recorded parse
// error with exit 1 and sends nothing, cli-job-writes/run-invalid-json)
#[test]
fn invalid_json_refused_without_request() {
    let (step, _) = job_writes_step("run-invalid-json");
    for cmd in [
        &["job", "run"][..],
        &["job", "plan"],
        &["job", "validate"],
        &["run"],
    ] {
        let args: Vec<&str> = cmd
            .iter()
            .copied()
            .chain(["-json", "/jobs/broken.json"])
            .collect();
        assert_eq!(
            without_agent(&args),
            (
                ronin_cli::Outcome::Exit(exit_for(&args)),
                String::new(),
                text(&step, "stderr").to_owned(),
                0
            ),
            "{args:?}"
        );
    }
    // A syntax error other than a cut-off file keeps the recorded prefix.
    let dir = std::env::temp_dir().join(format!("ronin-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("syntax.json");
    std::fs::write(&file, "{x}").unwrap();
    let (outcome, _, err, seen) = without_agent(&["job", "run", "-json", file.to_str().unwrap()]);
    assert_eq!((outcome, seen), (ronin_cli::Outcome::Exit(1), 0));
    assert!(
        err.starts_with("Error getting job struct: Failed to parse JSON job: key must be a string"),
        "{err}"
    );
    // A file that cannot be read keeps the first part.
    let (outcome, _, err, seen) = without_agent(&["job", "run", "-json", "/nonexistent.json"]);
    assert_eq!((outcome, seen), (ronin_cli::Outcome::Exit(1), 0));
    assert!(err.starts_with("Error getting job struct: "), "{err}");
}

// req: CLI-002 (a -check-index mismatch prints the agent's refusal and `Job
// not updated` with exit 1, after the one enforced write and nothing else,
// cli-job-writes/run-check-index)
#[test]
fn check_index_mismatch_is_refused() {
    let (step, uuids) = job_writes_step("run-check-index");
    assert_eq!(step["exchanges"].as_array().unwrap().len(), 1);
    let sent: Value = serde_json::from_str(text(&step["exchanges"][0], "request_body")).unwrap();
    assert_eq!(
        (&sent["EnforceIndex"], &sent["JobModifyIndex"]),
        (&true.into(), &5.into())
    );
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());
}

/// `step` with the `x-nomad-index` header dropped from the exchanges `pick`
/// chooses.
fn no_index(step: &Value, pick: impl Fn(&Value) -> bool) -> Value {
    let mut step = step.clone();
    for e in step["exchanges"].as_array_mut().unwrap() {
        if pick(e) {
            e["headers"]
                .as_object_mut()
                .unwrap()
                .remove("x-nomad-index");
        }
    }
    step
}

// req: CLI-004 (an answer without X-Nomad-Index ends the monitor with an
// error rather than a blocking read at index 0, which would spin; Q19)
#[test]
fn monitor_refuses_to_block_without_an_index() {
    let (step, uuids) = job_writes_step("run-monitor");
    let pending = no_index(&with_eval(&step, |b| b["Status"] = "pending".into()), |e| {
        e["query"] == "related=true"
    });
    let deployment = no_index(&step, |e| e["query"] == "stale=");
    for (broken, what) in [
        (pending, "Error querying evaluation:"),
        (deployment, "Error querying deployment:"),
    ] {
        let got = monitor_step(&broken, uuids, false);
        assert_eq!(
            (got.exit, got.stderr),
            (1, format!("{what} {}\n", ronin_cli::monitor::ERR_NO_INDEX))
        );
        assert!(
            got.requests.iter().all(|r| !r.contains("index=")),
            "{:?}",
            got.requests
        );
    }
}

/// `step` run with `args` in place of its own, and its first request body
/// changed by `f`.
fn rerun(step: &Value, args: &[&str], f: impl Fn(&mut Value)) -> Value {
    let mut step = step.clone();
    step["args"] = args.iter().copied().collect();
    let e = &mut step["exchanges"][0];
    let mut body: Value = serde_json::from_str(text(e, "request_body")).unwrap();
    f(&mut body);
    e["request_body"] = body.to_string().into();
    step
}

// req: CLI-001 (job run's and job plan's flags join the request body, and
// -verbose gives the monitor full IDs; provisional, Q17 and Q19)
#[test]
fn write_flags_join_the_request() {
    let (step, uuids) = job_writes_step("run-detach");
    let flags = [
        "job",
        "run",
        "-json",
        "-detach",
        "-policy-override",
        "-preserve-counts",
        "-eval-priority",
        "70",
        "/jobs/web.json",
    ];
    let step = rerun(&step, &flags, |b| {
        b["PolicyOverride"] = true.into();
        b["PreserveCounts"] = true.into();
        b["EvalPriority"] = 70.into();
    });
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());

    let (step, uuids) = job_writes_step("plan-new");
    let flags = ["job", "plan", "-json", "-policy-override", "/jobs/web.json"];
    let step = rerun(&step, &flags, |b| b["PolicyOverride"] = true.into());
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());

    let (step, uuids) = job_writes_step("run-monitor");
    let mut step = rerun(
        &step,
        &["run", "-json", "-verbose", "/jobs/web-meta.json"],
        |_| {},
    );
    step["stdout"] = text(&step, "stdout").replace("<id8:", "<uuid:").into();
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());
}

/// `step` with `id` in place of the job `web`: in its arguments, the
/// lookup's prefix, the paths (escaped as `cli-job-writes/stop-detach`
/// shows) and the bodies.
fn with_job_id(step: &Value, id: &str, path_id: &str, query_id: &str) -> Value {
    let mut step = step.clone();
    for a in step["args"].as_array_mut().unwrap() {
        if a == "web" {
            *a = id.into();
        }
    }
    let quoted = serde_json::to_string(id).unwrap();
    for e in step["exchanges"].as_array_mut().unwrap() {
        e["path"] = text(e, "path")
            .replace("/web", &format!("/{path_id}"))
            .into();
        e["query"] = text(e, "query")
            .replace("prefix=web", &format!("prefix={query_id}"))
            .into();
        for key in ["body", "request_body"] {
            e[key] = text(e, key).replace("\"web\"", &quoted).into();
        }
    }
    step
}

// req: CLI-001 (a job ID that needs escaping: `&` kept and `<` escaped in
// the path, both escaped in the lookup's prefix; job stop as recorded,
// cli-job-writes/stop-detach; job eval with the same ID, unrecorded)
#[test]
fn stop_escapes_id() {
    let volatile = volatile_keys("cli-job-writes");
    let (step, uuids) = job_writes_step("stop-detach");
    let paths: Vec<&str> = step["exchanges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| text(e, "path"))
        .collect();
    assert_eq!(paths, ["/v1/jobs", "/v1/job/a&b%3Cc", "/v1/job/a&b%3Cc"]);
    assert_eq!(replay(&step, false, uuids, &volatile), Vec::<String>::new());

    let (step, uuids) = job_writes_step("eval-detach");
    let step = with_job_id(&step, "a&b<c", "a&b%3Cc", "a%26b%3Cc");
    assert_eq!(
        text(&step["exchanges"][1], "path"),
        "/v1/job/a&b%3Cc/evaluate"
    );
    assert_eq!(replay(&step, false, uuids, &volatile), Vec::<String>::new());
}

// req: CLI-001 (job stop's and job eval's flags join the recorded query and
// body; -yes asks nothing; provisional, Q19)
#[test]
fn stop_and_eval_flags_join_the_request() {
    let (mut step, uuids) = job_writes_step("stop-detach");
    step["args"] = [
        "job",
        "stop",
        "-detach",
        "-yes",
        "-global",
        "-no-shutdown-delay",
        "-eval-priority=70",
        "a&b<c",
    ]
    .into_iter()
    .collect();
    step["exchanges"][2]["query"] =
        "eval_priority=70&global=true&namespace=default&no_shutdown_delay=true&purge=false".into();
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());

    let (step, uuids) = job_writes_step("eval-detach");
    let mut step = step;
    step["args"] = ["job", "eval", "-detach", "-force-reschedule", "web"]
        .into_iter()
        .collect();
    let e = &mut step["exchanges"][1];
    let mut body: Value = serde_json::from_str(text(e, "request_body")).unwrap();
    body["EvalOptions"]["ForceReschedule"] = true.into();
    e["request_body"] = body.to_string().into();
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());
}

// req: CLI-004 (the drain monitor blocks on the node until its
// DrainStrategy is gone, then prints `Drain complete` last and reads
// nothing more; cli-nodes/drain-monitor-alloc, Q21)
#[test]
fn drain_monitor_stops_on_complete() {
    let (step, uuids) = recorded_step("cli-nodes", "drain-monitor-alloc");
    assert_eq!(replay(&step, false, uuids, &[]), Vec::<String>::new());

    // The first node read still drains; the next, from its index, does not.
    let mut waiting = step.clone();
    let exchanges = waiting["exchanges"].as_array_mut().unwrap();
    let mut done = exchanges.last().unwrap().clone();
    let last = exchanges.last_mut().unwrap();
    assert!(text(last, "query").starts_with("index="), "{last}");
    let mut node: Value = serde_json::from_str(text(last, "body")).unwrap();
    node["DrainStrategy"] = serde_json::json!({"Deadline": 5_000_000_000_i64});
    last["body"] = node.to_string().into();
    done["query"] = format!("index={}&stale=", text(&last["headers"], "x-nomad-index")).into();
    exchanges.push(done);
    assert_eq!(replay(&waiting, false, uuids, &[]), Vec::<String>::new());
}

// req: CLI-004 (a blocking allocation read that changed nothing reads the
// node; a DrainStrategy gone while allocations run prints `Drain complete`
// and the monitor goes on until they stop, as cli-cluster/drain-cancelled
// shows: the reference printed the line when the drain was cancelled and
// the allocation lines after it; Q21)
#[test]
fn drain_monitor_goes_on_after_an_unset_drain() {
    let (step, uuids) = recorded_step("cli-nodes", "drain-monitor-alloc");
    let mut unset = step.clone();
    let exchanges = unset["exchanges"].as_array_mut().unwrap();
    let mut node = exchanges.pop().unwrap();
    // A blocking read that answers the stale read's list unchanged.
    let mut quiet = exchanges[3].clone();
    quiet["query"] = format!(
        "index={}&stale=",
        text(&exchanges[3]["headers"], "x-nomad-index")
    )
    .into();
    node["query"] = "stale=".into();
    exchanges.splice(4..4, [quiet, node]);
    // The output reads as recorded: `Drain complete` comes right before the
    // allocation lines, and the recorder moves it after them (fixtures/README.md).
    assert_eq!(replay(&unset, false, uuids, &[]), Vec::<String>::new());

    // Still draining: the monitor goes on as recorded.
    let mut draining = step.clone();
    let mut node = unset["exchanges"][5].clone();
    let mut body: Value = serde_json::from_str(text(&node, "body")).unwrap();
    body["DrainStrategy"] = serde_json::json!({"Deadline": 5_000_000_000_i64});
    node["body"] = body.to_string().into();
    let quiet = unset["exchanges"][4].clone();
    let exchanges = draining["exchanges"].as_array_mut().unwrap();
    exchanges.splice(4..4, [quiet, node]);
    assert_eq!(replay(&draining, false, uuids, &[]), Vec::<String>::new());
}

/// `step` ending after `keep` exchanges and `lines` lines of stdout, with
/// exit 1 and `stderr`: a drain monitor that failed there.
fn drain_failed(step: &Value, keep: usize, lines: usize, stderr: &str) -> Value {
    let mut step = step.clone();
    let stdout: String = text(&step, "stdout")
        .split_inclusive('\n')
        .take(lines)
        .collect();
    step["stdout"] = stdout.into();
    step["stderr"] = format!("{} {stderr}\n", ronin_cli::commands::ERR_QUERYING_NODES).into();
    step["exit"] = 1.into();
    step["exchanges"].as_array_mut().unwrap().truncate(keep);
    step
}

// req: CLI-004 (an answer without an index to block on ends the drain
// monitor with an error rather than a blocking read at index 0; Q21)
#[test]
fn drain_monitor_refuses_to_block_without_an_index() {
    let no_index_text = ronin_cli::monitor::ERR_NO_INDEX;
    // The allocations answer without X-Nomad-Index.
    let (step, uuids) = recorded_step("cli-nodes", "drain-monitor-alloc");
    let broken = no_index(&step, |e| e["query"] == "stale=");
    let broken = drain_failed(&broken, 4, 2, no_index_text);
    assert_eq!(replay(&broken, false, uuids, &[]), Vec::<String>::new());

    // The drain answer without `Index`: no node read to block on.
    let (mut step, uuids) = recorded_step("cli-nodes", "drain-monitor-empty");
    step["exchanges"][2]["body"] = r#"{"EvalIDs":null}"#.into();
    let broken = drain_failed(&step, 4, 3, no_index_text);
    assert_eq!(replay(&broken, false, uuids, &[]), Vec::<String>::new());
}

// req: CLI-004 (a failed read or write ends the drain monitor with exit 1:
// ERR_QUERYING_NODES and the error, or the write error; Q21)
#[test]
fn drain_monitor_reports_failures() {
    let refused = |step: &Value, at: usize| {
        let mut step = step.clone();
        step["exchanges"][at]["status"] = 500.into();
        step["exchanges"][at]["body"] = "no".into();
        step
    };
    let text500 = "Unexpected response code: 500 (no)";
    // The first allocation read, a blocking one, then the node read.
    let (step, uuids) = recorded_step("cli-nodes", "drain-monitor-alloc");
    for (at, lines) in [(3, 2), (4, 2)] {
        let broken = drain_failed(&refused(&step, at), at + 1, lines, text500);
        assert_eq!(
            replay(&broken, false, uuids, &[]),
            Vec::<String>::new(),
            "{at}"
        );
    }
    let (step, uuids) = recorded_step("cli-nodes", "drain-monitor-empty");
    let broken = drain_failed(&refused(&step, 4), 5, 3, text500);
    assert_eq!(replay(&broken, false, uuids, &[]), Vec::<String>::new());

    let client = client("http://127.0.0.1:1".into());
    let mut err = Vec::new();
    let mut out = Broken;
    let first = ["first".to_owned()];
    let monitor =
        ronin_cli::drain::drain_monitor(&client, "n", 1, &first, &mut out, &mut err, &utc);
    let exit = runtime().block_on(monitor);
    assert_eq!(
        (exit, String::from_utf8(err).unwrap()),
        (1, "closed\n".to_owned())
    );
}

// req: CLI-002 (node eligibility and node drain take one node; provisional
// text, Q21, nothing sent)
#[test]
fn node_writes_take_one_node() {
    for cmd in ["eligibility", "drain"] {
        let want = format!("{} <node>\n", ronin_cli::commands::ERR_ONE_ARG);
        for args in [
            &["node", cmd, "-enable", "-yes"][..],
            &["node", cmd, "-enable", "a", "b"],
        ] {
            let args: Vec<&str> = args
                .iter()
                .copied()
                .filter(|a| cmd == "drain" || *a != "-yes")
                .collect();
            assert_eq!(
                without_agent(&args),
                (ronin_cli::Outcome::Exit(1), String::new(), want.clone(), 0),
                "{args:?}"
            );
        }
    }
}
