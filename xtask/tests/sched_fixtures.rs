//! The scheduler recorder (`fixtures sched-record`): loading scenarios,
//! assembling a raw capture, and the capture sequence against a stub
//! upstream (a fake transport playing the agent).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)] // test-only crate

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Result, bail};
use kiyome_xtask::fixtures::{Exchange, StreamRead, Transport};
use serde_json::{Value, json};
use xtask::sched_fixtures::{Client, Scenario, assemble, record, record_to};

fn data(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/sched")
        .join(name)
}

fn raw() -> Value {
    serde_json::from_str(&std::fs::read_to_string(data("raw.json")).unwrap()).unwrap()
}

/// Writes a scenario beside a `jobs/` directory holding `web.json`.
fn scenario_file(dir: &Path, text: &str) -> PathBuf {
    std::fs::create_dir_all(dir.join("jobs")).unwrap();
    std::fs::create_dir_all(dir.join("scenarios")).unwrap();
    std::fs::write(dir.join("jobs/web.json"), r#"{"Job": {"ID": "web"}}"#).unwrap();
    let file = dir.join("scenarios/s.toml");
    std::fs::write(&file, text).unwrap();
    file
}

fn load_err(text: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    format!(
        "{:#}",
        Scenario::load(&scenario_file(dir.path(), text)).unwrap_err()
    )
}

const HEAD: &str = "name = \"s\"\nsource = \"https://example.invalid/doc\"\n";
const STEP: &str = "[[step]]\nname = \"a\"\njob = \"web.json\"\n";

// req: SCH-004 (a node keeps one symbol in every run, allocation IDs as map keys too)
#[test]
fn uuids_become_symbols_consistently() {
    let mut raw = raw();
    let alloc = raw["steps"][0]["before"]["allocations"][0]["ID"].clone();
    raw["steps"][0]["runs"][1]["evaluation"]["Seen"] = json!({ alloc.as_str().unwrap(): 1 });
    let rec = assemble(raw);
    let text = rec.to_string();
    assert!(!text.contains("5c000001"), "{text}");
    let step = &rec["steps"][0];
    let node = &step["before"]["nodes"][0]["ID"];
    assert!(node.as_str().unwrap().starts_with("<uuid:"), "{node}");
    for run in step["runs"].as_array().unwrap() {
        assert_eq!(&run["allocations"][0]["NodeID"], node);
        assert_eq!(run["allocations"][0]["EvalID"], run["evaluation"]["ID"]);
    }
    let before = step["before"]["allocations"][0]["ID"].as_str().unwrap();
    assert_eq!(step["runs"][1]["evaluation"]["Seen"][before], 1, "{text}");
    assert_eq!(step["before"]["nodes"][0]["Name"], "sched-client1");
}

// req: SCH-004 (times stay numbers: the evaluation's CreateTime is the replay's now)
#[test]
fn times_and_indexes_stay_numeric() {
    let raw = raw();
    let rec = assemble(raw.clone());
    for pointer in [
        "/steps/0/runs/0/evaluation/CreateTime",
        "/steps/0/runs/1/evaluation/CreateIndex",
        "/steps/0/runs/0/allocations/0/ModifyTime",
        "/steps/0/before/allocations/0/CreateTime",
        "/steps/0/before/nodes/1/StatusUpdatedAt",
        "/steps/0/before/node_pools/0/NodeIdentityTTL",
        "/steps/0/job/SubmitTime",
    ] {
        let value = rec.pointer(pointer).unwrap();
        assert!(value.is_u64(), "{pointer}: {value}");
        assert_eq!(Some(value), raw.pointer(pointer), "{pointer}");
    }
}

// req: SCH-004 (a run's allocations drop their copy of the job, plan Q5)
#[test]
fn run_allocations_lose_their_job() {
    let rec = assemble(raw());
    let step = &rec["steps"][0];
    for run in step["runs"].as_array().unwrap() {
        let alloc = run["allocations"][0].as_object().unwrap();
        assert!(!alloc.contains_key("Job"), "{alloc:?}");
        assert!(alloc.contains_key("NodeID"));
    }
    assert_eq!(step["before"]["allocations"][0]["Job"]["ID"], "filler");
    assert_eq!(rec["provenance"]["binary"], "nomad 2.0.7");
}

// req: SCH-004 (a random recording has exactly one step)
#[test]
fn a_random_scenario_has_one_step() {
    let err = load_err(&format!(
        "{HEAD}deterministic = false\nruns = 200\n{STEP}{}",
        STEP.replace("\"a\"", "\"b\"")
    ));
    assert!(err.contains("one step"), "{err}");
    let dir = tempfile::tempdir().unwrap();
    let ok = Scenario::load(&scenario_file(
        dir.path(),
        &format!("{HEAD}deterministic = false\nruns = 200\n{STEP}"),
    ))
    .unwrap();
    assert_eq!(ok.runs, 200);
    assert!(!ok.deterministic);
}

// req: SCH-004 (a multi-step scenario runs once; unknown keys and bad names are refused)
#[test]
fn a_multi_step_scenario_has_one_run() {
    let two = format!("{STEP}{}", STEP.replace("\"a\"", "\"b\""));
    let err = load_err(&format!("{HEAD}deterministic = true\nruns = 5\n{two}"));
    assert!(err.contains("one run"), "{err}");
    let dir = tempfile::tempdir().unwrap();
    let ok = Scenario::load(&scenario_file(
        dir.path(),
        &format!("{HEAD}deterministic = true\nruns = 1\n{two}"),
    ))
    .unwrap();
    assert_eq!(ok.steps.len(), 2);

    let err = load_err(&format!(
        "{HEAD}deterministic = true\nruns = 1\nbogus = 1\n{STEP}"
    ));
    assert!(err.contains("bogus"), "{err}");
    let err = load_err(&format!(
        "{HEAD}deterministic = true\nruns = 1\n{STEP}extra = 1\n"
    ));
    assert!(err.contains("extra"), "{err}");
    let err = load_err(&format!("{HEAD}runs = 1\n{STEP}"));
    assert!(err.contains("deterministic"), "{err}");
    let err = load_err(&format!("{HEAD}deterministic = true\nruns = 0\n{STEP}"));
    assert!(err.contains("runs"), "{err}");
    let err = load_err(&format!("{HEAD}deterministic = true\nruns = 1\n"));
    assert!(err.contains("no step"), "{err}");
    let err = load_err(&format!(
        "{}deterministic = true\nruns = 1\n{STEP}",
        HEAD.replace("\"s\"", "\"..\"")
    ));
    assert!(err.contains("name"), "{err}");
    let err = load_err(&format!(
        "{}deterministic = true\nruns = 1\n{STEP}",
        HEAD.replace("\"s\"", "\"a b\"")
    ));
    assert!(err.contains("name"), "{err}");
    let err = load_err(&format!(
        "{HEAD}deterministic = true\nruns = 1\n{}",
        STEP.replace("web.json", "nope.json")
    ));
    assert!(err.contains("nope.json"), "{err}");
    let dir = tempfile::tempdir().unwrap();
    let file = scenario_file(dir.path(), "");
    std::fs::write(dir.path().join("jobs/web.json"), r#"{"ID": "web"}"#).unwrap();
    std::fs::write(
        &file,
        format!("{HEAD}deterministic = true\nruns = 1\n{STEP}"),
    )
    .unwrap();
    let err = format!("{:#}", Scenario::load(&file).unwrap_err());
    assert!(err.contains("Job.ID"), "{err}");
    assert!(
        format!(
            "{:#}",
            Scenario::load(&dir.path().join("missing.toml")).unwrap_err()
        )
        .contains("missing.toml")
    );
}

// ------------------------------------------------------------ stub upstream

const NODE: &str = "5c000001-0000-4000-8000-000000000001";
const FILLER_ALLOC: &str = "0f1e2d3c-4b5a-4968-8776-655443322110";
const WEB_ALLOC: &str = "bbbbbbbb-1111-4222-8333-444444444444";
const EVAL: &str = "aaaaaaaa-1111-4222-8333-444444444444";

/// A one-node cluster with a running `filler` job: `PUT /v1/jobs` places
/// one `web` allocation, the purge stops it and the system GC removes it
/// (unless `keeps_allocs`). Evaluations finish unless `stuck`; once `web`
/// is registered, its deployment is read `deploying` times as running,
/// then as successful.
#[derive(Default)]
struct Agent {
    stuck: bool,
    keeps_allocs: bool,
    deploying: RefCell<usize>,
    /// How many cluster-wide allocation lists still show `filler` pending.
    pending: RefCell<usize>,
    /// Registrations of `web` so far: the stored job's version follows.
    registered: RefCell<u64>,
    web: RefCell<bool>,
    config: RefCell<Value>,
    seen: RefCell<Vec<String>>,
}

impl Agent {
    fn answer(&self, method: &str, path: &str, body: Option<&[u8]>) -> (u16, Value) {
        let web = *self.web.borrow();
        let allocs = |job: &str| {
            let mut list = Vec::new();
            if job != "web" {
                let mut pending = self.pending.borrow_mut();
                let status = if job.is_empty() && *pending > 0 {
                    "pending"
                } else {
                    "running"
                };
                *pending = pending.saturating_sub(usize::from(job.is_empty()));
                list.push(
                    json!({"ID": FILLER_ALLOC, "Namespace": "default", "ClientStatus": status}),
                );
            }
            if web && job != "filler" {
                list.push(
                    json!({"ID": WEB_ALLOC, "Namespace": "default", "ClientStatus": "running"}),
                );
            }
            json!(list)
        };
        match (method, path) {
            ("GET", "/v1/agent/self") => {
                (200, json!({"config": {"Version": {"Version": "2.0.7"}}}))
            }
            ("GET", "/v1/operator/scheduler/configuration") => (
                200,
                json!({"SchedulerConfig": {"SchedulerAlgorithm": "spread", "MemoryOversubscriptionEnabled": true,
                    "PreemptionConfig": {"SystemSchedulerEnabled": true, "ServiceSchedulerEnabled": false}}}),
            ),
            ("PUT", "/v1/operator/scheduler/configuration") => {
                *self.config.borrow_mut() = serde_json::from_slice(body.unwrap()).unwrap();
                (200, json!({"Updated": true}))
            }
            ("GET", "/v1/evaluations?namespace=*") => (200, json!([{"Status": "complete"}])),
            ("GET", "/v1/allocations?namespace=*") => (200, allocs("")),
            ("GET", "/v1/job/web/allocations?namespace=default") => (200, allocs("web")),
            ("GET", "/v1/job/filler/allocations?namespace=default") => (200, allocs("filler")),
            ("GET", p) if p.starts_with("/v1/allocation/") => {
                let id = &p["/v1/allocation/".len()..p.find('?').unwrap()];
                (
                    200,
                    json!({"ID": id, "NodeID": NODE, "Full": true, "Job": {"ID": "j"}}),
                )
            }
            ("GET", "/v1/nodes") => (200, json!([{"ID": NODE}])),
            ("GET", p) if p == format!("/v1/node/{NODE}") => (
                200,
                json!({"ID": NODE, "Name": "sched-client1", "Full": true}),
            ),
            ("GET", "/v1/jobs?namespace=*") => {
                (200, json!([{"ID": "filler", "Namespace": "default"}]))
            }
            ("GET", "/v1/job/filler?namespace=default") => {
                (200, json!({"ID": "filler", "Full": true}))
            }
            ("GET", "/v1/job/web?namespace=default") => {
                let version = *self.registered.borrow() - 1;
                (
                    200,
                    json!({"ID": "web", "Stored": true, "Version": version}),
                )
            }
            ("GET", "/v1/job/web/deployments?namespace=default") => (200, self.deployments()),
            ("GET", "/v1/node/pools") => (200, json!([{"Name": "default"}])),
            ("PUT", "/v1/jobs") => {
                let job: Value = serde_json::from_slice(body.unwrap()).unwrap();
                if job["Job"]["ID"] == "web" {
                    *self.web.borrow_mut() = true;
                    *self.registered.borrow_mut() += 1;
                }
                (200, json!({"EvalID": EVAL}))
            }
            ("GET", p) if p == format!("/v1/evaluation/{EVAL}") => {
                let status = if self.stuck { "pending" } else { "complete" };
                (
                    200,
                    json!({"ID": EVAL, "Status": status, "Type": "service", "CreateTime": 1_766_300_200_100_000_000_u64}),
                )
            }
            ("DELETE", "/v1/job/web?purge=true&namespace=default") => {
                (200, json!({"EvalID": EVAL}))
            }
            ("PUT", "/v1/system/gc") => {
                if !self.keeps_allocs {
                    *self.web.borrow_mut() = false;
                }
                (200, Value::Null)
            }
            _ => (404, json!("no route")),
        }
    }

    /// The deployments of `web`: none before it is registered.
    fn deployments(&self) -> Value {
        if *self.registered.borrow() == 0 {
            return json!([]);
        }
        let mut deploying = self.deploying.borrow_mut();
        let status = if *deploying > 0 {
            "running"
        } else {
            "successful"
        };
        *deploying = deploying.saturating_sub(1);
        json!([{"ID": EVAL, "Status": status}])
    }

    fn seen(&self) -> Vec<String> {
        self.seen.borrow().clone()
    }
}

impl Transport for Agent {
    fn send(
        &self,
        method: &str,
        url: &str,
        _headers: &BTreeMap<String, String>,
        body: Option<&[u8]>,
    ) -> Result<Exchange> {
        let path = url.strip_prefix("http://agent").unwrap();
        self.seen.borrow_mut().push(format!("{method} {path}"));
        let (status, value) = self.answer(method, path, body);
        // The system GC answers with an empty body.
        let body = if value.is_null() {
            Vec::new()
        } else {
            value.to_string().into_bytes()
        };
        Ok(Exchange {
            status,
            headers: BTreeMap::new(),
            body,
        })
    }

    fn stream(&self, _: &str, _: &BTreeMap<String, String>, _: &StreamRead) -> Result<Exchange> {
        bail!("no streams")
    }

    fn pause(&self, _: Duration) {}
}

fn position(seen: &[String], call: &str) -> usize {
    seen.iter()
        .position(|s| s == call)
        .unwrap_or_else(|| panic!("no {call} in {seen:#?}"))
}

// req: SCH-004 (the pre-state, the stored job and the runs' allocations as full objects)
#[test]
fn the_capture_sequence_reads_full_objects() {
    let agent = Agent {
        pending: RefCell::new(1),
        ..Agent::default()
    };
    let scenario = Scenario::load(&data("scenarios/binpack.toml")).unwrap();
    let raw = record(&scenario, &Client::new("http://agent/", &agent)).unwrap();
    let seen = agent.seen();

    let put = position(&seen, "PUT /v1/operator/scheduler/configuration");
    assert!(
        put < position(&seen, "PUT /v1/jobs"),
        "configuration before setup"
    );
    assert_eq!(
        *agent.config.borrow(),
        json!({"SchedulerAlgorithm": "binpack", "MemoryOversubscriptionEnabled": true,
            "PreemptionConfig": {"SystemSchedulerEnabled": true, "ServiceSchedulerEnabled": true}}),
        "the scenario's keys merged into the cluster's, one level down too"
    );
    let step = &raw["steps"][0];
    let before = &step["before"];
    assert_eq!(
        before["nodes"],
        json!([{"ID": NODE, "Name": "sched-client1", "Full": true}])
    );
    assert_eq!(before["allocations"][0]["Full"], true);
    assert_eq!(
        before["allocations"].as_array().unwrap().len(),
        1,
        "web not yet registered"
    );
    assert_eq!(before["jobs"], json!([{"ID": "filler", "Full": true}]));
    assert_eq!(before["deployments"], json!([]));
    assert_eq!(
        before["scheduler_configuration"]["SchedulerAlgorithm"],
        "spread"
    );
    assert_eq!(before["node_pools"], json!([{"Name": "default"}]));
    assert_eq!(
        step["job"],
        json!({"ID": "web", "Stored": true, "Version": 0}),
        "read after the first registration"
    );
    assert_eq!(step["eval_type"], "service");
    assert_eq!(step["name"], "register");

    let runs = step["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    for run in runs {
        assert_eq!(run["evaluation"]["Status"], "complete");
        assert_eq!(
            run["allocations"],
            json!([{"ID": WEB_ALLOC, "NodeID": NODE, "Full": true, "Job": {"ID": "j"}}])
        );
    }
    let count = |call: &str| seen.iter().filter(|s| *s == call).count();
    assert_eq!(count("PUT /v1/jobs"), 3, "setup and two runs");
    assert_eq!(count("DELETE /v1/job/web?purge=true&namespace=default"), 2);
    assert_eq!(count("GET /v1/nodes"), 1, "one pre-state per step");
    assert_eq!(
        count("GET /v1/job/web?namespace=default"),
        1,
        "the stored job from the first run"
    );
    let settles = count("GET /v1/evaluations?namespace=*");
    assert_eq!(
        settles, 3,
        "twice for the pending allocation, once before run 2"
    );
    let second = seen.iter().rposition(|s| s == "PUT /v1/jobs").unwrap();
    let purge = position(&seen, "DELETE /v1/job/web?purge=true&namespace=default");
    assert!(
        seen[purge..second].contains(&"GET /v1/evaluations?namespace=*".to_owned()),
        "the cluster settles between runs"
    );

    assert_eq!(raw["scenario"], "binpack");
    assert_eq!(raw["deterministic"], true);
    assert_eq!(raw["runs"], 2);
    let provenance = &raw["provenance"];
    assert_eq!(provenance["binary"], "nomad 2.0.7");
    assert_eq!(provenance["jobs"], json!(["filler.json", "web.json"]));
    assert_eq!(provenance["source"], scenario.source);
    assert!(
        provenance["clients"][0]
            .as_str()
            .unwrap()
            .ends_with("sched-client.hcl")
    );
}

// req: SCH-004 (a step that registers the same job again follows without a purge)
#[test]
fn a_job_registered_again_is_purged_after_its_last_step() {
    let agent = Agent::default();
    let scenario = Scenario::load(&data("scenarios/update.toml")).unwrap();
    let raw = record(&scenario, &Client::new("http://agent", &agent)).unwrap();
    let seen = agent.seen();
    let purges: Vec<usize> = seen
        .iter()
        .enumerate()
        .filter(|(_, s)| s.starts_with("DELETE"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(purges.len(), 1, "{seen:#?}");
    let registers: Vec<usize> = seen
        .iter()
        .enumerate()
        .filter(|(_, s)| *s == "PUT /v1/jobs")
        .map(|(i, _)| i)
        .collect();
    assert!(purges[0] > registers[1]);
    let steps = raw["steps"].as_array().unwrap();
    assert_eq!(
        steps[1]["before"]["allocations"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        raw["provenance"]["jobs"],
        json!(["web.json", "web-v2.json"])
    );
}

// req: SCH-004 (the pre-state is read once the job's deployment no longer changes)
#[test]
fn a_step_waits_for_the_jobs_deployment() {
    let agent = Agent {
        deploying: RefCell::new(2),
        ..Agent::default()
    };
    let scenario = Scenario::load(&data("scenarios/update.toml")).unwrap();
    let raw = record(&scenario, &Client::new("http://agent", &agent)).unwrap();
    assert_eq!(raw["steps"][0]["before"]["deployments"], json!([]));
    assert_eq!(
        raw["steps"][1]["before"]["deployments"][0]["Status"],
        "successful"
    );
    let seen = agent.seen();
    let reads = seen
        .iter()
        .filter(|s| *s == "GET /v1/job/web/deployments?namespace=default")
        .count();
    assert_eq!(reads, 6, "settle 1, settle 2 three times, two pre-states");
}

// req: SCH-004 (an evaluation that never finishes aborts the recording)
#[test]
fn an_evaluation_that_never_finishes_aborts() {
    let agent = Agent {
        stuck: true,
        ..Agent::default()
    };
    let scenario = Scenario::load(&data("scenarios/update.toml")).unwrap();
    let err = format!(
        "{:#}",
        record(&scenario, &Client::new("http://agent", &agent)).unwrap_err()
    );
    assert!(err.contains(EVAL), "{err}");
    assert!(err.contains("pending"), "{err}");
}

// req: SCH-004 (a run that cannot restore the pre-state writes no recording)
#[test]
fn a_run_that_does_not_restore_aborts_without_output() {
    let agent = Agent {
        keeps_allocs: true,
        ..Agent::default()
    };
    let scenario = Scenario::load(&data("scenarios/binpack.toml")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let err = format!(
        "{:#}",
        record_to(&scenario, &Client::new("http://agent", &agent), dir.path()).unwrap_err()
    );
    assert!(err.contains("pre-state"), "{err}");
    assert!(!dir.path().join("binpack.json").exists());
    let seen = agent.seen();
    assert_eq!(
        seen.iter().filter(|s| *s == "PUT /v1/jobs").count(),
        2,
        "no second run"
    );

    let ok = Agent::default();
    let file = record_to(&scenario, &Client::new("http://agent", &ok), dir.path()).unwrap();
    assert_eq!(file, dir.path().join("binpack.json"));
    let rec: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    let id = &rec["steps"][0]["runs"][0]["allocations"][0]["ID"];
    assert!(id.as_str().unwrap().starts_with("<uuid:"), "{id}");
    assert!(std::fs::read_to_string(&file).unwrap().lines().count() > 1);
}

// req: SCH-004 (random recordings are compact: fixtures/sched/recorded stays under 5 MB)
#[test]
fn a_random_recording_is_written_compact() {
    let mut scenario = Scenario::load(&data("scenarios/binpack.toml")).unwrap();
    scenario.deterministic = false;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("new");
    let agent = Agent::default();
    let file = record_to(&scenario, &Client::new("http://agent", &agent), &out).unwrap();
    let text = std::fs::read_to_string(&file).unwrap();
    assert_eq!(text.lines().count(), 1);
    assert!(text.ends_with("}\n"));
    let rec: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(rec["deterministic"], false);
    std::fs::write(dir.path().join("file"), "").unwrap();
    let err = record_to(
        &scenario,
        &Client::new("http://agent", &agent),
        &dir.path().join("file"),
    );
    assert!(format!("{:#}", err.unwrap_err()).contains("creating"));
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir_all(out.join("binpack.json/x")).unwrap();
    let err = record_to(&scenario, &Client::new("http://agent", &agent), &out).unwrap_err();
    assert!(format!("{err:#}").contains("writing"), "{err:#}");
}

// req: SCH-004 (a failed call, an error answer or a body that is not JSON aborts with the call)
#[test]
fn a_failing_call_names_itself() {
    /// Answers every call with this status and body; status 0 fails the call.
    struct Broken(u16, &'static str);
    impl Transport for Broken {
        fn send(
            &self,
            _: &str,
            _: &str,
            _: &BTreeMap<String, String>,
            _: Option<&[u8]>,
        ) -> Result<Exchange> {
            if self.0 == 0 {
                bail!("connection refused");
            }
            Ok(Exchange {
                status: self.0,
                headers: BTreeMap::new(),
                body: self.1.as_bytes().to_vec(),
            })
        }
        fn stream(
            &self,
            _: &str,
            _: &BTreeMap<String, String>,
            _: &StreamRead,
        ) -> Result<Exchange> {
            bail!("no streams")
        }
    }
    let scenario = Scenario::load(&data("scenarios/update.toml")).unwrap();
    let err = format!(
        "{:#}",
        record(&scenario, &Client::new("http://a", &Broken(500, "boom"))).unwrap_err()
    );
    assert!(err.contains("GET /v1/agent/self: 500 boom"), "{err}");
    let err = format!(
        "{:#}",
        record(&scenario, &Client::new("http://a", &Broken(200, "{"))).unwrap_err()
    );
    assert!(err.contains("GET /v1/agent/self"), "{err}");
    let err = format!(
        "{:#}",
        record(&scenario, &Client::new("http://a", &Broken(0, ""))).unwrap_err()
    );
    assert!(
        err.contains("GET /v1/agent/self: connection refused"),
        "{err}"
    );
}
