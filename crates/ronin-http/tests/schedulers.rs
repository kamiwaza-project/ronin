//! The scheduler worker routes: `GET /v1/agent/schedulers` and
//! `GET`/`PUT`/`POST /v1/agent/schedulers/config` (API-001…004; public
//! Agent API docs; recorded `system.toml`; the decode answers observed on
//! the 2.0.7 reference in `docs/protocol/http-api.md`; jobs HTTP API plan
//! Q122, Q123).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::{Arc, Mutex};

use axum::http::StatusCode;
use axum::response::Response;
use common::{json_of, recorded, send_raw, text};
use ronin_http::schedulers::max_schedulers;
use ronin_http::{AgentInfo, Api, NoSchedulers, SchedulerSettings, SchedulerWorker, Schedulers};
use ronin_server::worker::BoxFuture;
use ronin_server::{WorkerState, WorkerStatus};
use serde_json::{Value, json};

const STARTED: &str = "2026-12-18T20:59:25.819483354Z";

/// Scheduler workers that keep what they are given.
#[derive(Debug, Default)]
struct Fake {
    settings: Mutex<SchedulerSettings>,
    workers: Mutex<Vec<SchedulerWorker>>,
    configured: Mutex<Vec<SchedulerSettings>>,
}

impl Fake {
    fn configured(&self) -> Vec<SchedulerSettings> {
        self.configured.lock().unwrap().clone()
    }
}

impl Schedulers for Fake {
    fn workers(&self) -> BoxFuture<'_, Vec<SchedulerWorker>> {
        Box::pin(std::future::ready(self.workers.lock().unwrap().clone()))
    }

    fn config(&self) -> BoxFuture<'_, SchedulerSettings> {
        Box::pin(std::future::ready(self.settings.lock().unwrap().clone()))
    }

    fn configure(&self, s: SchedulerSettings) -> BoxFuture<'_, SchedulerSettings> {
        self.configured.lock().unwrap().push(s.clone());
        *self.settings.lock().unwrap() = s.clone();
        Box::pin(std::future::ready(s))
    }
}

/// Workers that keep two of every type, whatever they are asked.
#[derive(Debug)]
struct Keeps;

impl Schedulers for Keeps {
    fn workers(&self) -> BoxFuture<'_, Vec<SchedulerWorker>> {
        Box::pin(std::future::ready(Vec::new()))
    }

    fn config(&self) -> BoxFuture<'_, SchedulerSettings> {
        Box::pin(std::future::ready(SchedulerSettings {
            num_schedulers: 2,
            enabled_schedulers: names(&ALL),
        }))
    }

    fn configure(&self, _: SchedulerSettings) -> BoxFuture<'_, SchedulerSettings> {
        self.config()
    }
}

fn names(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

const ALL: [&str; 5] = ["service", "batch", "system", "sysbatch", "_core"];

/// An API over `fake` on the recording's node `nomad-reference`.
fn api(fake: &Arc<Fake>) -> Api {
    Api {
        schedulers: Arc::clone(fake) as Arc<dyn Schedulers>,
        agent: Arc::new(AgentInfo {
            node_name: "nomad-reference".into(),
            ..AgentInfo::default()
        }),
        ..common::api(&ronin_state::StateStore::new())
    }
}

/// A worker as the pool reports it, the `n`th UUID of the recording.
fn worker(n: u64, state: WorkerState, enabled: &[&str]) -> Option<SchedulerWorker> {
    SchedulerWorker::from_status(
        WorkerStatus {
            id: format!("{n:08x}-0000-0000-0000-000000000000"),
            state,
            started: STARTED.parse().unwrap(),
        },
        &names(enabled),
    )
}

async fn call(api: &Api, method: &str, uri: &str, body: &str) -> Response {
    send_raw(api.clone(), method, uri, body.as_bytes()).await
}

/// The `server_id` the reference answered on its host `nomad-reference`
/// in the region `global`. The value follows the shape
/// `"<node name>.<region>"` in `docs/protocol/http-api.md` (the
/// `GET /v1/agent/schedulers` entry); `fixtures/api/scenarios/system.toml`
/// notes the host `nomad-reference` and records the key as `<volatile>`.
const SERVER_ID: &str = "nomad-reference.global";

/// The recorded body of `step`, its `<uuid:N>` placeholders concrete, its
/// `<time>` placeholders [`STARTED`] and its volatile `server_id`
/// [`SERVER_ID`].
fn recorded_body(step: &str) -> Value {
    fn walk(v: &mut Value) {
        match v {
            Value::Object(m) => {
                if let Some(id) = m.get_mut("server_id") {
                    assert_eq!(id, "<volatile>", "server_id is volatile");
                    *id = Value::from(SERVER_ID);
                }
                m.values_mut().for_each(walk);
            }
            Value::Array(a) => a.iter_mut().for_each(walk),
            Value::String(s) if s == "<time>" => STARTED.clone_into(s),
            _ => {}
        }
    }
    let mut body = recorded("system", step)["body"].clone();
    walk(&mut body);
    common::concrete(&body)
}

/// Asserts a JSON 200 without index headers whose body is `want`.
async fn assert_json(r: Response, want: &Value, what: &str) {
    assert_eq!(r.status(), StatusCode::OK, "{what}");
    assert_eq!(r.headers()["content-type"], "application/json", "{what}");
    for h in [
        "x-nomad-index",
        "x-nomad-knownleader",
        "x-nomad-lastcontact",
    ] {
        assert!(r.headers().get(h).is_none(), "{what}: {h}");
    }
    assert_eq!(&json_of(r).await, want, "{what}");
}

/// Asserts a 400 with `want` as its text.
async fn assert_refused(r: Response, want: &str, what: &str) {
    assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{what}");
    assert_eq!(
        r.headers()["content-type"],
        "text/plain; charset=utf-8",
        "{what}"
    );
    assert_eq!(text(r).await, want, "{what}");
}

// req: API-002 (the worker list as recorded: keys, `started`, statuses,
// `server_id`, oldest first)
#[tokio::test]
async fn the_worker_list_as_recorded() {
    let fake = Arc::new(Fake::default());
    *fake.workers.lock().unwrap() = vec![
        worker(1, WorkerState::Paused, &ALL).unwrap(),
        worker(2, WorkerState::Dequeuing, &ALL).unwrap(),
    ];
    let api = api(&fake);
    let r = call(&api, "GET", "/v1/agent/schedulers", "").await;
    assert_json(r, &recorded_body("workers"), "workers").await;
    let r = call(&api, "GET", "/v1/agent/schedulers?pretty", "").await;
    let body = text(r).await;
    assert!(body.contains("\n    \"schedulers\": ["), "{body}");
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        recorded_body("workers-sorted")
    );

    // No workers: an empty list (observed, `docs/protocol/http-api.md`).
    fake.workers.lock().unwrap().clear();
    let r = call(&api, "GET", "/v1/agent/schedulers", "").await;
    let want = json!({"schedulers": [], "server_id": "nomad-reference.global"});
    assert_json(r, &want, "none").await;
}

// req: API-002 (`started` is RFC 3339 in UTC with its trailing zeros
// trimmed, as Go writes it; the statuses of Q122)
#[test]
fn worker_statuses_and_times() {
    let at = |t: &str| {
        let w = SchedulerWorker::from_status(
            WorkerStatus {
                id: "w".into(),
                state: WorkerState::Dequeuing,
                started: t.parse().unwrap(),
            },
            &[],
        )
        .unwrap();
        serde_json::to_value(&w).unwrap()["started"].clone()
    };
    assert_eq!(at(STARTED), STARTED);
    assert_eq!(
        at("2026-12-18T20:59:25.8194000Z"),
        "2026-12-18T20:59:25.8194Z"
    );
    assert_eq!(at("2026-12-18T20:59:25Z"), "2026-12-18T20:59:25Z");
    assert_eq!(at("2026-12-18T21:59:25+01:00"), "2026-12-18T20:59:25Z");

    let status = |state| worker(1, state, &["_core"]).map(|w| (w.status, w.workload_status));
    assert_eq!(status(WorkerState::Paused), Some(("Paused", "Paused")));
    assert_eq!(
        status(WorkerState::Dequeuing),
        Some(("Started", "WaitingToDequeue"))
    );
    assert_eq!(
        status(WorkerState::Scheduling),
        Some(("Started", "Scheduling"))
    );
    assert_eq!(status(WorkerState::Backoff), Some(("Started", "Backoff")));
    assert_eq!(status(WorkerState::Stopped), None);
    let w = worker(1, WorkerState::Paused, &["_core", "batch"]).unwrap();
    assert_eq!(w.enabled_schedulers, ["_core", "batch"]);
    assert_eq!(w.id, "00000001-0000-0000-0000-000000000000");
}

// req: API-002 (the configuration reads and writes as recorded: a write
// answers the configuration after it, as the read does)
#[tokio::test]
async fn the_config_reads_and_writes_as_recorded() {
    let fake = Arc::new(Fake::default());
    let api = api(&fake);
    let path = "/v1/agent/schedulers/config";
    let body = r#"{"num_schedulers":2,"enabled_schedulers":["service","batch","system","sysbatch","_core"]}"#;
    let r = call(&api, "POST", path, body).await;
    assert_json(r, &recorded_body("set-two"), "set-two").await;
    let two = SchedulerSettings {
        num_schedulers: 2,
        enabled_schedulers: names(&ALL),
    };
    assert_eq!(fake.configured(), [two]);
    let r = call(&api, "GET", path, "").await;
    assert_json(r, &recorded_body("config-two"), "config-two").await;

    // The answer is the configuration the workers report afterwards.
    let keeps = Api {
        schedulers: Arc::new(Keeps),
        ..api.clone()
    };
    let reordered = r#"{"num_schedulers":2,"enabled_schedulers":["_core","sysbatch","system","batch","service"]}"#;
    let r = call(&keeps, "PUT", path, reordered).await;
    assert_json(r, &recorded_body("same-names-reordered"), "reordered").await;

    // Observed on the 2.0.7 reference (`docs/protocol/http-api.md`): keys
    // match without case, a later key wins, a missing or null count is 0,
    // duplicates and unknown keys are kept and ignored.
    for (body, num, enabled) in [
        (
            r#"{"NUM_SCHEDULERS":2,"Enabled_Schedulers":["service","_core"]}"#,
            2,
            vec!["service", "_core"],
        ),
        (
            r#"{"num_schedulers":2,"enabled_schedulers":["_core"],"num_schedulers":3}"#,
            3,
            vec!["_core"],
        ),
        (
            r#"{"enabled_schedulers":["service","_core"]}"#,
            0,
            vec!["service", "_core"],
        ),
        (
            r#"{"num_schedulers":null,"enabled_schedulers":["service","_core"]}"#,
            0,
            vec!["service", "_core"],
        ),
        // Provisional (Q122, encoding/json docs): a later `null` count has
        // no effect.
        (
            r#"{"num_schedulers":1,"num_schedulers":null,"enabled_schedulers":["_core"]}"#,
            1,
            vec!["_core"],
        ),
        (
            r#"{"num_schedulers":0,"enabled_schedulers":["_core","_core"],"other":1}"#,
            0,
            vec!["_core", "_core"],
        ),
    ] {
        let r = call(&api, "PUT", path, body).await;
        let want = json!({
            "enabled_schedulers": enabled,
            "num_schedulers": num,
            "server_id": "nomad-reference.global",
        });
        assert_json(r, &want, body).await;
    }
}

// req: API-003 (every refusal as recorded and observed: 400 `Invalid
// request`, with Go's decoder text where it failed to decode)
#[tokio::test]
async fn config_refusals_are_invalid_request() {
    let fake = Arc::new(Fake::default());
    let api = api(&fake);
    let path = "/v1/agent/schedulers/config";
    for step in [
        "no-core",
        "negative",
        "too-many",
        "bogus-name",
        "wrong-case",
        "empty-object",
        "missing-names",
        "camel-case",
        "string-count",
        "not-json",
        "empty-body",
    ] {
        let recording = common::recording("system");
        let request = &recording["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == step)
            .unwrap()["request"];
        let body = match &request["body"] {
            Value::Null => String::new(),
            Value::Object(m) if m.contains_key("text") => m["text"].as_str().unwrap().to_owned(),
            other => other.to_string(),
        };
        let want = recorded("system", step);
        let r = call(&api, "PUT", path, &body).await;
        assert_refused(r, want["body"]["raw"].as_str().unwrap(), step).await;
    }
    let go_value = |kind: &str| {
        format!(
            "Invalid request: json: cannot unmarshal {kind} into Go value of type \
             api.AgentSchedulerWorkerConfigRequest"
        )
    };
    let field = |kind: &str, field: &str, go_type: &str| {
        format!(
            "Invalid request: json: cannot unmarshal {kind} into Go struct field .{field} of type {go_type}"
        )
    };
    // Observed on the 2.0.7 reference (`docs/protocol/http-api.md`).
    for (body, want) in [
        ("[]", go_value("array")),
        (r#""x""#, go_value("string")),
        ("1", go_value("number")),
        ("true", go_value("bool")),
        ("null", "Invalid request".to_owned()),
        (
            r#"{"num_schedulers":2.5,"enabled_schedulers":["_core"]}"#,
            field("number 2.5", "num_schedulers", "int"),
        ),
        (
            r#"{"num_schedulers":true,"enabled_schedulers":["_core"]}"#,
            field("bool", "num_schedulers", "int"),
        ),
        (
            r#"{"num_schedulers":99999999999999999999,"enabled_schedulers":["_core"]}"#,
            field("number 99999999999999999999", "num_schedulers", "int"),
        ),
        (
            r#"{"num_schedulers":2,"enabled_schedulers":"_core"}"#,
            field("string", "enabled_schedulers", "[]string"),
        ),
        (
            r#"{"num_schedulers":2,"enabled_schedulers":[1,"_core"]}"#,
            "Invalid request: json: cannot unmarshal number into .enabled_schedulers.0 of type string"
                .to_owned(),
        ),
        // Provisional (Q122, by analogy): another kind at another index.
        (
            r#"{"num_schedulers":2,"enabled_schedulers":["_core",{}]}"#,
            "Invalid request: json: cannot unmarshal object into .enabled_schedulers.1 of type string"
                .to_owned(),
        ),
        (
            r#"{"num_schedulers":2,"enabled_schedulers":[null,"_core"]}"#,
            "Invalid request".to_owned(),
        ),
        // Provisional (Q122, encoding/json docs): a later `null` list
        // empties it, so `_core` is missing.
        (
            r#"{"num_schedulers":2,"enabled_schedulers":["_core"],"enabled_schedulers":null}"#,
            "Invalid request".to_owned(),
        ),
    ] {
        let r = call(&api, "PUT", path, body).await;
        assert_refused(r, &want, body).await;
    }
    assert_eq!(fake.configured(), []);
}

// req: API-003 (a count above the CPUs is refused, Q122); API-001 (the
// methods the routes refuse, as recorded)
#[tokio::test]
async fn a_count_above_the_cpus_is_refused() {
    let fake = Arc::new(Fake::default());
    let api = api(&fake);
    let path = "/v1/agent/schedulers/config";
    let cpus = std::thread::available_parallelism().unwrap().get();
    assert_eq!(max_schedulers(), cpus);
    let body = |n: usize| format!(r#"{{"num_schedulers":{n},"enabled_schedulers":["_core"]}}"#);
    let r = call(&api, "PUT", path, &body(cpus + 1)).await;
    assert_refused(r, "Invalid request", "cpus + 1").await;
    assert_eq!(fake.configured(), []);
    let r = call(&api, "PUT", path, &body(cpus)).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(fake.configured()[0].num_schedulers, cpus);

    for (method, uri, step) in [
        ("DELETE", path, "delete-config"),
        ("POST", "/v1/agent/schedulers", "post-list"),
        ("HEAD", "/v1/agent/schedulers", "head-list"),
    ] {
        let want = recorded("system", step);
        let r = call(&api, method, uri, "").await;
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED, "{step}");
        assert_eq!(
            text(r).await,
            want["body"]["raw"].as_str().unwrap(),
            "{step}"
        );
    }
}

// req: API-002 (an agent without scheduler workers: none listed, `{0, []}`,
// and a write changes nothing)
#[tokio::test]
async fn without_workers_nothing_is_listed() {
    let api = Api {
        schedulers: Arc::new(NoSchedulers),
        ..common::api(&ronin_state::StateStore::new())
    };
    let r = call(&api, "GET", "/v1/agent/schedulers", "").await;
    let want = json!({"schedulers": [], "server_id": "ronin.global"});
    assert_json(r, &want, "list").await;
    let none = json!({"enabled_schedulers": [], "num_schedulers": 0, "server_id": "ronin.global"});
    let path = "/v1/agent/schedulers/config";
    let r = call(&api, "GET", path, "").await;
    assert_json(r, &none, "config").await;
    let r = call(
        &api,
        "PUT",
        path,
        r#"{"num_schedulers":1,"enabled_schedulers":["_core"]}"#,
    )
    .await;
    assert_json(r, &none, "configure").await;
}
