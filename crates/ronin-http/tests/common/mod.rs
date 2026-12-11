//! The state of the recorded `jobs` scenario at its reads, built from the
//! recorded objects (jobs HTTP API plan, Task 6), and the comparison of a
//! response with its recording.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    dead_code
)] // test-only

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::Request;
use axum::response::Response;
use http_body_util::BodyExt;
use ronin_http::{Api, router};
use ronin_state::StateStore;
use ronin_structs::{Allocation, Deployment, Evaluation, Job, JobSummary, Node};
use ronin_testkit::{FakeClock, SeededRng};
use serde_json::{Value, json};
use tower::ServiceExt;

/// Keys whose `<time>` is a Go `time.Time` (an RFC 3339 string); every
/// other `<time>` is Unix nanoseconds.
const TIME_STRINGS: &[&str] = &[
    "StartedAt",
    "FinishedAt",
    "LastRestart",
    "RequireProgressBy",
];
/// What a `time.Time` placeholder becomes.
pub const SOME_TIME: &str = "2026-01-01T00:00:00Z";

fn recording() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/recorded/jobs.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The recorded response of the step `name`.
pub fn recorded(name: &str) -> Value {
    recording()["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == name)
        .unwrap_or_else(|| panic!("no step {name}"))["response"]
        .clone()
}

/// The number of an `<index:N>` placeholder.
pub fn index_of(placeholder: &str) -> u64 {
    placeholder
        .strip_prefix("<index:")
        .and_then(|s| s.strip_suffix('>'))
        .unwrap()
        .parse()
        .unwrap()
}

/// `v` with its placeholders replaced: `<index:N>` by N, `<uuid:N>` by a
/// fixed UUID, `<time>` by 0 or [`SOME_TIME`].
pub fn concrete(v: &Value) -> Value {
    fn walk(v: &Value, key: &str) -> Value {
        match v {
            Value::Object(m) => {
                Value::Object(m.iter().map(|(k, x)| (k.clone(), walk(x, k))).collect())
            }
            Value::Array(a) => Value::Array(a.iter().map(|x| walk(x, key)).collect()),
            Value::String(s) if s == "<time>" => {
                if TIME_STRINGS.contains(&key) {
                    json!(SOME_TIME)
                } else {
                    json!(0)
                }
            }
            Value::String(s) if s.starts_with("<index:") => json!(index_of(s)),
            Value::String(s) if s.starts_with("<uuid:") => {
                let n: u64 = s[6..s.len() - 1].parse().unwrap();
                json!(format!("00000000-0000-0000-0000-{n:012}"))
            }
            other => other.clone(),
        }
    }
    walk(v, "")
}

fn decode<T: serde::de::DeserializeOwned>(v: &Value) -> T {
    serde_json::from_value(v.clone()).unwrap()
}

/// A write into a transaction.
type Write = Box<dyn FnOnce(&mut ronin_state::Txn<'_>)>;

/// The state at the recorded reads, every object committed at its own
/// `ModifyIndex`, so each table's index is the recorded one.
pub fn recorded_state() -> (Api, StateStore) {
    let body = |step: &str| concrete(&recorded(step)["body"]);
    let job: Job = decode(&body("read"));
    let versions: Vec<Job> = decode(&body("versions")["Versions"]);
    let summary: JobSummary = decode(&body("summary"));
    let eval: Evaluation = decode(&body("evaluations")[0]);
    let deployment: Deployment = decode(&body("deployment"));
    let stub = body("allocations-running")[0].clone();
    let mut alloc: Allocation = decode(&stub);
    alloc.job = Some(Box::new(job.clone()));
    let node = Node {
        id: stub["NodeID"].as_str().unwrap().into(),
        name: stub["NodeName"].as_str().unwrap().into(),
        status: "ready".into(),
        ..Default::default()
    };

    let mut writes: BTreeMap<u64, Vec<Write>> = BTreeMap::new();
    writes
        .entry(1)
        .or_default()
        .push(Box::new(move |t| t.upsert_node(node)));
    let at = job.modify_index;
    writes
        .entry(at)
        .or_default()
        .push(Box::new(move |t| t.upsert_job(job)));
    for v in versions {
        let at = v.modify_index;
        writes
            .entry(at)
            .or_default()
            .push(Box::new(move |t| t.upsert_job_version(v)));
    }
    let at = summary.modify_index;
    writes
        .entry(at)
        .or_default()
        .push(Box::new(move |t| t.upsert_job_summary(summary)));
    let at = eval.modify_index;
    writes
        .entry(at)
        .or_default()
        .push(Box::new(move |t| t.upsert_eval(eval)));
    let at = deployment.modify_index;
    writes
        .entry(at)
        .or_default()
        .push(Box::new(move |t| t.upsert_deployment(deployment)));
    let at = alloc.modify_index;
    writes
        .entry(at)
        .or_default()
        .push(Box::new(move |t| t.upsert_alloc(alloc)));

    let mut store = StateStore::new();
    for (index, list) in writes {
        let mut txn = store.txn(index).unwrap();
        for write in list {
            write(&mut txn);
        }
        txn.commit();
    }
    (api(&store), store)
}

/// An [`Api`] over `store`.
pub fn api(store: &StateStore) -> Api {
    Api {
        reader: store.reader(),
        region: "global".into(),
        clock: Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH)),
        rng: Arc::new(SeededRng::new(1)),
    }
}

/// `GET uri` against `api`.
pub async fn get(api: Api, uri: &str) -> Response {
    router(api)
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

/// The body of `r`.
pub async fn text(r: Response) -> String {
    String::from_utf8(r.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap()
}

/// Asserts that `r` answers as the recorded step `step`: status, the read
/// headers (the index as the recorded placeholder's number), and the body
/// with the placeholders replaced (or the text of an error).
pub async fn matches_recording(r: Response, step: &str) {
    let want = recorded(step);
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{step}: status"
    );
    let headers = want["headers"].as_object().unwrap();
    for name in ["content-type", "x-nomad-index", "x-nomad-knownleader"] {
        let got = r
            .headers()
            .get(name)
            .map(|v| v.to_str().unwrap().to_owned());
        let expected = headers.get(name).map(|v| {
            let v = v.as_str().unwrap();
            if name == "x-nomad-index" {
                index_of(v).to_string()
            } else {
                v.to_owned()
            }
        });
        assert_eq!(got, expected, "{step}: header {name}");
    }
    let body = text(r).await;
    if let Some(error) = want["body"].get("text") {
        assert_eq!(body, error.as_str().unwrap(), "{step}: text");
    } else {
        let got: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(got, concrete(&want["body"]), "{step}: body");
    }
}
