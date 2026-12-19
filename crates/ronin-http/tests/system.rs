//! The system routes: forced garbage collection and summary reconcile
//! (API-001, API-004; public System API docs; recorded `system.toml`;
//! jobs HTTP API plan Q126, Q127).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use common::{json_of, leading_api, send, text, writable_api};
use ronin_http::Api;
use ronin_server::Leader;
use ronin_server::commit::{Write, writes_of};
use ronin_server::log::Log;
use serde_json::{Value, json};

/// A register body for the batch job `gcj`.
fn batch() -> Value {
    json!({"Job": {
        "ID": "gcj", "Name": "gcj", "Type": "batch", "Datacenters": ["*"],
        "TaskGroups": [{
            "Name": "g", "Count": 2,
            "Tasks": [{
                "Name": "t", "Driver": "raw_exec",
                "Config": {"command": "/bin/true"}
            }]
        }]
    }})
}

/// `method uri` without a body.
async fn call(api: &Api, method: &str, uri: &str) -> Response {
    common::send_raw(api.clone(), method, uri, b"").await
}

/// Asserts the recorded empty answer: 200, no body, no `Content-Type`,
/// no index headers.
async fn assert_empty_200(r: Response) {
    assert_eq!(r.status(), StatusCode::OK);
    for header in [
        CONTENT_TYPE.as_str(),
        "x-nomad-index",
        "x-nomad-knownleader",
        "x-nomad-lastcontact",
    ] {
        assert!(r.headers().get(header).is_none(), "{header}");
    }
    assert_eq!(text(r).await, "");
}

// req: API-001 (`PUT /v1/system/gc` answers at once with an empty 200;
// the stopped job is gone once the leader's outbox is written, Q126)
#[tokio::test]
async fn gc_answers_an_empty_200() {
    let (api, log, _clock) = leading_api();
    let registered = json_of(send(api.clone(), "PUT", "/v1/jobs", &batch()).await).await;
    let stopped = json_of(call(&api, "DELETE", "/v1/job/gcj").await).await;
    // Both evaluations end, so the stopped job is dead.
    let s = log.reader().snapshot();
    let ended = [&registered, &stopped]
        .iter()
        .map(|r| {
            let e = s.eval(r["EvalID"].as_str().unwrap()).unwrap();
            std::sync::Arc::new(ronin_structs::Evaluation {
                status: "complete".into(),
                ..e.as_ref().clone()
            })
        })
        .collect();
    log.write(Write::Evaluations(ended)).await.unwrap();
    assert_eq!(
        log.reader()
            .snapshot()
            .job("default", "gcj")
            .unwrap()
            .status,
        "dead"
    );
    assert_empty_200(call(&api, "PUT", "/v1/system/gc").await).await;
    assert!(
        log.reader().snapshot().job("default", "gcj").is_some(),
        "the deletes go through the outbox"
    );
    let leader = api.leader.as_ref().unwrap();
    let outbox = leader.with(Leader::take_outbox);
    for write in writes_of(outbox, api.ids.as_ref()) {
        log.write(write).await.unwrap();
    }
    let s = log.reader().snapshot();
    assert!(s.job("default", "gcj").is_none());
    assert!(s.job_summary("default", "gcj").is_none());
    assert_eq!(s.evals().count(), 0);
}

// req: API-003 (a forced collection without a leader is the 500 `No
// cluster leader`, Q126)
#[tokio::test]
async fn gc_without_a_leader_is_500() {
    let (plain, _log) = writable_api();
    let (leading, _log, _clock) = leading_api();
    leading.leader.as_ref().unwrap().with(Leader::revoke);
    for api in [plain, leading] {
        let r = call(&api, "PUT", "/v1/system/gc").await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text(r).await, "No cluster leader");
    }
}

// req: API-001 (`PUT /v1/system/reconcile/summaries` rewrites every
// summary and answers an empty 200, Q127)
#[tokio::test]
async fn reconcile_answers_an_empty_200() {
    let (api, log) = writable_api();
    let registered = json_of(send(api.clone(), "PUT", "/v1/jobs", &batch()).await).await;
    let before = json_of(call(&api, "GET", "/v1/job/gcj/summary").await).await;
    assert!(before["Children"].is_object());
    assert_empty_200(call(&api, "PUT", "/v1/system/reconcile/summaries").await).await;
    let index = log.reader().snapshot().index();
    assert!(index > registered["Index"].as_u64().unwrap());
    let after = json_of(call(&api, "GET", "/v1/job/gcj/summary").await).await;
    assert_eq!(after["ModifyIndex"], json!(index));
    assert_eq!(after["Children"], Value::Null);
    assert_eq!(after["Summary"], before["Summary"]);
    // A log that takes no writes refuses it: a 500 with its reason.
    log.halt("stopping");
    let r = call(&api, "PUT", "/v1/system/reconcile/summaries").await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, "the log halted: stopping");
}

// req: API-001 (the system routes take `PUT` only: the rest is the 405
// `Invalid method`, recorded)
#[tokio::test]
async fn system_routes_refuse_other_methods() {
    let (api, _log) = writable_api();
    for (method, uri) in [
        ("GET", "/v1/system/gc"),
        ("POST", "/v1/system/gc"),
        ("DELETE", "/v1/system/gc"),
        ("GET", "/v1/system/reconcile/summaries"),
    ] {
        let r = call(&api, method, uri).await;
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED, "{method} {uri}");
        assert_eq!(text(r).await, "Invalid method", "{method} {uri}");
    }
}
