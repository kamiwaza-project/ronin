//! Node eligibility (API-001…003; recorded scenario `nodes`; jobs HTTP API
//! plan Q27, Task 24).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use common::{json_of, recorded, send, text, writable_api};
use ronin_http::Api;
use ronin_server::commit::Write;
use ronin_server::log::{LocalLog, Log};
use ronin_structs::Node;
use serde_json::{Value, json};

async fn with_node() -> (Api, Arc<LocalLog>) {
    let (api, log) = writable_api();
    log.write(Write::UpsertNode(Box::new(Node {
        id: "n1".into(),
        scheduling_eligibility: "eligible".into(),
        ..Default::default()
    })))
    .await
    .unwrap();
    (api, log)
}

fn body(value: &str) -> Value {
    json!({"Eligibility": value, "NodeID": "n1"})
}

// req: API-002 (the recorded eligibility answers: zeros, no evaluations,
// the write's index)
#[tokio::test]
async fn the_recorded_eligibility_answers() {
    let (api, _log) = with_node().await;
    for (step, method, index) in [("ineligible", "POST", 2), ("eligible", "PUT", 3)] {
        let want = recorded("nodes", step);
        let r = send(api.clone(), method, "/v1/node/n1/eligibility", &body(step)).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(
            r.headers()["content-type"],
            want["headers"]["content-type"].as_str().unwrap()
        );
        assert_eq!(r.headers()["x-nomad-index"], index.to_string().as_str());
        assert!(r.headers().get("x-nomad-knownleader").is_none());
        let mut expected = want["body"].clone();
        expected["Index"] = json!(index);
        assert_eq!(json_of(r).await, expected);
    }
}

// req: API-003 (the recorded invalid eligibility)
#[tokio::test]
async fn the_recorded_invalid_eligibility() {
    let (api, log) = with_node().await;
    let want = recorded("nodes", "eligibility-invalid");
    let r = send(api, "POST", "/v1/node/n1/eligibility", &body("maybe")).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        r.headers()["content-type"],
        want["headers"]["content-type"].as_str().unwrap()
    );
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    assert_eq!(log.reader().snapshot().index(), 1, "nothing written");
}

// req: API-002 (the eligibility is written and read back as recorded)
#[tokio::test]
async fn eligibility_is_written() {
    let (api, log) = with_node().await;
    send(
        api.clone(),
        "POST",
        "/v1/node/n1/eligibility",
        &body("ineligible"),
    )
    .await;
    let node = json_of(send(api, "GET", "/v1/node/n1", &Value::Null).await).await;
    let want = &recorded("nodes", "read-ineligible")["body"];
    assert_eq!(node["SchedulingEligibility"], want["SchedulingEligibility"]);
    assert_eq!(log.reader().snapshot().node("n1").unwrap().modify_index, 2);
}

// req: API-003 (a missing node is the recorded 404; a malformed body is a
// 400)
#[tokio::test]
async fn missing_nodes_are_404() {
    let (api, log) = with_node().await;
    let want = recorded("nodes", "read-missing");
    let r = send(
        api.clone(),
        "POST",
        "/v1/node/nope/eligibility",
        &body("eligible"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-index"], "1");
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    let r = send(api, "POST", "/v1/node/n1/eligibility", &json!([1])).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(log.reader().snapshot().index(), 1);
}
