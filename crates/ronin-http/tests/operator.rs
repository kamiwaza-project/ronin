//! The scheduler configuration routes (API-009; recorded scenario
//! `operator.toml`; jobs HTTP API plan H15, Q93–Q96).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use common::{concrete, get, index_of, recorded, text};
use ronin_state::StateStore;
use ronin_structs::SchedulerConfiguration;
use serde_json::Value;

const SCENARIO: &str = "operator";

/// Asserts that `r` answers as `step`: status, content type, index and
/// known-leader headers (absent where the recording has none), and the
/// body (raw text, or JSON with the placeholders filled).
async fn as_recorded(r: Response, step: &str) {
    let want = recorded(SCENARIO, step);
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
            if v.starts_with("<index:") {
                index_of(v).to_string()
            } else {
                v.to_owned()
            }
        });
        assert_eq!(got, expected, "{step}: header {name}");
    }
    let body = text(r).await;
    if let Some(raw) = want["body"].get("raw") {
        assert_eq!(body, raw.as_str().unwrap(), "{step}: raw body");
    } else {
        let got: Value =
            serde_json::from_str(&body).unwrap_or_else(|e| panic!("{step}: {e}: {body:?}"));
        assert_eq!(got, concrete(&want["body"]), "{step}: body");
    }
}

/// A store as a dev agent starts.
fn builtins() -> StateStore {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    store
}

// req: API-009 (a fresh agent's scheduler configuration as recorded, at
// index 1; plan Q93, Q94)
#[tokio::test]
async fn the_fresh_scheduler_config_as_recorded() {
    let store = builtins();
    let r = get(common::api(&store), "/v1/operator/scheduler/configuration").await;
    as_recorded(r, "fresh").await;
}

// req: API-009, BQ-1 (the read blocks on the configuration; plan Q94)
#[tokio::test]
async fn scheduler_config_reads_block() {
    let mut store = builtins();
    let api = common::api(&store);
    let waiting = tokio::spawn(get(
        api,
        "/v1/operator/scheduler/configuration?index=1&wait=5s",
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished());
    let mut txn = store.txn(2).unwrap();
    txn.set_scheduler_config(SchedulerConfiguration {
        scheduler_algorithm: "spread".into(),
        create_index: 1,
        modify_index: 2,
        ..Default::default()
    });
    txn.commit();
    let r = waiting.await.unwrap();
    assert_eq!(r.headers()["x-nomad-index"], "2");
    let body: Value = serde_json::from_str(&text(r).await).unwrap();
    assert_eq!(body["SchedulerConfig"]["SchedulerAlgorithm"], "spread");
}

// req: API-009 (a store without a configuration answers 404, plan Q94)
#[tokio::test]
async fn no_scheduler_config_is_not_found() {
    let r = get(
        common::api(&StateStore::new()),
        "/v1/operator/scheduler/configuration",
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(text(r).await, "scheduler config not found");
}
