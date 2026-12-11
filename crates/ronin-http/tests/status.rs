//! The status reads (API-009; recorded scenario `example-status.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use common::{SOME_ADDR, get, matches_recording, text};
use ronin_http::StaticCluster;
use ronin_state::StateStore;

fn api(leader: &str, peers: &[&str]) -> ronin_http::Api {
    let store = StateStore::new();
    ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            leader: leader.to_owned(),
            peers: peers.iter().map(|p| (*p).to_owned()).collect(),
        }),
        ..common::api(&store)
    }
}

// req: API-009 (the recorded leader)
#[tokio::test]
async fn the_recorded_leader() {
    let r = get(api(SOME_ADDR, &[SOME_ADDR]), "/v1/status/leader").await;
    matches_recording(r, "example-status", "leader").await;
}

// req: API-009 (the recorded peers)
#[tokio::test]
async fn the_recorded_peers() {
    let r = get(api(SOME_ADDR, &[SOME_ADDR]), "/v1/status/peers").await;
    matches_recording(r, "example-status", "peers").await;
}

// req: API-009 (no leader is an empty string, not an error)
#[tokio::test]
async fn no_leader_is_an_empty_string() {
    let r = get(api("", &[]), "/v1/status/leader").await;
    assert_eq!(r.status(), axum::http::StatusCode::OK);
    assert_eq!(text(r).await, "\"\"");
    let r = get(api("", &[]), "/v1/status/peers").await;
    assert_eq!(text(r).await, "[]");
}
