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
            ..Default::default()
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

// req: API-004 (reads say whether a leader is known)
#[tokio::test]
async fn reads_say_whether_a_leader_is_known() {
    for (leader, known) in [(SOME_ADDR, "true"), ("", "false")] {
        for uri in ["/v1/jobs", "/v1/job/nope", "/v1/evaluations/count"] {
            let r = get(api(leader, &[]), uri).await;
            assert_eq!(r.headers()["x-nomad-knownleader"], known, "{uri}");
            if uri.ends_with("count") {
                let body: serde_json::Value = serde_json::from_str(&text(r).await).unwrap();
                assert_eq!(body["KnownLeader"].to_string(), known);
            }
        }
    }
}

// req: API-004, BQ-2 (a table nothing wrote to reads index 0, as the
// reference does: followups.toml step empty-jobs; plan Q61)
#[tokio::test]
async fn an_empty_table_answers_index_0() {
    let want = common::recorded("followups", "empty-jobs");
    assert_eq!(want["headers"]["x-nomad-index"], "0");
    for uri in ["/v1/jobs", "/v1/job/nope", "/v1/allocations"] {
        let r = get(api(SOME_ADDR, &[]), uri).await;
        assert_eq!(r.headers()["x-nomad-index"], "0", "{uri}");
    }
}

// req: API-009 (the status routes report the cluster's own addresses)
#[tokio::test]
async fn status_reports_the_clusters_addresses() {
    let r = get(
        api("10.0.0.9:4647", &["10.0.0.9:4647", "10.0.0.8:4647"]),
        "/v1/status/leader",
    )
    .await;
    assert_eq!(text(r).await, "\"10.0.0.9:4647\"");
    let r = get(
        api("10.0.0.9:4647", &["10.0.0.9:4647", "10.0.0.8:4647"]),
        "/v1/status/peers",
    )
    .await;
    assert_eq!(text(r).await, r#"["10.0.0.9:4647","10.0.0.8:4647"]"#);
}
