//! The bound on a write's answer (raft liveness plan Q4). What a lost write
//! still does is tested with its routes (`deployments.rs`, `node_writes.rs`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test-only

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use common::{NoMajority, SOME_ADDR, api, hold, send, soon, text, writable_api};
use ronin_http::bounded::ERR_LEADERSHIP_LOST;
use ronin_http::{ClusterStatus, RaftServer};
use ronin_server::worker::BoxFuture;
use ronin_state::StateStore;
use serde_json::{Value, json};

/// A cluster whose majority is lost at the next poll.
#[derive(Debug)]
struct AboutToLose;

impl ClusterStatus for AboutToLose {
    fn leader(&self) -> String {
        SOME_ADDR.into()
    }

    fn peers(&self) -> Vec<String> {
        Vec::new()
    }

    fn servers(&self) -> Vec<RaftServer> {
        Vec::new()
    }

    fn majority_lost(&self) -> BoxFuture<'_, ()> {
        Box::pin(tokio::task::yield_now())
    }
}

/// A log whose writes panic.
#[derive(Debug)]
struct Panics;

impl ronin_server::log::Log for Panics {
    fn write(
        &self,
        _: ronin_server::commit::Write,
    ) -> BoxFuture<'_, Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>>
    {
        panic!("as a handler with a bug does")
    }

    fn reader(&self) -> ronin_state::StateReader {
        StateStore::new().reader()
    }
}

// req: API-003, RFT-002 (raft liveness Q4: a majority lost while the answer
// is ready does not take it away)
#[tokio::test]
async fn an_answer_that_is_ready_wins() {
    let (mut api, _log) = writable_api();
    api.cluster = Arc::new(AboutToLose);
    let r = send(api.clone(), "PUT", "/v1/namespace", &json!({"Name": "n"})).await;
    assert_eq!(r.status(), StatusCode::OK);
    // One that is not ready loses.
    let (_, log) = writable_api();
    let _held = hold(&mut api, &log);
    let r = soon(send(api, "PUT", "/v1/namespace", &json!({"Name": "n"}))).await;
    assert_eq!(text(r).await, ERR_LEADERSHIP_LOST);
}

// req: API-003 (raft liveness Q4: a handler that panicked is a 500)
#[tokio::test]
async fn a_handler_that_panicked_is_a_500() {
    let mut api = api(&StateStore::new());
    api.log = Arc::new(Panics);
    let r = send(api, "PUT", "/v1/namespace", &json!({"Name": "n"})).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

// req: API-003, API-004 (raft liveness Q4: the 500s of a variable write carry
// both `Vary` values, as every variables answer does)
#[tokio::test]
async fn a_variable_write_keeps_its_vary() {
    let mut lost = api(&StateStore::new());
    lost.cluster = Arc::new(NoMajority);
    let mut panics = api(&StateStore::new());
    panics.log = Arc::new(Panics);
    for (api, want) in [(lost, ERR_LEADERSHIP_LOST), (panics, "")] {
        for (method, body) in [
            ("PUT", json!({"Path": "p", "Items": {"a": "b"}})),
            ("DELETE", Value::Null),
        ] {
            let r = send(api.clone(), method, "/v1/var/p", &body).await;
            assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let vary: Vec<_> = r.headers().get_all("vary").iter().collect();
            assert_eq!(vary, ["Accept-Encoding", "Origin"], "{method} {want}");
            assert!(text(r).await.contains(want), "{method} {want}");
        }
    }
}

// req: API-003, RFT-004 (raft liveness Q4: reads, the paths each server
// answers itself, and the membership changes, which bound themselves, are not
// bounded)
#[tokio::test]
async fn only_writes_of_the_log_are_bounded() {
    let mut api = api(&StateStore::new());
    api.cluster = Arc::new(NoMajority);
    for (method, path) in [
        ("GET", "/v1/jobs"),
        ("HEAD", "/v1/jobs"),
        ("PUT", "/v1/agent/join?address=x"),
        ("DELETE", "/v1/operator/raft/peer?id=x"),
        ("PUT", "/v1/operator/raft/transfer-leadership?id=x"),
    ] {
        let r = send(api.clone(), method, path, &Value::Null).await;
        assert_ne!(text(r).await, ERR_LEADERSHIP_LOST, "{method} {path}");
    }
    let r = send(api, "DELETE", "/v1/job/x", &Value::Null).await;
    assert_eq!(text(r).await, ERR_LEADERSHIP_LOST);
}
