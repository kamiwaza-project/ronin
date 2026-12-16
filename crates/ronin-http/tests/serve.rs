//! Serving the API on a listener (spec 03 ARC-3; jobs HTTP API plan
//! Task 14).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use ronin_http::{StaticCluster, serve};
use ronin_state::StateStore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

fn api() -> ronin_http::Api {
    let store = StateStore::new();
    ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            leader: "127.0.0.1:4647".into(),
            peers: vec![],
            ..Default::default()
        }),
        ..common::api(&store)
    }
}

/// The raw HTTP/1.1 response to `GET path`.
async fn raw_get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

// req: API-001 (the routes are served on a listener)
#[tokio::test]
async fn serves_the_routes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, api(), async {
        stopped.await.ok();
    }));
    let response = raw_get(addr, "/v1/status/leader").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("\"127.0.0.1:4647\""), "{response}");
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

// req: API-001 (shutdown ends the server; no new connection is served)
#[tokio::test]
async fn stops_on_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, api(), async {
        stopped.await.ok();
    }));
    assert!(raw_get(addr, "/v1/jobs").await.starts_with("HTTP/1.1 200"));
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "the listener is closed"
    );
}

// req: API-001 (a request in flight when shutdown comes still completes)
#[tokio::test]
async fn shutdown_lets_requests_in_flight_finish() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, api(), async {
        stopped.await.ok();
    }));
    let body = r#"{"Job": {"ID": "x", "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}]}}"#;
    let (head, tail) = body.split_at(10);
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(
        format!(
            "POST /v1/job/x/plan HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{head}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    // Let the server start reading the request, then shut down mid-body.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    stop.send(()).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    // serve waits for the request: an agent that returned here would exit
    // and cut it off.
    assert!(
        !server.is_finished(),
        "serve returned with a request in flight"
    );
    s.write_all(tail.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 200"), "{out}");
    let done = tokio::time::timeout(std::time::Duration::from_secs(5), server).await;
    done.expect("serve returns after the drain")
        .unwrap()
        .unwrap();
}
