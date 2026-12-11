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
