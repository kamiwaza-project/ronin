//! The snapshot routes (recorded scenario `snapshot.toml`; jobs HTTP API
//! plan H16, Q99–Q101, Q106).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::io::Read as _;

use axum::body::Body;
use axum::http::Request;
use base64::Engine as _;
use ronin_fsm::archive::read_archive;
use serde_json::{Value, json};
use sha2::Digest as _;
use tower::ServiceExt as _;

const SNAPSHOT: &str = "/v1/operator/snapshot";

/// The shape the recorder gives an archive (xtask `summarise_archive`).
fn summary(bytes: &[u8], digest: Option<&str>) -> Value {
    let mut files = Vec::new();
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(bytes));
    let mut meta = None;
    for entry in tar.entries().unwrap() {
        let mut entry = entry.unwrap();
        let name = entry.path().unwrap().to_string_lossy().into_owned();
        let mut data = Vec::new();
        entry.read_to_end(&mut data).unwrap();
        if name == "meta.json" {
            meta = Some(serde_json::from_slice::<serde_json::Map<String, Value>>(&data).unwrap());
        }
        files.push(name);
    }
    let meta = meta.unwrap();
    let want_digest = format!(
        "sha-256={}",
        base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(bytes))
    );
    json!({"archive": {
        "files": files,
        "meta_keys": meta.keys().collect::<Vec<_>>(),
        "version": meta["Version"],
        "sums_ok": read_archive(bytes).is_ok(),
        "digest_ok": digest == Some(want_digest.as_str()),
    }})
}

// req: SNAP-002, API-009 (a save answers the archive with its type and
// digest, no index headers, its shape as recorded; plan Q100)
#[tokio::test]
async fn the_save_route_as_recorded() {
    let (api, _log) = common::writable_api_with_pools();
    for (step, uri) in [
        ("save", SNAPSHOT.to_owned()),
        ("save-stale", format!("{SNAPSHOT}?stale")),
    ] {
        let r = common::get(api.clone(), &uri).await;
        let want = common::recorded("snapshot", step);
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers()["content-type"], "application/x-gzip");
        assert!(r.headers().get("x-nomad-index").is_none());
        assert!(r.headers().get("x-nomad-knownleader").is_none());
        let digest = r.headers()["digest"].to_str().unwrap().to_owned();
        let bytes = common::bytes(r).await;
        assert_eq!(summary(&bytes, Some(&digest)), want["body"], "{step}");
        let archive = read_archive(bytes.as_slice()).unwrap();
        assert_eq!(archive.meta.term, 1);
        assert_eq!(archive.meta.index, 1);
        assert_eq!(archive.meta.configuration_index, 1);
    }
    // DELETE is the 405 `Invalid method` (recorded `save-delete`).
    let r = common::send_raw(api, "DELETE", SNAPSHOT, b"").await;
    assert_eq!(r.status(), 405);
    assert_eq!(common::text(r).await, "Invalid method");
}

// req: API-008, SNAP-002 (a gzipped save is the archive gzipped again,
// without a content type, its digest the inner archive's; plan Q100)
#[tokio::test]
async fn a_gzipped_save_keeps_the_inner_digest() {
    let (api, _log) = common::writable_api_with_pools();
    let r = ronin_http::router(api)
        .oneshot(
            Request::get(SNAPSHOT)
                .header("accept-encoding", "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.headers()["content-encoding"], "gzip");
    assert!(r.headers().get("content-type").is_none());
    let digest = r.headers()["digest"].to_str().unwrap().to_owned();
    let outer = common::bytes(r).await;
    let mut inner = Vec::new();
    flate2::read::GzDecoder::new(outer.as_slice())
        .read_to_end(&mut inner)
        .unwrap();
    let want = common::recorded("snapshot", "save-gzip");
    assert_eq!(summary(&inner, Some(&digest)), want["body"]["body"]);
}

// req: SNAP-002 (meta.json names the cluster: its servers as voters, the
// leader's term; plan Q100)
#[tokio::test]
async fn the_save_names_the_cluster() {
    let (base, _log) = common::writable_api_with_pools();
    let server = |id: &str, leader: bool, term: u64| ronin_http::RaftServer {
        id: id.into(),
        name: format!("{id}.global"),
        address: format!("10.0.0.{}:4647", id.len()),
        leader,
        voter: true,
        term,
        stable_since: jiff::Timestamp::UNIX_EPOCH,
    };
    let api = ronin_http::Api {
        cluster: std::sync::Arc::new(ronin_http::StaticCluster {
            servers: vec![server("a", false, 3), server("bb", true, 7)],
            ..ronin_http::StaticCluster::default()
        }),
        ..base
    };
    let bytes = common::bytes(common::get(api, SNAPSHOT).await).await;
    let meta = read_archive(bytes.as_slice()).unwrap().meta;
    assert_eq!(meta.term, 7);
    assert_eq!(
        meta.peers,
        vec!["10.0.0.1:4647".to_owned(), "10.0.0.2:4647".to_owned()]
    );
    assert_eq!(meta.configuration.servers[1].id, "bb");
    assert_eq!(meta.configuration.servers[0].suffrage, 0);
}
