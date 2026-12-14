//! The node pool routes (API-001…004; recorded scenario `node_pools.toml`;
//! jobs HTTP API plan H12, Q71–Q73).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{get, json_of, matches_recording_except, recorded, text};
use ronin_state::StateStore;
use ronin_structs::{Job, JobSummary, Node};
use serde_json::Value;

/// A store holding the built-in pools, as a dev agent starts.
fn builtins() -> StateStore {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    store
}

/// The recorded `Hash` is volatile: leave it out of both sides.
fn without_hash(v: &mut Value) {
    match v {
        Value::Array(a) => a.iter_mut().for_each(without_hash),
        Value::Object(m) => {
            m.remove("Hash");
        }
        _ => {}
    }
}

fn names(list: &Value) -> Vec<String> {
    list.as_array()
        .unwrap()
        .iter()
        .map(|x| x["Name"].as_str().unwrap().to_owned())
        .collect()
}

// req: API-002 (a fresh agent's built-in pools, as recorded: `all` and
// `default` at index 1; list, reads, prefix and page; plan Q71, Q72)
#[tokio::test]
async fn builtin_pools_as_recorded() {
    let store = builtins();
    for (uri, step) in [
        ("/v1/node/pools", "builtin"),
        ("/v1/node/pool/default", "read-default"),
        ("/v1/node/pool/all", "read-all"),
        ("/v1/node/pools?prefix=de", "list-prefix"),
        ("/v1/node/pools?per_page=1", "list-page"),
    ] {
        let r = get(common::api(&store), uri).await;
        if step == "list-page" {
            assert_eq!(r.headers()["x-nomad-nexttoken"], "default");
        }
        matches_recording_except(r, "node_pools", step, without_hash).await;
    }
    let r = get(common::api(&store), "/v1/node/pool/nope").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-index"], "1");
    assert_eq!(r.headers()["x-nomad-lastcontact"], "0");
    assert_eq!(
        text(r).await,
        recorded("node_pools", "read-missing")["body"]["raw"]
            .as_str()
            .unwrap()
    );
    let body = json_of(get(common::api(&store), "/v1/node/pool/default").await).await;
    assert_eq!(body["Hash"], Value::Null);
}

/// The scenario's state when it reads `web`'s jobs: the built-ins, `web`
/// (changed at 4), `api` (5) and the parameterized job `inpool` in `web`
/// (6).
fn with_web() -> StateStore {
    let mut store = builtins();
    let (_, recorded_store) = common::Recorded::new("node_pools")
        .node_pool("read-web-changed", "")
        .node_pool("read-api", "")
        .build();
    let state = recorded_store.reader().snapshot();
    let mut txn = store.txn(5).unwrap();
    for name in ["web", "api"] {
        txn.upsert_node_pool(state.node_pool(name).unwrap().as_ref().clone());
    }
    txn.commit();
    let mut txn = store.txn(6).unwrap();
    txn.upsert_job(Job {
        id: "inpool".into(),
        name: "inpool".into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        node_pool: "web".into(),
        create_index: 6,
        modify_index: 6,
        job_modify_index: 6,
        ..Default::default()
    });
    txn.upsert_job_summary(JobSummary {
        job_id: "inpool".into(),
        namespace: "default".into(),
        create_index: 6,
        modify_index: 6,
        ..Default::default()
    });
    txn.commit();
    store
}

// req: API-002 (pool reads as recorded: a pool answers at its own
// ModifyIndex; `/jobs` lists the pool's jobs at their highest index, an
// unknown pool's lists are empty at 0; plan Q72)
#[tokio::test]
async fn pool_reads_match_the_recording() {
    let store = with_web();
    for (uri, step) in [
        ("/v1/node/pool/web", "read-web-changed"),
        ("/v1/node/pool/api", "read-api"),
        ("/v1/node/pool/default", "read-default-after"),
    ] {
        let r = get(common::api(&store), uri).await;
        matches_recording_except(r, "node_pools", step, without_hash).await;
    }
    let r = get(common::api(&store), "/v1/node/pool/web/jobs").await;
    assert_eq!(r.headers()["x-nomad-index"], "6");
    assert_eq!(names(&json_of(r).await), ["inpool"]);
    for uri in ["/v1/node/pool/nope/jobs", "/v1/node/pool/nope/nodes"] {
        let r = get(common::api(&store), uri).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        assert_eq!(r.headers()["x-nomad-index"], "0", "{uri}");
        assert_eq!(text(r).await, "[]", "{uri}");
    }
    let r = get(common::api(&store), "/v1/node/pool/all/jobs").await;
    assert_eq!(text(r).await, "[]", "no job is in the pool `all`");
    for (uri, want) in [
        ("/v1/node/pool/web/jobs?namespace=*", vec!["inpool"]),
        ("/v1/node/pool/web/jobs?namespace=other", vec![]),
    ] {
        let r = get(common::api(&store), uri).await;
        assert_eq!(names(&json_of(r).await), want, "{uri}");
    }
}

// req: API-002 (a pool's nodes, at their highest index; `all` lists every
// node, provisional; plan Q72)
#[tokio::test]
async fn the_all_pool_lists_every_node() {
    let mut store = builtins();
    let mut txn = store.txn(9).unwrap();
    for (id, pool, index) in [("n1", "default", 7), ("n2", "web", 9)] {
        txn.upsert_node(Node {
            id: id.into(),
            node_pool: pool.into(),
            status: "ready".into(),
            modify_index: index,
            ..Default::default()
        });
    }
    txn.commit();
    for (uri, ids, index) in [
        ("/v1/node/pool/default/nodes", vec!["n1"], "7"),
        ("/v1/node/pool/web/nodes", vec!["n2"], "9"),
        ("/v1/node/pool/all/nodes", vec!["n1", "n2"], "9"),
    ] {
        let r = get(common::api(&store), uri).await;
        assert_eq!(r.headers()["x-nomad-index"], index, "{uri}");
        let got: Vec<String> = json_of(r)
            .await
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["ID"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got, ids, "{uri}");
    }
}

// req: BQ-1 (a pool read blocks until the pools change)
#[tokio::test]
async fn pool_reads_block() {
    let mut store = builtins();
    let api = common::api(&store);
    let r = tokio::spawn(get(api, "/v1/node/pools?index=1&wait=1m"));
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(!r.is_finished(), "waits");
    let mut txn = store.txn(2).unwrap();
    txn.upsert_node_pool(ronin_structs::NodePool {
        name: "web".into(),
        create_index: 2,
        modify_index: 2,
        ..Default::default()
    });
    txn.commit();
    let r = r.await.unwrap();
    assert_eq!(r.headers()["x-nomad-index"], "2");
    assert_eq!(names(&json_of(r).await), ["all", "default", "web"]);
}
