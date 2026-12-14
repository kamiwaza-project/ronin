//! The namespace routes (API-001…004; recorded scenario `namespaces.toml`;
//! jobs HTTP API plan H13, Q79–Q84).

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
use ronin_structs::Namespace;
use serde_json::Value;

/// A store as a dev agent starts: the built-in pools and `default`.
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

// req: API-002 (a fresh agent's `default` namespace as recorded: at index
// 1, with a hash; plan Q79)
#[tokio::test]
async fn the_default_namespace_as_recorded() {
    let store = builtins();
    for (uri, step) in [
        ("/v1/namespaces", "list"),
        ("/v1/namespace/default", "read-default"),
    ] {
        let r = get(common::api(&store), uri).await;
        matches_recording_except(r, "namespaces", step, without_hash).await;
    }
    let body = json_of(get(common::api(&store), "/v1/namespace/default").await).await;
    assert!(body["Hash"].is_string(), "default has a hash");
    let r = get(common::api(&store), "/v1/namespace/nope").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-index"], "1");
    assert_eq!(r.headers()["x-nomad-lastcontact"], "0");
    assert_eq!(
        text(r).await,
        recorded("namespaces", "read-missing")["body"]["raw"]
            .as_str()
            .unwrap()
    );
}

/// The built-ins, `dev` (2, changed at 3), `default` changed at 4 and
/// `other` (5), as the scenario has them before its job writes.
fn with_three() -> StateStore {
    let mut store = builtins();
    for (index, name, description, create) in [
        (2, "dev", "d", 2),
        (3, "dev", "changed", 2),
        (4, "default", "mine", 1),
        (5, "other", "", 5),
    ] {
        let mut txn = store.txn(index).unwrap();
        txn.upsert_namespace(Namespace {
            name: name.into(),
            description: description.into(),
            create_index: create,
            modify_index: index,
            ..Default::default()
        });
        txn.commit();
    }
    store
}

// req: API-002, API-004 (namespace reads as recorded: by name, a plain
// prefix, per_page ignored, a read at the namespace's own index; plan Q80)
#[tokio::test]
async fn namespace_reads_match_the_recording() {
    let store = with_three();
    for (uri, want) in [
        ("/v1/namespaces?prefix=o", vec!["other"]),
        ("/v1/namespaces?per_page=1", vec!["default", "dev", "other"]),
    ] {
        let r = get(common::api(&store), uri).await;
        assert_eq!(r.headers()["x-nomad-index"], "5", "{uri}");
        assert_eq!(r.headers().get("x-nomad-nexttoken"), None, "{uri}");
        assert_eq!(names(&json_of(r).await), want, "{uri}");
    }
    let r = get(common::api(&store), "/v1/namespace/dev").await;
    assert_eq!(r.headers()["x-nomad-index"], "3");
    let body = json_of(r).await;
    assert_eq!(
        (&body["Description"], &body["CreateIndex"]),
        (&Value::from("changed"), &Value::from(2))
    );
    let r = get(common::api(&store), "/v1/namespace/default").await;
    assert_eq!(r.headers()["x-nomad-index"], "4");
}

// req: BQ-1 (a namespace read blocks until the namespaces change)
#[tokio::test]
async fn namespace_reads_block() {
    let mut store = builtins();
    let api = common::api(&store);
    let r = tokio::spawn(get(api, "/v1/namespaces?index=1&wait=1m"));
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(!r.is_finished(), "waits");
    let mut txn = store.txn(2).unwrap();
    txn.upsert_namespace(Namespace {
        name: "dev".into(),
        create_index: 2,
        modify_index: 2,
        ..Default::default()
    });
    txn.commit();
    let r = r.await.unwrap();
    assert_eq!(r.headers()["x-nomad-index"], "2");
    assert_eq!(names(&json_of(r).await), ["default", "dev"]);
}
