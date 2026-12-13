//! The deployment routes (API-001…004; recorded scenario
//! `deployments.toml`; jobs HTTP API plan H11, Q66–Q70).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{Recorded, get, json_of, matches_recording, recorded, text};
use ronin_state::StateStore;
use ronin_structs::Deployment;
use serde_json::Value;

/// The recorded object at `pointer` of `step`, placeholders replaced.
fn object(step: &str, pointer: &str) -> Value {
    Recorded::new("deployments").object(step, pointer)
}

/// The second version's deployment, as read in step `read`.
fn dep_id() -> String {
    object("read", "/ID").as_str().unwrap().to_owned()
}

/// The state at the scenario's reads: both deployments and the canary.
fn state() -> (ronin_http::Api, StateStore) {
    Recorded::new("deployments")
        .deployment("list", "/0")
        .deployment("list", "/1")
        .alloc_in_deployment(
            "allocations",
            "/0",
            &dep_id(),
            // The canary's job: the second version of the service `web`.
            ronin_structs::Job {
                id: "web".into(),
                r#type: "service".into(),
                version: 1,
                ..Default::default()
            },
        )
        .build()
}

/// The `ID` of each listed item.
fn ids(list: &Value) -> Vec<String> {
    list.as_array()
        .unwrap()
        .iter()
        .map(|x| x["ID"].as_str().unwrap().to_owned())
        .collect()
}

// req: API-002 (the recorded deployment reads: one deployment, its
// allocations, the list, a page, a token and the reverse page)
#[tokio::test]
async fn deployment_reads_match_the_recording() {
    let dep = dep_id();
    let second = object("list", "/1");
    let token = format!("{}.{}", second["CreateIndex"], dep);
    for (uri, step) in [
        (format!("/v1/deployment/{dep}"), "read"),
        (format!("/v1/deployment/allocations/{dep}"), "allocations"),
        ("/v1/deployments".to_owned(), "list"),
        ("/v1/deployments?per_page=1".to_owned(), "list-page"),
        (format!("/v1/deployments?next_token={token}"), "list-token"),
        (
            "/v1/deployments?reverse=true&per_page=1".to_owned(),
            "list-reverse",
        ),
    ] {
        let r = get(state().0, &uri).await;
        if step == "list-page" {
            assert_eq!(r.headers()["x-nomad-nexttoken"], token.as_str());
        }
        matches_recording(r, "deployments", step).await;
    }
}

// req: API-003 (a missing deployment is the recorded 404; its allocations
// are an empty list; the ID "" is the recorded 500)
#[tokio::test]
async fn a_missing_deployment() {
    let zero = "00000000-0000-0000-0000-000000000000";
    let r = get(state().0, &format!("/v1/deployment/{zero}")).await;
    let want = recorded("deployments", "read-missing");
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-lastcontact"], "0");
    assert!(r.headers().contains_key("x-nomad-index"));
    assert_eq!(text(r).await, want["body"]["raw"].as_str().unwrap());
    let r = get(state().0, &format!("/v1/deployment/allocations/{zero}")).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(text(r).await, "[]");
    let r = get(state().0, "/v1/deployment/").await;
    let want = recorded("conventions", "slash-deployment");
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, want["body"]["raw"].as_str().unwrap());
}

// req: API-004 (a deployment prefix is a UUID prefix with no lead in its
// errors, as recorded)
#[tokio::test]
async fn deployment_prefixes_as_recorded() {
    for (prefix, step) in [
        ("4", "prefix-deployments-odd"),
        ("4x", "prefix-deployments-hex"),
        ("xyz", "prefix-deployments-both"),
        ("00-00000000", "prefix-deployments-hyphen"),
    ] {
        let r = get(state().0, &format!("/v1/deployments?prefix={prefix}")).await;
        let want = recorded("conventions", step);
        assert_eq!(
            u64::from(r.status().as_u16()),
            want["status"].as_u64().unwrap(),
            "{step}"
        );
        assert_eq!(
            text(r).await,
            want["body"]["raw"].as_str().unwrap(),
            "{step}"
        );
    }
    let dep = dep_id();
    let r = get(state().0, &format!("/v1/deployments?prefix={}", &dep[..8])).await;
    assert_eq!(ids(&json_of(r).await), [dep]);
}

/// Deployments `aa` (created at 7) and `bb`, `cc` (at 3) of the job `web`,
/// at index 9.
fn three() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(9).unwrap();
    for (id, create_index, status) in [
        ("aa", 7, "running"),
        ("bb", 3, "successful"),
        ("cc", 3, "failed"),
    ] {
        txn.upsert_deployment(Deployment {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            create_index,
            modify_index: 9,
            status: status.into(),
            ..Default::default()
        });
    }
    txn.commit();
    store
}

// req: API-006 (deployments list by CreateIndex, then ID; a job's by ID)
#[tokio::test]
async fn deployment_lists_order() {
    let store = three();
    let r = get(common::api(&store), "/v1/deployments").await;
    assert_eq!(ids(&json_of(r).await), ["bb", "cc", "aa"]);
    let r = get(common::api(&store), "/v1/job/web/deployments").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(ids(&json_of(r).await), ["aa", "bb", "cc"]);
    let r = get(common::api(&store), "/v1/job/nope/deployments").await;
    assert_eq!(text(r).await, "[]");
}

// req: API-004 (the list is the namespace's; `*` lists every namespace)
#[tokio::test]
async fn deployments_of_a_namespace() {
    let mut store = three();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_deployment(Deployment {
        id: "dd".into(),
        namespace: "other".into(),
        job_id: "web".into(),
        create_index: 1,
        modify_index: 10,
        ..Default::default()
    });
    txn.commit();
    let r = get(common::api(&store), "/v1/deployments").await;
    assert_eq!(ids(&json_of(r).await), ["bb", "cc", "aa"]);
    let r = get(common::api(&store), "/v1/deployments?namespace=other").await;
    assert_eq!(ids(&json_of(r).await), ["dd"]);
    let r = get(common::api(&store), "/v1/deployments?namespace=*").await;
    assert_eq!(ids(&json_of(r).await), ["dd", "bb", "cc", "aa"]);
}

// req: API-005 (the deployment list filters)
#[tokio::test]
async fn deployments_filter() {
    let store = three();
    let r = get(
        common::api(&store),
        "/v1/deployments?filter=Status%20%3D%3D%20%22failed%22",
    )
    .await;
    assert_eq!(ids(&json_of(r).await), ["cc"]);
}

// req: BQ-1 (a deployment read blocks until the deployment changes)
#[tokio::test]
async fn deployment_reads_block() {
    let (api, log) = common::writable_api();
    let d = Deployment {
        id: "d1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: "running".into(),
        ..Default::default()
    };
    let first = common::seed_deployment(&log, d.clone()).await;
    let r = tokio::spawn({
        let api = api.clone();
        async move { get(api, &format!("/v1/deployment/d1?index={first}&wait=1m")).await }
    });
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(!r.is_finished(), "waits");
    let second = common::seed_deployment(
        &log,
        Deployment {
            status: "paused".into(),
            ..d
        },
    )
    .await;
    let r = r.await.unwrap();
    assert_eq!(r.headers()["x-nomad-index"], second.to_string().as_str());
    assert_eq!(json_of(r).await["Status"], "paused");
}
