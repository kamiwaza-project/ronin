//! The jobs read routes (API-001…004; recorded scenario `jobs.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{get, matches_recording, recorded_state, text};
use serde_json::Value;

// req: API-002 (the recorded job)
#[tokio::test]
async fn the_recorded_job() {
    let (api, _store) = recorded_state();
    matches_recording(get(api, "/v1/job/fixture-jobs").await, "read").await;
}

// req: API-003 (the recorded 404)
#[tokio::test]
async fn the_recorded_missing_job() {
    let (api, _store) = recorded_state();
    matches_recording(
        get(api, "/v1/job/fixture-does-not-exist").await,
        "read-missing",
    )
    .await;
}

// req: API-002 (the recorded versions)
#[tokio::test]
async fn the_recorded_versions() {
    let (api, _store) = recorded_state();
    matches_recording(get(api, "/v1/job/fixture-jobs/versions").await, "versions").await;
}

// req: API-002 (the recorded summary)
#[tokio::test]
async fn the_recorded_summary() {
    let (api, _store) = recorded_state();
    matches_recording(get(api, "/v1/job/fixture-jobs/summary").await, "summary").await;
}

async fn json(api: ronin_http::Api, uri: &str) -> Value {
    let r = get(api, uri).await;
    assert_eq!(r.status(), StatusCode::OK, "{uri}");
    serde_json::from_str(&text(r).await).unwrap()
}

// req: API-002 (versions with their diffs)
#[tokio::test]
async fn versions_with_diffs() {
    let (_, mut store) = recorded_state();
    let mut v1 = store
        .reader()
        .snapshot()
        .job("default", "fixture-jobs")
        .unwrap()
        .as_ref()
        .clone();
    v1.version = 1;
    v1.task_groups.as_mut().unwrap()[0].count = 2;
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job_version(v1.clone());
    txn.upsert_job(v1);
    txn.commit();
    let api = || common::api(&store);
    let plain = json(api(), "/v1/job/fixture-jobs/versions").await;
    assert_eq!(plain["Diffs"], Value::Null);
    let versions: Vec<u64> = plain["Versions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["Version"].as_u64().unwrap())
        .collect();
    assert_eq!(versions, [1, 0], "newest first");
    let diffs = json(api(), "/v1/job/fixture-jobs/versions?diffs=true").await;
    let list = diffs["Diffs"].as_array().unwrap();
    assert_eq!(list.len(), 1);
    let count = &list[0]["TaskGroups"][0]["Fields"][0];
    assert_eq!(
        (&count["Name"], &count["Old"], &count["New"]),
        (&"Count".into(), &"1".into(), &"2".into())
    );
    assert_eq!(list[0]["TaskGroups"][0]["Updates"], Value::Null);
    let against = json(
        api(),
        "/v1/job/fixture-jobs/versions?diffs=true&diff_version=0",
    )
    .await;
    assert_eq!(against["Diffs"], diffs["Diffs"]);
    let against_new = json(
        api(),
        "/v1/job/fixture-jobs/versions?diffs=true&diff_version=1",
    )
    .await;
    let list = against_new["Diffs"].as_array().unwrap();
    assert_eq!(list.len(), 1, "every other version against version 1");
    assert_eq!(list[0]["TaskGroups"][0]["Fields"][0]["New"], "1");
    let unknown = json(
        api(),
        "/v1/job/fixture-jobs/versions?diffs=true&diff_version=7",
    )
    .await;
    assert_eq!(
        unknown["Diffs"],
        serde_json::json!([]),
        "nothing to compare against"
    );
    // One version: no differences.
    let (api, _store) = recorded_state();
    assert_eq!(
        json(api, "/v1/job/fixture-jobs/versions?diffs=true").await["Diffs"],
        serde_json::json!([])
    );
}

// req: API-004 (a job is read in the query's namespace)
#[tokio::test]
async fn a_job_in_another_namespace_is_missing_here() {
    for route in ["", "/versions", "/summary"] {
        for query in ["?namespace=other", "?namespace=*"] {
            let (api, _store) = recorded_state();
            let r = get(api, &format!("/v1/job/fixture-jobs{route}{query}")).await;
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{route}{query}");
            assert_eq!(text(r).await, "job not found");
        }
    }
}

// req: API-003 (no stored summary)
#[tokio::test]
async fn a_summary_that_is_not_stored_is_missing() {
    let (_, mut store) = recorded_state();
    let mut txn = store.txn(10).unwrap();
    txn.delete_job_summary("default", "fixture-jobs");
    txn.commit();
    let r = get(common::api(&store), "/v1/job/fixture-jobs/summary").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()["x-nomad-index"], "10");
    assert_eq!(text(r).await, "job not found");
}

// req: API-002 (the recorded job list)
#[tokio::test]
async fn the_recorded_list() {
    let (api, _store) = recorded_state();
    matches_recording(get(api, "/v1/jobs").await, "list").await;
}

// req: API-004 (the recorded list by prefix)
#[tokio::test]
async fn the_recorded_list_with_a_prefix() {
    let (api, _store) = recorded_state();
    matches_recording(get(api, "/v1/jobs?prefix=fixture-j").await, "list-prefix").await;
}

// req: API-004 (a prefix that matches no job)
#[tokio::test]
async fn a_prefix_that_matches_nothing_is_empty() {
    let (api, _store) = recorded_state();
    assert_eq!(
        json(api, "/v1/jobs?prefix=nope").await,
        serde_json::json!([])
    );
}

/// The recorded state with a job `a` in `other` and `zz` in `default`.
fn two_namespaces() -> ronin_state::StateStore {
    let (_, mut store) = recorded_state();
    let base = store
        .reader()
        .snapshot()
        .job("default", "fixture-jobs")
        .unwrap()
        .as_ref()
        .clone();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(ronin_structs::Job {
        id: "a".into(),
        namespace: "other".into(),
        ..base.clone()
    });
    txn.upsert_job(ronin_structs::Job {
        id: "zz".into(),
        meta: Some(indexmap::IndexMap::from([(
            "team".to_string(),
            "x".to_string(),
        )])),
        ..base
    });
    txn.commit();
    store
}

fn ids(list: &Value) -> Vec<(String, String)> {
    list.as_array()
        .unwrap()
        .iter()
        .map(|j| {
            (
                j["Namespace"].as_str().unwrap().to_owned(),
                j["ID"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

// req: API-004 (namespaces: one, or every one with *)
#[tokio::test]
async fn the_wildcard_namespace_lists_every_namespace() {
    let store = two_namespaces();
    let pair = |ns: &str, id: &str| (ns.to_owned(), id.to_owned());
    let one = json(common::api(&store), "/v1/jobs").await;
    assert_eq!(
        ids(&one),
        [pair("default", "fixture-jobs"), pair("default", "zz")]
    );
    let all = json(common::api(&store), "/v1/jobs?namespace=*").await;
    assert_eq!(
        ids(&all),
        [
            pair("default", "fixture-jobs"),
            pair("default", "zz"),
            pair("other", "a")
        ]
    );
    let other = json(common::api(&store), "/v1/jobs?namespace=*&prefix=a").await;
    assert_eq!(ids(&other), [pair("other", "a")]);
    // A job without a stored summary has none in its stub.
    assert_eq!(other[0]["JobSummary"], Value::Null);
}

// req: API-004 (stubs carry Meta only when asked)
#[tokio::test]
async fn meta_only_when_asked() {
    let store = two_namespaces();
    let plain = json(common::api(&store), "/v1/jobs?prefix=zz").await;
    assert!(plain[0].get("Meta").is_none());
    let meta = json(common::api(&store), "/v1/jobs?prefix=zz&meta=true").await;
    assert_eq!(meta[0]["Meta"]["team"], "x");
    let periodic = &meta[0];
    assert_eq!(
        (&periodic["Periodic"], &periodic["ParameterizedJob"]),
        (&Value::Bool(false), &Value::Bool(false))
    );
}
