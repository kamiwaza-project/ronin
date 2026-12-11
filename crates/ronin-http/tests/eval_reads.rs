//! The evaluation reads (API-001…004; recorded scenario
//! `evaluations.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{Recorded, get, matches_recording, text};
use ronin_http::evals::ERR_NO_FILTER;
use ronin_structs::{Evaluation, Job};
use serde_json::Value;

/// The scenario's job, as its allocation stub describes it.
fn job() -> Job {
    Job {
        id: "fixture-evals".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        ..Default::default()
    }
}

/// Before the forced evaluation: the registration's evaluation and its
/// allocation.
fn early() -> Recorded {
    Recorded::new("evaluations")
        .eval("read", "")
        .alloc_with_job("allocations", "/0", Some(job()))
}

/// After it.
fn late() -> Recorded {
    early().eval("read-forced", "")
}

fn id(step: &str) -> String {
    Recorded::new("evaluations")
        .object(step, "/ID")
        .as_str()
        .unwrap()
        .to_owned()
}

// req: API-002 (the recorded evaluation)
#[tokio::test]
async fn the_recorded_evaluation() {
    let r = get(early().build().0, &format!("/v1/evaluation/{}", id("read"))).await;
    matches_recording(r, "evaluations", "read").await;
}

// req: API-004 (the recorded evaluation with its related ones)
#[tokio::test]
async fn the_recorded_related_evaluation() {
    let r = get(
        early().build().0,
        &format!("/v1/evaluation/{}?related=true", id("read")),
    )
    .await;
    matches_recording(r, "evaluations", "read-related").await;
}

// req: API-002 (the recorded forced evaluation)
#[tokio::test]
async fn the_recorded_forced_evaluation() {
    let r = get(
        late().build().0,
        &format!("/v1/evaluation/{}", id("read-forced")),
    )
    .await;
    matches_recording(r, "evaluations", "read-forced").await;
}

// req: API-002 (the recorded allocations of an evaluation)
#[tokio::test]
async fn the_recorded_allocations() {
    let r = get(
        early().build().0,
        &format!("/v1/evaluation/{}/allocations", id("read")),
    )
    .await;
    matches_recording(r, "evaluations", "allocations").await;
}

// req: API-002 (the recorded evaluation list)
#[tokio::test]
async fn the_recorded_list() {
    matches_recording(
        get(late().build().0, "/v1/evaluations").await,
        "evaluations",
        "list",
    )
    .await;
}

// req: API-002 (the recorded evaluation count)
#[tokio::test]
async fn the_recorded_count() {
    let r = get(late().build().0, "/v1/evaluations/count").await;
    matches_recording(r, "evaluations", "count").await;
}

// req: API-003 (the recorded 404)
#[tokio::test]
async fn the_recorded_missing_evaluation() {
    let r = get(
        late().build().0,
        "/v1/evaluation/00000000-0000-0000-0000-000000000000",
    )
    .await;
    matches_recording(r, "evaluations", "read-missing").await;
}

fn linked(id: &str, previous: &str, next: &str, blocked: &str, index: u64) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "fixture-evals".into(),
        previous_eval: previous.into(),
        next_eval: next.into(),
        blocked_eval: blocked.into(),
        create_index: index,
        modify_index: index,
        ..Default::default()
    }
}

fn related_ids(v: &Value) -> Vec<String> {
    v["RelatedEvals"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|e| e["ID"].as_str().unwrap().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

// req: API-004 (related evaluations follow the links, once each, also in a
// loop)
#[tokio::test]
async fn related_follows_the_links() {
    let (_, mut store) = early().build();
    let mut txn = store.txn(10).unwrap();
    // a -next-> b -blocked-> c, c -previous-> a (a loop), d unrelated.
    txn.upsert_eval(linked("a", "", "b", "", 10));
    txn.upsert_eval(linked("b", "a", "", "c", 10));
    txn.upsert_eval(linked("c", "a", "", "", 10));
    txn.upsert_eval(linked("d", "", "", "", 10));
    txn.upsert_eval(linked("self", "self", "self", "", 10));
    txn.upsert_eval(linked("dangling", "", "gone", "", 10));
    txn.commit();
    let read = |id: &str| {
        let api = common::api(&store);
        let uri = format!("/v1/evaluation/{id}?related=true");
        async move { serde_json::from_str::<Value>(&text(get(api, &uri).await).await).unwrap() }
    };
    assert_eq!(related_ids(&read("a").await), ["b", "c"]);
    assert_eq!(related_ids(&read("c").await), ["a", "b"]);
    assert!(read("d").await.get("RelatedEvals").is_none());
    assert!(
        read("self").await.get("RelatedEvals").is_none(),
        "never itself"
    );
    assert!(
        read("dangling").await.get("RelatedEvals").is_none(),
        "a link to a gone evaluation"
    );
    let plain = serde_json::from_str::<Value>(
        &text(get(common::api(&store), "/v1/evaluation/a").await).await,
    )
    .unwrap();
    assert!(plain.get("RelatedEvals").is_none(), "only when asked");
}

// req: API-005 (no filter language yet: a filter is refused, not ignored)
#[tokio::test]
async fn a_filter_is_not_supported_yet() {
    let r = get(
        late().build().0,
        "/v1/evaluations?filter=TriggeredBy%20%3D%3D%20%22job-register%22",
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(r).await, ERR_NO_FILTER);
    for list in ["/v1/evaluations/count", "/v1/jobs", "/v1/allocations"] {
        let r = get(late().build().0, &format!("{list}?filter=x")).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{list}");
    }
    // An empty expression filters nothing: a plain list.
    for list in [
        "/v1/evaluations",
        "/v1/evaluations/count",
        "/v1/jobs",
        "/v1/allocations",
        "/v1/nodes",
    ] {
        for query in ["?filter=", "?filter"] {
            let r = get(late().build().0, &format!("{list}{query}")).await;
            assert_eq!(r.status(), StatusCode::OK, "{list}{query}");
        }
    }
}

// req: API-004 (prefix and namespaces on the list)
#[tokio::test]
async fn the_list_takes_a_prefix_and_a_namespace() {
    let (_, mut store) = late().build();
    let mut other = linked("ffff", "", "", "", 10);
    other.namespace = "other".into();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_eval(other);
    txn.commit();
    let count = |s: String| {
        serde_json::from_str::<Value>(&s)
            .unwrap()
            .as_array()
            .unwrap()
            .len()
    };
    let api = || common::api(&store);
    assert_eq!(count(text(get(api(), "/v1/evaluations").await).await), 2);
    assert_eq!(
        count(text(get(api(), "/v1/evaluations?namespace=").await).await),
        2
    );
    assert_eq!(
        count(text(get(api(), "/v1/evaluations?namespace=*").await).await),
        3
    );
    assert_eq!(
        count(text(get(api(), "/v1/evaluations?namespace=*&prefix=ff").await).await),
        1
    );
    let found = get(api(), "/v1/evaluation/ffff").await;
    assert_eq!(
        found.status(),
        StatusCode::OK,
        "found by ID in any namespace"
    );
}

// req: API-004 (evaluation reads report the evaluations table; its
// allocations the allocations table)
#[tokio::test]
async fn evaluation_reads_report_their_table() {
    let (_, mut store) = late().build();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(job());
    txn.commit();
    let eval = id("read");
    for uri in [
        format!("/v1/evaluation/{eval}"),
        "/v1/evaluation/nope".to_owned(),
        "/v1/evaluations".to_owned(),
        "/v1/evaluations/count".to_owned(),
    ] {
        let r = get(common::api(&store), &uri).await;
        assert_eq!(r.headers()["x-nomad-index"], "6", "{uri}");
    }
    let r = get(
        common::api(&store),
        &format!("/v1/evaluation/{eval}/allocations"),
    )
    .await;
    assert_eq!(r.headers()["x-nomad-index"], "4");
}
