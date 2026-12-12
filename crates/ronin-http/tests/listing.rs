//! Filters and pages on the list routes (API-005, API-006; jobs HTTP API
//! plan Q33–Q35, Tasks 28 and 29).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{get, json_of, text};
use ronin_state::StateStore;
use ronin_structs::{Allocation, Evaluation, Job, Node};
use serde_json::Value;

/// Two jobs, allocations and nodes, and three evaluations, at index 5.
fn store() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    for (id, priority) in [("api", 50), ("web", 70)] {
        txn.upsert_job(Job {
            id: id.into(),
            name: id.into(),
            namespace: "default".into(),
            r#type: "service".into(),
            status: "running".into(),
            priority,
            ..Default::default()
        });
    }
    for (id, status) in [("a1", "running"), ("a2", "failed")] {
        txn.upsert_alloc(Allocation {
            id: id.into(),
            namespace: "default".into(),
            job_id: "web".into(),
            client_status: status.into(),
            ..Default::default()
        });
    }
    for (id, eligibility) in [("n1", "eligible"), ("n2", "ineligible")] {
        txn.upsert_node(Node {
            id: id.into(),
            scheduling_eligibility: eligibility.into(),
            ..Default::default()
        });
    }
    for (id, trigger) in [
        ("e1", "job-register"),
        ("e2", "node-update"),
        ("e3", "job-register"),
    ] {
        txn.upsert_eval(Evaluation {
            id: id.into(),
            namespace: "default".into(),
            triggered_by: trigger.into(),
            ..Default::default()
        });
    }
    txn.commit();
    store
}

/// The `key` of each item `uri` lists.
async fn listed(uri: &str, key: &str) -> Vec<String> {
    let r = get(common::api(&store()), uri).await;
    assert_eq!(r.status(), StatusCode::OK, "{uri}");
    json_of(r)
        .await
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v[key].as_str().unwrap().to_owned())
        .collect()
}

/// `filter` escaped for a query string.
fn q(filter: &str) -> String {
    filter
        .replace('%', "%25")
        .replace(' ', "%20")
        .replace('"', "%22")
        .replace('=', "%3D")
        .replace('&', "%26")
}

// req: API-005 (every list route filters what it answers)
#[tokio::test]
async fn every_list_filters() {
    assert_eq!(
        listed(&format!("/v1/jobs?filter={}", q("Priority == 70")), "ID").await,
        ["web"]
    );
    assert_eq!(
        listed(
            &format!("/v1/allocations?filter={}", q("ClientStatus == \"failed\"")),
            "ID"
        )
        .await,
        ["a2"]
    );
    assert_eq!(
        listed(
            &format!(
                "/v1/nodes?filter={}",
                q("SchedulingEligibility == eligible")
            ),
            "ID"
        )
        .await,
        ["n1"]
    );
    assert_eq!(
        listed(
            &format!(
                "/v1/evaluations?filter={}",
                q("TriggeredBy != \"job-register\"")
            ),
            "ID"
        )
        .await,
        ["e2"]
    );
    let r = get(
        common::api(&store()),
        &format!(
            "/v1/evaluations/count?filter={}",
            q("TriggeredBy == job-register")
        ),
    )
    .await;
    assert_eq!(json_of(r).await["Count"], 2, "count counts the matches");
}

// req: API-005 (a filter that does not parse or evaluate is a 400 and no
// list)
#[tokio::test]
async fn a_bad_filter_is_400() {
    for (uri, filter) in [
        ("/v1/jobs", "Priority =="),
        ("/v1/jobs", "Priority == fifty"),
        ("/v1/allocations", "ClientStatus matches \"(\""),
        ("/v1/nodes", "(SchedulingEligibility == eligible"),
        ("/v1/evaluations", "TriggeredBy in Priority"),
        ("/v1/evaluations/count", "Priority == fifty"),
    ] {
        let r = get(
            common::api(&store()),
            &format!("{uri}?filter={}", q(filter)),
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{uri} {filter}");
        let body = text(r).await;
        assert!(
            body.starts_with("invalid filter expression: "),
            "{uri} {filter}: {body}"
        );
    }
}

// req: API-005 (an empty filter filters nothing)
#[tokio::test]
async fn an_empty_filter_filters_nothing() {
    for (uri, n) in [
        ("/v1/jobs", 2),
        ("/v1/allocations", 2),
        ("/v1/nodes", 2),
        ("/v1/evaluations", 3),
    ] {
        for query in ["?filter=", "?filter"] {
            let r = get(common::api(&store()), &format!("{uri}{query}")).await;
            assert_eq!(r.status(), StatusCode::OK, "{uri}{query}");
            let v: Value = json_of(r).await;
            assert_eq!(v.as_array().unwrap().len(), n, "{uri}{query}");
        }
    }
}

// req: API-006 (a list answer names its next page in X-Nomad-NextToken,
// only when there is one)
#[test]
fn json_list_names_the_next_page() {
    use ronin_http::listing::{HEADER_NEXT_TOKEN, json_list};
    let r = json_list(3, true, &[], Some("e4"));
    assert_eq!(r.headers()[HEADER_NEXT_TOKEN], "e4");
    assert_eq!(r.headers()["x-nomad-index"], "3");
    assert!(
        json_list(3, true, &[], None)
            .headers()
            .get(HEADER_NEXT_TOKEN)
            .is_none()
    );
}
