//! The variable routes (VAR-001; recorded scenario `variables.toml`; jobs
//! HTTP API plan H14, Q85–Q92).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use common::{SOME_TIME_NANOS, concrete, get, index_of, recorded, text};
use ronin_state::StateStore;
use ronin_structs::Namespace;
use ronin_structs::variable::Variable;
use serde_json::Value;

const SCENARIO: &str = "variables";

/// Asserts that `r` answers as `step`: status, content type, index and
/// known-leader headers (absent where the recording has none), next token,
/// location, and the body (raw text, or JSON with the placeholders filled).
async fn as_recorded(r: Response, step: &str) {
    let want = recorded(SCENARIO, step);
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{step}: status"
    );
    let headers = want["headers"].as_object().unwrap();
    for name in [
        "content-type",
        "x-nomad-index",
        "x-nomad-knownleader",
        "x-nomad-nexttoken",
        "location",
    ] {
        let got = r
            .headers()
            .get(name)
            .map(|v| v.to_str().unwrap().to_owned());
        let expected = headers.get(name).map(|v| {
            let v = v.as_str().unwrap();
            if v.starts_with("<index:") {
                index_of(v).to_string()
            } else {
                v.to_owned()
            }
        });
        assert_eq!(got, expected, "{step}: header {name}");
    }
    let body = text(r).await;
    if let Some(raw) = want["body"].get("raw") {
        assert_eq!(body, raw.as_str().unwrap(), "{step}: raw body");
    } else {
        let got: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(got, concrete(&want["body"]), "{step}: body");
    }
}

/// A store as a dev agent starts: the built-in pools and `default`.
fn builtins() -> StateStore {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    store
}

fn var(ns: &str, path: &str, create: u64, modify: u64, items: &[(&str, &str)]) -> Variable {
    Variable {
        namespace: ns.into(),
        path: path.into(),
        items: items
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        lock: None,
        create_index: create,
        create_time: SOME_TIME_NANOS,
        modify_index: modify,
        modify_time: SOME_TIME_NANOS,
    }
}

/// The variables as the scenario has them before `list` (indexes 2–9).
fn as_before_list() -> StateStore {
    let mut store = builtins();
    let writes: [(u64, Variable); 6] = [
        (
            2,
            var("default", "a/b", 2, 2, &[("user", "u"), ("pass", "p")]),
        ),
        (3, var("default", "a/b", 2, 3, &[("user", "v")])),
        (4, var("default", "a/b/", 4, 4, &[("x", "1")])),
        (5, var("default", "nomad/jobs/j", 5, 5, &[("x", "1")])),
        (6, var("default", "~_-Z9", 6, 6, &[("x", "1")])),
        (7, var("ghost", "g", 7, 7, &[("x", "1")])),
    ];
    for (index, v) in writes {
        let mut txn = store.txn(index).unwrap();
        txn.upsert_variable(v);
        txn.commit();
    }
    let mut txn = store.txn(8).unwrap();
    txn.upsert_namespace(Namespace {
        name: "dev".into(),
        create_index: 8,
        modify_index: 8,
        ..Default::default()
    });
    txn.commit();
    let mut txn = store.txn(9).unwrap();
    txn.upsert_variable(var("dev", "k", 9, 9, &[("x", "1")]));
    txn.commit();
    store
}

// req: VAR-001 (reads on a fresh agent as recorded: an empty list at index
// 1, a missing variable 404 at 1, no path 400; plan Q86)
#[tokio::test]
async fn variable_reads_on_a_fresh_agent() {
    let store = builtins();
    for (uri, step) in [
        ("/v1/vars", "list-empty"),
        ("/v1/var/nope", "read-missing"),
        ("/v1/var/", "read-no-path"),
    ] {
        as_recorded(get(common::api(&store), uri).await, step).await;
    }
}

// req: VAR-001 (reads as recorded: a read at the variable's own index, a
// missing one at the table's, the list by namespace then path, a plain
// prefix, `<namespace>.<path>` tokens, `namespace=*`, the filter texts;
// plan Q86)
#[tokio::test]
async fn variable_reads_match_the_recording() {
    let store = as_before_list();
    let mut at_three = builtins();
    for (index, v) in [
        (
            2,
            var("default", "a/b", 2, 2, &[("user", "u"), ("pass", "p")]),
        ),
        (3, var("default", "a/b", 2, 3, &[("user", "v")])),
    ] {
        let mut txn = at_three.txn(index).unwrap();
        txn.upsert_variable(v);
        txn.commit();
    }
    as_recorded(get(common::api(&at_three), "/v1/var/a/b").await, "cas-read").await;
    as_recorded(
        get(common::api(&at_three), "/v1/var/elsewhere").await,
        "read-elsewhere",
    )
    .await;
    for (uri, step) in [
        ("/v1/vars", "list"),
        ("/v1/vars?prefix=a/", "list-prefix"),
        ("/v1/vars?per_page=2", "list-page"),
        ("/v1/vars?per_page=2&next_token=default.a/b/", "list-next"),
        ("/v1/vars?namespace=*", "list-all"),
        (
            "/v1/vars?filter=Path%20%3D%3D%20%22k%22",
            "list-filter-path",
        ),
        (
            "/v1/vars?filter=Items.x%20%3D%3D%20%221%22",
            "list-filter-nested",
        ),
        (
            "/v1/vars?prefix=none&filter=Path%20%3D%3D%20%22k%22",
            "list-filter-empty-page",
        ),
    ] {
        as_recorded(get(common::api(&store), uri).await, step).await;
    }
}

// req: VAR-001 (a filter that does not parse: the paginator's lead, then
// ronin's parser text, plan Q86)
#[tokio::test]
async fn a_bad_variable_filter() {
    let store = as_before_list();
    let r = get(common::api(&store), "/v1/vars?filter=CreateIndex%20%3E%201").await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let body = text(r).await;
    assert!(
        body.starts_with("failed to create result paginator: failed to read filter expression: "),
        "{body}"
    );
}

// req: VAR-001, BQ-1 (variable reads block on the variables table)
#[tokio::test]
async fn variable_reads_block() {
    let mut store = as_before_list();
    let api = common::api(&store);
    let waiting = tokio::spawn(get(api, "/v1/var/later?index=9&wait=5s"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut txn = store.txn(10).unwrap();
    txn.upsert_variable(var("default", "later", 10, 10, &[("x", "1")]));
    txn.commit();
    let r = waiting.await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()["x-nomad-index"], "10");
    let list = get(common::api(&store), "/v1/vars?index=9").await;
    assert_eq!(list.headers()["x-nomad-index"], "10");
}

// req: VAR-001 (`a//b` is a 307 to the collapsed path, recorded
// `path-double-slash`; plan Q87)
#[tokio::test]
async fn a_double_slash_redirects() {
    let store = builtins();
    as_recorded(
        get(common::api(&store), "/v1/var/a//b").await,
        "path-double-slash",
    )
    .await;
    let r = get(common::api(&store), "/v1/var/a///b//?namespace=x").await;
    assert_eq!(r.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(r.headers()["location"], "/v1/var/a/b/?namespace=x");
}
