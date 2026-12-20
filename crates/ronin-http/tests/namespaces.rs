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
    // `filter` applies (provisional, plan Q80).
    let r = get(
        common::api(&store),
        "/v1/namespaces?filter=Description%20%3D%3D%20%22mine%22",
    )
    .await;
    assert_eq!(names(&json_of(r).await), ["default"]);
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

mod writes {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use axum::response::Response;
    use ronin_http::router;
    use tower::ServiceExt;

    pub(super) async fn call(
        api: &ronin_http::Api,
        method: &str,
        uri: &str,
        body: &str,
    ) -> Response {
        router(api.clone())
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    /// Asserts `r` is the recorded write `step`: its status, and for a 200
    /// an empty body without a content type (at the recorded index when
    /// `at_index`); else the recorded text.
    async fn same_write(r: Response, step: &str, at_index: bool) {
        let want = recorded("namespaces", step);
        assert_eq!(
            u64::from(r.status().as_u16()),
            want["status"].as_u64().unwrap(),
            "{step}"
        );
        if r.status() == StatusCode::OK {
            assert_eq!(r.headers().get("content-type"), None, "{step}");
            if at_index {
                assert_eq!(
                    r.headers()["x-nomad-index"].to_str().unwrap(),
                    common::index_of(want["headers"]["x-nomad-index"].as_str().unwrap())
                        .to_string(),
                    "{step}"
                );
            }
        }
        assert_eq!(
            text(r).await,
            want["body"]["raw"].as_str().unwrap(),
            "{step}"
        );
    }

    // req: API-002, API-003 (the recorded namespace writes and their
    // errors; plan Q81, Q82)
    #[tokio::test]
    async fn namespace_writes_match_the_recording() {
        let (api, log) = common::writable_api_with_pools();
        for (method, uri, body, step, read) in [
            (
                "PUT",
                "/v1/namespace",
                r#"{"Name": "dev", "Description": "d", "Meta": {"a": "b"}}"#,
                "upsert",
                Some(("read-dev", "/v1/namespace/dev")),
            ),
            (
                "POST",
                "/v1/namespace/dev",
                r#"{"Name": "dev", "Description": "changed"}"#,
                "upsert-path",
                Some(("read-dev-changed", "/v1/namespace/dev")),
            ),
            (
                "PUT",
                "/v1/namespace",
                r#"{"Name": "default", "Description": "mine"}"#,
                "upsert-default",
                Some(("read-default-changed", "/v1/namespace/default")),
            ),
        ] {
            same_write(call(&api, method, uri, body).await, step, true).await;
            if let Some((step, uri)) = read {
                let r = get(api.clone(), uri).await;
                matches_recording_except(r, "namespaces", step, without_hash).await;
            }
        }
        for (method, uri, body, step) in [
            (
                "PUT",
                "/v1/namespace/dev",
                r#"{"Name": "x"}"#,
                "path-mismatch",
            ),
            (
                "PUT",
                "/v1/namespace",
                r#"{"Name": "bad name!"}"#,
                "bad-name",
            ),
            (
                "PUT",
                "/v1/namespace",
                r#"{"Name": "under_score"}"#,
                "underscore",
            ),
            ("PUT", "/v1/namespace", "{}", "empty-name"),
            (
                "PUT",
                "/v1/namespace",
                r#"{"Name": "q", "Quota": "gold"}"#,
                "quota",
            ),
            ("GET", "/v1/namespace", "", "no-name"),
            ("DELETE", "/v1/namespace/default", "", "delete-default"),
            ("DELETE", "/v1/namespace/nope", "", "delete-unknown"),
        ] {
            same_write(call(&api, method, uri, body).await, step, false).await;
        }
        let r = call(
            &api,
            "PUT",
            "/v1/jobs",
            r#"{"Job": {"ID": "j", "Name": "j", "Namespace": "dev", "Type": "batch", "Datacenters": ["*"], "ParameterizedJob": {}, "TaskGroups": [{"Name": "g", "Count": 1, "Tasks": [{"Name": "t", "Driver": "raw_exec", "Config": {"command": "/bin/true"}}]}]}}"#,
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);
        same_write(
            call(&api, "DELETE", "/v1/namespace/dev", "").await,
            "delete-with-jobs",
            false,
        )
        .await;
        let r = call(&api, "DELETE", "/v1/job/j?namespace=dev&purge=true", "").await;
        assert_eq!(r.status(), StatusCode::OK);
        same_write(
            call(&api, "DELETE", "/v1/namespace/dev", "").await,
            "delete-dev",
            false,
        )
        .await;
        let r = get(api.clone(), "/v1/namespace/dev").await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        let r = call(&api, "PUT", "/v1/namespace", "not json").await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(text(r).await, ronin_http::jobs::ERR_BAD_BODY);
        let _ = log;
    }
}

/// The `backlog` scenario's step `step`: its request and its response.
fn backlog_step(step: &str) -> (Value, Value) {
    let s = common::recording("backlog")["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == step)
        .unwrap()
        .clone();
    (s["request"].clone(), s["response"].clone())
}

// req: API-003 (a job stopped while its evaluation is pending keeps its
// status, `pending`, and with it its namespace and pool: both deletes are
// the recorded 500s; recorded `backlog` `nj-stopped`, `ns2-delete`,
// `p2-delete`; plan Q119, Q134)
#[tokio::test]
async fn a_stopping_job_keeps_its_namespace_and_pool() {
    let (api, _log) = common::writable_api_with_pools();
    for step in ["ns2", "p2", "nj", "nj-stop"] {
        let (request, _) = backlog_step(step);
        let r = writes::call(
            &api,
            request["method"].as_str().unwrap(),
            request["path"].as_str().unwrap(),
            &request["body"].to_string(),
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK, "{step}");
    }
    let (_, want) = backlog_step("nj-stopped");
    let got = json_of(get(api.clone(), "/v1/job/nj?namespace=ns2").await).await;
    for key in ["Status", "Stop"] {
        assert_eq!(got[key], want["body"][key], "{key}");
    }
    assert_eq!(got["Status"], "pending");
    for step in ["ns2-delete", "p2-delete"] {
        let (request, want) = backlog_step(step);
        let r = writes::call(&api, "DELETE", request["path"].as_str().unwrap(), "").await;
        assert_eq!(
            u64::from(r.status().as_u16()),
            want["status"].as_u64().unwrap()
        );
        assert_eq!(
            text(r).await,
            want["body"]["raw"].as_str().unwrap(),
            "{step}"
        );
    }
}
