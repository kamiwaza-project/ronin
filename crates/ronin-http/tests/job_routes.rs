//! The remaining job routes (API-001…004; public Jobs and Validate API
//! docs; jobs HTTP API plan Q39–Q47, Tasks 32–37).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::http::StatusCode;
use common::{json_of, send, text, writable_api};
use ronin_http::Api;
use serde_json::{Value, json};

/// A register body for the service job `web` with group `g` of `count`.
fn web(count: i64) -> Value {
    json!({"Job": {
        "ID": "web", "Name": "web", "Type": "service", "Datacenters": ["*"],
        "TaskGroups": [{
            "Name": "g", "Count": count,
            "Tasks": [{
                "Name": "t", "Driver": "raw_exec",
                "Config": {"command": "/bin/sh"},
                "Resources": {"CPU": 50, "MemoryMB": 32}
            }]
        }]
    }})
}

async fn ok(api: &Api, method: &str, uri: &str, body: &Value) -> Value {
    let r = send(api.clone(), method, uri, body).await;
    assert_eq!(r.status(), StatusCode::OK, "{method} {uri}");
    json_of(r).await
}

async fn status_and_text(api: &Api, method: &str, uri: &str, body: &Value) -> (StatusCode, String) {
    let r = send(api.clone(), method, uri, body).await;
    (r.status(), text(r).await)
}

/// An API whose state has `web` at version 0 (count 1) and 1 (count 3).
async fn two_versions() -> Api {
    let (api, _log) = writable_api();
    ok(&api, "PUT", "/v1/jobs", &web(1)).await;
    ok(&api, "PUT", "/v1/jobs", &web(3)).await;
    api
}

fn keys(v: &Value) -> Vec<String> {
    v.as_object().unwrap().keys().cloned().collect()
}

mod revert_and_stable {
    use super::*;
    use ronin_server::commit::{ERR_REVERT_CURRENT, ERR_REVERT_PRIOR};

    // req: API-001 (revert answers like register: its evaluation and the
    // write's index; the job reads the target's spec as the next version)
    #[tokio::test]
    async fn revert_answers_like_register() {
        let api = two_versions().await;
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/revert",
            &json!({"JobID": "web", "JobVersion": 0}),
        )
        .await;
        assert_eq!(
            keys(&got),
            [
                "EvalCreateIndex",
                "EvalID",
                "Index",
                "JobModifyIndex",
                "KnownLeader",
                "LastContact",
                "NextToken",
                "Warnings"
            ]
        );
        assert_eq!(got["EvalCreateIndex"], got["Index"]);
        assert_eq!(got["JobModifyIndex"], got["Index"]);
        assert_ne!(got["EvalID"], "");
        let job = ok(&api, "GET", "/v1/job/web", &Value::Null).await;
        assert_eq!(
            (&job["Version"], &job["TaskGroups"][0]["Count"]),
            (&json!(2), &json!(1))
        );
        let put = ok(&api, "PUT", "/v1/job/web/revert", &json!({"JobVersion": 1})).await;
        assert_ne!(put["EvalID"], "", "PUT works too, JobID may be left out");
    }

    // req: API-003 (revert errors: status codes and texts, Q39)
    #[tokio::test]
    async fn revert_errors() {
        let api = two_versions().await;
        for (body, want) in [
            (
                json!({"JobID": "other", "JobVersion": 0}),
                (StatusCode::BAD_REQUEST, "Job ID does not match"),
            ),
            (
                json!({"JobVersion": 1, "TaggedVersion": "t"}),
                (
                    StatusCode::BAD_REQUEST,
                    "specify either JobVersion or TaggedVersion",
                ),
            ),
            (
                json!({"JobVersion": 9}),
                (StatusCode::NOT_FOUND, "job version not found"),
            ),
            (
                json!({"TaggedVersion": "nope"}),
                (StatusCode::NOT_FOUND, "job version not found"),
            ),
            (
                json!({"JobVersion": 0, "EnforcePriorVersion": 0}),
                (StatusCode::BAD_REQUEST, ERR_REVERT_PRIOR),
            ),
            (
                json!({"JobVersion": 1}),
                (StatusCode::BAD_REQUEST, ERR_REVERT_CURRENT),
            ),
            (
                json!("x"),
                (StatusCode::BAD_REQUEST, "failed to parse request body"),
            ),
        ] {
            let (status, body_text) =
                status_and_text(&api, "POST", "/v1/job/web/revert", &body).await;
            assert_eq!((status, body_text.as_str()), want, "{body}");
        }
        let (status, body_text) = status_and_text(
            &api,
            "POST",
            "/v1/job/gone/revert",
            &json!({"JobVersion": 0}),
        )
        .await;
        assert_eq!(
            (status, body_text.as_str()),
            (StatusCode::NOT_FOUND, "job not found")
        );
    }

    // req: API-001 (a periodic parent is reverted without an evaluation:
    // EvalID "" and EvalCreateIndex 0, Q39)
    #[tokio::test]
    async fn a_parent_reverts_without_an_evaluation() {
        let (api, _log) = writable_api();
        for count in [1, 2] {
            let mut body = web(count);
            body["Job"]["Type"] = json!("batch");
            body["Job"]["Periodic"] =
                json!({"Enabled": true, "Spec": "@hourly", "SpecType": "cron"});
            ok(&api, "PUT", "/v1/jobs", &body).await;
        }
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/revert",
            &json!({"JobVersion": 0}),
        )
        .await;
        assert_eq!(
            (&got["EvalID"], &got["EvalCreateIndex"]),
            (&json!(""), &json!(0))
        );
    }

    // req: API-001 (stable answers the write's index as JobModifyIndex;
    // the job reads stable)
    #[tokio::test]
    async fn stable_answers_its_index() {
        let api = two_versions().await;
        let got = ok(
            &api,
            "POST",
            "/v1/job/web/stable",
            &json!({"JobID": "web", "JobVersion": 1, "Stable": true}),
        )
        .await;
        assert_eq!(
            keys(&got),
            [
                "Index",
                "JobModifyIndex",
                "KnownLeader",
                "LastContact",
                "NextToken"
            ]
        );
        assert_eq!(got["JobModifyIndex"], got["Index"]);
        assert_eq!(
            (&got["KnownLeader"], &got["LastContact"], &got["NextToken"]),
            (&json!(false), &json!(0), &json!(""))
        );
        let job = ok(&api, "GET", "/v1/job/web", &Value::Null).await;
        assert_eq!(job["Stable"], true);
    }

    // req: API-003 (stable of a missing version or job is a 404)
    #[tokio::test]
    async fn stable_of_a_missing_version_is_404() {
        let api = two_versions().await;
        for (uri, want) in [
            ("/v1/job/web/stable", "job version not found"),
            ("/v1/job/gone/stable", "job not found"),
        ] {
            let (status, body_text) =
                status_and_text(&api, "PUT", uri, &json!({"JobVersion": 5, "Stable": true})).await;
            assert_eq!((status, body_text.as_str()), (StatusCode::NOT_FOUND, want));
        }
        let (status, _) = status_and_text(
            &api,
            "PUT",
            "/v1/job/web/stable",
            &json!({"JobID": "x", "JobVersion": 0}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}
