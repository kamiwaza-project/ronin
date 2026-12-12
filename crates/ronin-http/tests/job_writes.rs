//! The job writes (API-001…004; recorded scenario `jobs.toml`; jobs HTTP
//! API plan Q24, Task 22).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use common::{recorded, text, writable_api};
use ronin_http::{Api, router};
use ronin_server::log::Log;
use serde_json::{Value, json};
use tower::ServiceExt;

/// The request body of the `jobs` scenario's step `name`.
fn request_body(name: &str) -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/scenarios/jobs.toml"
    );
    let scenario: toml::Value = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let body = scenario["step"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some(name))
        .unwrap()["body"]
        .as_str()
        .unwrap()
        .to_owned();
    serde_json::from_str(&body).unwrap()
}

async fn send(api: Api, method: &str, uri: &str, body: &Value) -> Response {
    router(api)
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn json_of(r: Response) -> Value {
    serde_json::from_str(&text(r).await).unwrap()
}

async fn register(api: &Api, body: &Value) -> Value {
    let r = send(api.clone(), "PUT", "/v1/jobs", body).await;
    assert_eq!(r.status(), StatusCode::OK);
    json_of(r).await
}

// req: API-002 (the recorded register answer: its keys, headers and equal
// indexes)
#[tokio::test]
async fn the_recorded_register_answer() {
    let (api, _log) = writable_api();
    let r = send(api, "PUT", "/v1/jobs", &request_body("register")).await;
    let want = recorded("jobs", "register");
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        r.headers()["content-type"],
        want["headers"]["content-type"].as_str().unwrap()
    );
    assert!(r.headers().get("x-nomad-knownleader").is_none());
    let index = r.headers()["x-nomad-index"].to_str().unwrap().to_owned();
    let got = json_of(r).await;
    let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(&got), keys(&want["body"]));
    assert_eq!(got["Index"].to_string(), index);
    assert_eq!(got["EvalCreateIndex"], got["Index"]);
    assert_eq!(got["JobModifyIndex"], got["Index"]);
    assert_eq!(
        (
            &got["KnownLeader"],
            &got["LastContact"],
            &got["NextToken"],
            &got["Warnings"]
        ),
        (&json!(false), &json!(0), &json!(""), &json!(""))
    );
    assert_ne!(got["EvalID"], "");
}

// req: API-002 (register writes the job and its evaluation)
#[tokio::test]
async fn register_writes_the_job_and_its_evaluation() {
    let (api, log) = writable_api();
    let answer = register(&api, &request_body("register")).await;
    let index = answer["Index"].as_u64().unwrap();
    let s = log.reader().snapshot();
    let job = s.job("default", "fixture-jobs").unwrap();
    assert_eq!(
        (
            job.version,
            job.job_modify_index,
            job.create_index,
            job.status.as_str()
        ),
        (0, index, index, "pending")
    );
    assert_eq!(job.submit_time, 1_767_225_600_000_000_000);
    assert_eq!(job.restart_policy_is_canonical(), ());
    assert!(s.job_version("default", "fixture-jobs", 0).is_some());
    assert!(s.job_summary("default", "fixture-jobs").is_some());
    let eval = s.eval(answer["EvalID"].as_str().unwrap()).unwrap();
    assert_eq!(
        (
            eval.triggered_by.as_str(),
            eval.status.as_str(),
            eval.job_modify_index,
            eval.priority,
            eval.r#type.as_str(),
            eval.create_index
        ),
        ("job-register", "pending", index, 50, "service", index)
    );
}

trait Canonical {
    fn restart_policy_is_canonical(&self);
}

impl Canonical for ronin_structs::Job {
    /// Registration stores the canonicalized job (the group's restart
    /// policy is filled in).
    fn restart_policy_is_canonical(&self) {
        let g = &self.task_groups.as_ref().unwrap()[0];
        assert_eq!(g.restart_policy.as_ref().unwrap().attempts, 2);
    }
}

// req: API-002 (an unchanged job keeps its version; a changed one gets the
// next)
#[tokio::test]
async fn versions_follow_changes() {
    let (api, log) = writable_api();
    let body = request_body("register");
    register(&api, &body).await;
    let again = register(&api, &body).await;
    let s = log.reader().snapshot();
    let job = s.job("default", "fixture-jobs").unwrap();
    assert_eq!(job.version, 0, "unchanged");
    assert_eq!(job.job_modify_index, again["Index"].as_u64().unwrap());
    let mut changed = body.clone();
    changed["Job"]["TaskGroups"][0]["Count"] = json!(2);
    register(&api, &changed).await;
    let s = log.reader().snapshot();
    assert_eq!(s.job("default", "fixture-jobs").unwrap().version, 1);
    assert_eq!(s.job_versions("default", "fixture-jobs").count(), 2);
    assert_eq!(
        s.job("default", "fixture-jobs").unwrap().create_index,
        1,
        "kept"
    );
}

// req: API-003 (the recorded invalid registration)
#[tokio::test]
async fn an_invalid_job_is_the_recorded_500() {
    let (api, log) = writable_api();
    let r = send(api, "PUT", "/v1/jobs", &request_body("register-invalid")).await;
    let want = recorded("jobs", "register-invalid");
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, want["body"]["text"].as_str().unwrap());
    assert_eq!(log.reader().snapshot().index(), 0, "nothing written");
}

// req: API-002 (periodic and parameterized parents get no evaluation)
#[tokio::test]
async fn parents_get_no_evaluation() {
    for parent in [
        json!({"Periodic": {"Enabled": true, "Spec": "*/5 * * * *", "SpecType": "cron"}}),
        json!({"ParameterizedJob": {"Payload": "optional"}}),
    ] {
        let (api, log) = writable_api();
        let mut body = request_body("register");
        for (k, v) in parent.as_object().unwrap() {
            body["Job"][k] = v.clone();
        }
        let answer = register(&api, &body).await;
        assert_eq!(
            (&answer["EvalID"], &answer["EvalCreateIndex"]),
            (&json!(""), &json!(0))
        );
        let s = log.reader().snapshot();
        assert_eq!(s.evals().count(), 0);
        assert_eq!(s.job("default", "fixture-jobs").unwrap().status, "running");
    }
}

// req: API-003 (malformed registrations)
#[tokio::test]
async fn malformed_registrations_are_400() {
    let (api, _log) = writable_api();
    for body in [json!({}), json!({"Job": 5}), json!("x")] {
        let r = send(api.clone(), "PUT", "/v1/jobs", &body).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
    }
    // POST is the same as PUT.
    let r = send(
        api,
        "POST",
        "/v1/jobs?namespace=apps",
        &request_body("register"),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
}

// req: API-003 (a write the log refuses is a 500)
#[tokio::test]
async fn a_refused_write_is_a_500() {
    let api = common::api(&ronin_state::StateStore::new());
    let r = send(api, "PUT", "/v1/jobs", &request_body("register")).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, ronin_http::response::ERR_INTERNAL);
}
