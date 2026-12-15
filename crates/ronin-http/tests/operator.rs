//! The scheduler configuration routes (API-009; recorded scenario
//! `operator.toml`; jobs HTTP API plan H15, Q93–Q96).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use common::{concrete, get, index_of, recorded, text};
use ronin_state::StateStore;
use serde_json::Value;

const SCENARIO: &str = "operator";

/// Asserts that `r` answers as `step`: status, content type, index and
/// known-leader headers (absent where the recording has none), and the
/// body (raw text, or JSON with the placeholders filled).
async fn as_recorded(r: Response, step: &str) {
    let want = recorded(SCENARIO, step);
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{step}: status"
    );
    let headers = want["headers"].as_object().unwrap();
    for name in ["content-type", "x-nomad-index", "x-nomad-knownleader"] {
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
        let got: Value =
            serde_json::from_str(&body).unwrap_or_else(|e| panic!("{step}: {e}: {body:?}"));
        assert_eq!(got, concrete(&want["body"]), "{step}: body");
    }
}

/// A store as a dev agent starts.
fn builtins() -> StateStore {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    store
}

// req: API-009 (a fresh agent's scheduler configuration as recorded, at
// index 1; plan Q93, Q94)
#[tokio::test]
async fn the_fresh_scheduler_config_as_recorded() {
    let store = builtins();
    let r = get(common::api(&store), "/v1/operator/scheduler/configuration").await;
    as_recorded(r, "fresh").await;
}

// req: API-009 (the read does not block: `index` and `wait` are ignored,
// as the reference answers at once (observed with `curl` after H15's
// review) and the public docs say "Blocking Queries: NO"; plan Q94)
#[tokio::test]
async fn scheduler_config_reads_do_not_block() {
    let store = builtins();
    let r = tokio::time::timeout(
        Duration::from_secs(2),
        get(
            common::api(&store),
            "/v1/operator/scheduler/configuration?index=1&wait=5m",
        ),
    )
    .await
    .expect("answers at once");
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()["x-nomad-index"], "1");
    assert_eq!(r.headers()["x-nomad-lastcontact"], "0");
}

// req: API-009 (a store without a configuration answers 404, plan Q94)
#[tokio::test]
async fn no_scheduler_config_is_not_found() {
    let r = get(
        common::api(&StateStore::new()),
        "/v1/operator/scheduler/configuration",
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(text(r).await, "scheduler config not found");
}

/// Sends the recorded request of each of `steps` in order through `api`
/// (`${modify}` filled from `modify`) and asserts each answer as recorded.
async fn replay(api: &ronin_http::Api, steps: &[&str], modify: u64) {
    let all: Value = serde_json::from_str(
        &std::fs::read_to_string(format!(
            "{}/../../fixtures/api/recorded/{SCENARIO}.json",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap(),
    )
    .unwrap();
    for step in steps {
        let s = all["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == *step)
            .unwrap();
        let path = s["request"]["path"]
            .as_str()
            .unwrap()
            .replace("${modify}", &modify.to_string());
        let body = match &s["request"]["body"] {
            Value::Null => String::new(),
            Value::Object(m) if m.len() == 1 && m.contains_key("text") => {
                m["text"].as_str().unwrap().to_owned()
            }
            json => json.to_string(),
        };
        let method = s["request"]["method"].as_str().unwrap();
        let r = common::send_raw(api.clone(), method, &path, body.as_bytes()).await;
        as_recorded(r, step).await;
    }
}

// req: API-009 (writes as recorded: a PUT replaces the whole
// configuration, a cas mismatch changes nothing at a new index, POST is
// PUT, `""` stores binpack, the errors; plan Q95)
#[tokio::test]
async fn scheduler_config_writes_match_the_recording() {
    let (api, _log) = common::writable_api_with_pools();
    replay(
        &api,
        &[
            "fresh",
            "put",
            "read-after-put",
            "cas-mismatch",
            "read-after-cas-mismatch",
            "cas-match",
            "post",
            "read-after-post",
            "cas-invalid",
            "bad-algorithm",
            "empty-body",
            "not-json",
            "negative-limit",
            "string-bool",
            "delete",
        ],
        2,
    )
    .await;
}

// req: API-009 (a cas mismatch takes an index and changes nothing; cas on
// a missing configuration other than 0 fails; plan Q95)
#[tokio::test]
async fn a_cas_mismatch_takes_an_index_and_changes_nothing() {
    let (api, _log) = common::writable_api_with_pools();
    let put = |uri: &'static str| {
        let api = api.clone();
        async move {
            common::json_of(
                common::send_raw(api, "PUT", uri, br#"{"SchedulerAlgorithm": "spread"}"#).await,
            )
            .await
        }
    };
    assert_eq!(
        put("/v1/operator/scheduler/configuration?cas=7").await,
        serde_json::json!({"Index": 2, "Updated": false})
    );
    assert_eq!(
        put("/v1/operator/scheduler/configuration?cas=1").await,
        serde_json::json!({"Index": 3, "Updated": true})
    );
    let read =
        common::json_of(get(api.clone(), "/v1/operator/scheduler/configuration").await).await;
    assert_eq!(read["SchedulerConfig"]["ModifyIndex"], 3);
    assert_eq!(read["SchedulerConfig"]["CreateIndex"], 1);
}

// req: API-009 (a PUT replaces the whole configuration: system preemption
// goes when the body leaves it out; plan Q95)
#[tokio::test]
async fn a_put_replaces_the_whole_config() {
    let (api, _log) = common::writable_api_with_pools();
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/operator/scheduler/configuration",
        br#"{"scheduleralgorithm": "spread", "NodeLimitForFeasibilityChecks": 18446744073709551615}"#,
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let read = common::json_of(get(api, "/v1/operator/scheduler/configuration").await).await;
    let cfg = &read["SchedulerConfig"];
    assert_eq!(cfg["SchedulerAlgorithm"], "spread");
    assert_eq!(cfg["PreemptionConfig"]["SystemSchedulerEnabled"], false);
    assert_eq!(cfg["NodeLimitForFeasibilityChecks"], i64::MAX);
}

/// Bodies of a scheduler configuration write and their 400 texts.
const CONFIG_BODY_ERRORS: &[(&str, &str)] = &[
    (
        r#"{"NodeLimitForFeasibilityChecks": true}"#,
        "json: cannot unmarshal bool into Go struct field .NodeLimitForFeasibilityChecks of type uint",
    ),
    (
        r#"{"NodeLimitForFeasibilityChecks": 1.5}"#,
        "json: cannot unmarshal number 1.5 into Go struct field .NodeLimitForFeasibilityChecks of type uint",
    ),
    (
        r#"{"MemoryOversubscriptionEnabled": 1}"#,
        "json: cannot unmarshal number into Go struct field .MemoryOversubscriptionEnabled of type bool",
    ),
    (
        r#"{"SchedulerAlgorithm": 1}"#,
        "json: cannot unmarshal number into Go struct field .SchedulerAlgorithm of type string",
    ),
    (
        r#"{"PreemptionConfig": 1}"#,
        "json: cannot unmarshal number into Go struct field .PreemptionConfig of type structs.PreemptionConfig",
    ),
    (
        r#"{"PreemptionConfig": {"BatchSchedulerEnabled": "x"}}"#,
        "json: cannot unmarshal string into Go struct field .PreemptionConfig.BatchSchedulerEnabled of type bool",
    ),
    (
        r#"{"CreateIndex": "x"}"#,
        "json: cannot unmarshal string into Go struct field .CreateIndex of type uint64",
    ),
    (
        "[]",
        "json: cannot unmarshal array into Go value of type structs.SchedulerConfiguration",
    ),
    ("{", "unexpected EOF"),
];

// req: API-009 (body errors in Go's words, behind the recorded lead; plan
// Q95)
#[tokio::test]
async fn scheduler_config_body_errors_in_go_words() {
    let (api, _log) = common::writable_api_with_pools();
    for &(body, want) in CONFIG_BODY_ERRORS {
        let r = common::send_raw(
            api.clone(),
            "PUT",
            "/v1/operator/scheduler/configuration",
            body.as_bytes(),
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            text(r).await,
            format!("Error parsing scheduler config: {want}"),
            "{body}"
        );
    }
    // `null` is the zero configuration: binpack, nothing on.
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/operator/scheduler/configuration",
        b"null",
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
}

// req: API-009 (`null` leaves a field at its zero value, unknown fields
// and preemption keys are ignored, every preemption switch is read, a cas
// beyond u64 is out of range; plan Q95)
#[tokio::test]
async fn scheduler_config_body_corners() {
    let (api, _log) = common::writable_api_with_pools();
    let body = br#"{"SchedulerAlgorithm": null, "NodeLimitForFeasibilityChecks": null,
        "PauseEvalBroker": null, "Other": 1, "PreemptionConfig": {"SysBatchSchedulerEnabled": true,
        "systemschedulerenabled": true, "BatchSchedulerEnabled": true, "Unknown": 1}}"#;
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/operator/scheduler/configuration",
        body,
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let read =
        common::json_of(get(api.clone(), "/v1/operator/scheduler/configuration").await).await;
    let cfg = &read["SchedulerConfig"];
    assert_eq!(cfg["SchedulerAlgorithm"], "binpack");
    assert_eq!(
        cfg["PreemptionConfig"],
        serde_json::json!({"BatchSchedulerEnabled": true, "ServiceSchedulerEnabled": false,
            "SysBatchSchedulerEnabled": true, "SystemSchedulerEnabled": true})
    );
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/operator/scheduler/configuration",
        br#"{"PreemptionConfig": null}"#,
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let r = common::send_raw(
        api,
        "PUT",
        "/v1/operator/scheduler/configuration?cas=99999999999999999999",
        b"{}",
    )
    .await;
    assert_eq!(
        text(r).await,
        "Error parsing cas value: strconv.ParseUint: parsing \"99999999999999999999\": value out of range"
    );
}

// req: API-009 (a field named with Go's folding is taken: the long s;
// H15 minor)
#[tokio::test]
async fn folded_field_names_are_taken() {
    let (api, _log) = common::writable_api_with_pools();
    // The long s in place of the leading S.
    let body = format!(
        r#"{{"{}{}": "spread"}}"#,
        '\u{17f}',
        &"SchedulerAlgorithm"[1..]
    );
    let r = common::send_raw(
        api.clone(),
        "PUT",
        "/v1/operator/scheduler/configuration",
        body.as_bytes(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let read = common::json_of(get(api, "/v1/operator/scheduler/configuration").await).await;
    assert_eq!(read["SchedulerConfig"]["SchedulerAlgorithm"], "spread");
}
