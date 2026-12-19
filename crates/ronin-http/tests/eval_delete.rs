//! Evaluation delete, `DELETE /v1/evaluations` (API-001…004; public
//! evaluations API docs; recorded `system.toml`; jobs HTTP API plan Q128).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use common::{json_of, recorded, send, send_raw, text, writable_api};
use ronin_http::Api;
use ronin_server::commit::Write;
use ronin_server::log::{LocalLog, Log};
use ronin_state::Table;
use ronin_structs::Evaluation;
use serde_json::json;

/// The all-zero UUID, which names no evaluation.
const ZERO: &str = "00000000-0000-0000-0000-000000000000";

/// An evaluation of `job` in `namespace` whose ID ends in `n`.
fn eval(n: u8, job: &str, namespace: &str) -> Arc<Evaluation> {
    Arc::new(Evaluation {
        id: format!("00000000-0000-0000-0000-0000000000{n:02}"),
        namespace: namespace.into(),
        job_id: job.into(),
        r#type: "batch".into(),
        priority: 50,
        status: "blocked".into(),
        ..Default::default()
    })
}

/// A writable API holding `evals`.
async fn holding(evals: Vec<Arc<Evaluation>>) -> (Api, Arc<LocalLog>) {
    let (api, log) = writable_api();
    log.write(Write::Evaluations(evals)).await.unwrap();
    (api, log)
}

/// Pauses the broker through the scheduler configuration (Q128).
async fn pause(api: &Api) {
    let r = send(
        api.clone(),
        "PUT",
        "/v1/operator/scheduler/configuration",
        &json!({"SchedulerAlgorithm": "binpack", "PauseEvalBroker": true}),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
}

/// `DELETE /v1/evaluations` (with `query`) and the raw `body`.
async fn delete(api: &Api, query: &str, body: &str) -> Response {
    send_raw(
        api.clone(),
        "DELETE",
        &format!("/v1/evaluations{query}"),
        body.as_bytes(),
    )
    .await
}

/// Asserts that `r` is the recorded text answer of `step` in `system`.
async fn as_recorded(r: Response, step: &str) {
    let want = recorded("system", step);
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{step}: status"
    );
    assert_eq!(
        r.headers().get(CONTENT_TYPE).unwrap(),
        want["headers"]["content-type"].as_str().unwrap(),
        "{step}: content type"
    );
    assert!(r.headers().get("x-nomad-index").is_none(), "{step}: index");
    assert_eq!(
        text(r).await,
        want["body"]["raw"].as_str().unwrap(),
        "{step}: text"
    );
}

/// The IDs of the stored evaluations.
fn stored(log: &LocalLog) -> Vec<String> {
    let mut ids: Vec<String> = log
        .reader()
        .snapshot()
        .evals()
        .map(|e| e.id.clone())
        .collect();
    ids.sort();
    ids
}

// req: API-003 (the body's checks, then the broker's, in the recorded
// order with the recorded texts and statuses, Q128)
#[tokio::test]
async fn delete_checks_in_the_recorded_order() {
    let id = eval(1, "rj", "default").id.clone();
    let (api, log) = holding(vec![eval(1, "rj", "default")]).await;
    for (step, body) in [
        ("del-no-body", String::new()),
        ("del-bad-json", "nope".to_owned()),
        ("del-empty", "{}".to_owned()),
        ("del-both", r#"{"EvalIDs":["a"],"Filter":"x"}"#.to_owned()),
        ("del-broker-running", format!(r#"{{"EvalIDs":["{id}"]}}"#)),
    ] {
        as_recorded(delete(&api, "", &body).await, step).await;
    }
    // The broker comes before the IDs and the filter.
    for body in [r#"{"EvalIDs":["abcd"]}"#, r#"{"Filter":"("}"#] {
        as_recorded(delete(&api, "", body).await, "del-broker-running").await;
    }
    // Empty fields are no fields, `null` is an empty value, a later
    // duplicate replaces an earlier one, and other fields are ignored.
    for body in [
        r#"{"EvalIDs":[],"Filter":""}"#,
        r#"{"EvalIDs":["a"],"evalIDs":null,"Filter":null,"Other":1}"#,
        "null",
        "  ",
    ] {
        let r = delete(&api, "", body).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        let want = if body.trim().is_empty() {
            "Request body is empty"
        } else {
            "evals must be deleted by either ID or filter"
        };
        assert_eq!(text(r).await, want, "{body}");
    }
    // Field names match without case, as Go's decoder matches them.
    let r = delete(&api, "", r#"{"evalids":["a"],"filter":"x"}"#).await;
    assert_eq!(
        text(r).await,
        "evals cannot be deleted by both ID and filter"
    );
    // Values of the wrong type are Go's type errors.
    for (body, want) in [
        (
            r#"{"EvalIDs":"a"}"#,
            "json: cannot unmarshal string into Go struct field .EvalIDs of type []string",
        ),
        (
            r#"{"EvalIDs":[1]}"#,
            "json: cannot unmarshal number into .EvalIDs.0 of type string",
        ),
        (
            r#"{"EvalIDs":["a",2]}"#,
            "json: cannot unmarshal number into .EvalIDs.1 of type string",
        ),
        (
            r#"{"EvalIDs":[[]]}"#,
            "json: cannot unmarshal array into .EvalIDs.0 of type string",
        ),
        (
            r#"{"EvalIDs":[{}]}"#,
            "json: cannot unmarshal object into .EvalIDs.0 of type string",
        ),
        (
            r#"{"Filter":true}"#,
            "json: cannot unmarshal bool into Go struct field .Filter of type string",
        ),
        (
            "[]",
            "json: cannot unmarshal array into Go value of type structs.EvalDeleteRequest",
        ),
    ] {
        let r = delete(&api, "", body).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(text(r).await, want, "{body}");
    }
    assert_eq!(stored(&log), [id]);
}

// req: API-003 (by ID: a short ID is the recorded UUID text, a missing one
// `eval not found`, and then nothing is deleted, Q128)
#[tokio::test]
async fn delete_by_id_is_all_or_nothing() {
    let (one, two) = (eval(1, "pv", "default"), eval(2, "pv", "default"));
    let (api, log) = holding(vec![one.clone(), two.clone()]).await;
    pause(&api).await;
    let ids = |list: &[&str]| json!({ "EvalIDs": list }).to_string();
    as_recorded(
        delete(&api, "", &ids(&[&one.id, ZERO])).await,
        "del-found-and-zero",
    )
    .await;
    as_recorded(delete(&api, "", &ids(&[ZERO])).await, "del-zero-id").await;
    as_recorded(delete(&api, "", &ids(&["abcd"])).await, "del-short-id").await;
    // A `null` ID is the empty one.
    let null = r#"{"EvalIDs":[null]}"#;
    as_recorded(delete(&api, "", null).await, "del-short-id").await;
    // The IDs are checked in order: the first bad one answers.
    as_recorded(delete(&api, "", &ids(&[ZERO, "abcd"])).await, "del-zero-id").await;
    as_recorded(
        delete(&api, "", &ids(&["abcd", ZERO])).await,
        "del-short-id",
    )
    .await;
    assert_eq!(stored(&log), [one.id.clone(), two.id.clone()]);

    let r = delete(&api, "", &ids(&[&one.id, &one.id])).await;
    assert_eq!(r.status(), StatusCode::OK);
    let index = log.reader().snapshot().index();
    assert_eq!(json_of(r).await, json!({"Count": 1, "Index": index}));
    assert_eq!(stored(&log), [two.id.as_str()]);
    as_recorded(delete(&api, "", &ids(&[&one.id])).await, "del-again").await;

    // A log that takes no writes refuses it: a 500 with its reason.
    log.halt("stopping");
    let r = delete(&api, "", &ids(&[&two.id])).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(text(r).await, "the log halted: stopping");
}

// req: API-002 (a filter deletes every match in every namespace, whatever
// `per_page` says, and counts them; no match is the recorded zero answer,
// Q128)
#[tokio::test]
async fn delete_by_filter_counts_and_ignores_paging() {
    let (api, log) = holding(vec![
        eval(1, "pv", "default"),
        eval(2, "pv", "default"),
        eval(3, "pv", "other"),
        eval(4, "pv", "default"),
        eval(5, "rj", "default"),
    ])
    .await;
    let evals_index = log.reader().snapshot().table_index(Table::Evals);
    pause(&api).await;
    let before = log.reader().snapshot().index();
    let r = delete(&api, "?per_page=1", r#"{"Filter":"JobID == \"pv\""}"#).await;
    assert_eq!(r.status(), StatusCode::OK);
    let index = log.reader().snapshot().index();
    assert!(index > before);
    assert_eq!(json_of(r).await, json!({"Count": 4, "Index": index}));
    assert_eq!(stored(&log), [eval(5, "rj", "default").id.clone()]);
    // It takes an index of its own but moves no table index: the job's
    // evaluations answer the earlier index (recorded `pv-evals-after`;
    // observed on the 2.0.7 reference, 2026-12-19 —
    // `docs/protocol/http-api.md` (`DELETE /v1/evaluations`)).
    let s = log.reader().snapshot();
    assert_eq!(s.table_index(Table::Evals), evals_index);
    let r = send_raw(api.clone(), "GET", "/v1/job/pv/evaluations", b"").await;
    assert_eq!(
        r.headers()["x-nomad-index"],
        evals_index.to_string().as_str()
    );
    assert_eq!(json_of(r).await, json!([]));
    // A deleted evaluation's 404 answers the evaluations' index too.
    let gone = eval(1, "pv", "default").id.clone();
    let r = send_raw(api.clone(), "GET", &format!("/v1/evaluation/{gone}"), b"").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        r.headers()["x-nomad-index"],
        evals_index.to_string().as_str()
    );

    let r = delete(&api, "", r#"{"Filter":"JobID == \"nothing\""}"#).await;
    let want = recorded("system", "del-filter-none");
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        r.headers()["x-nomad-index"],
        want["headers"]["x-nomad-index"].as_str().unwrap()
    );
    assert_eq!(json_of(r).await, want["body"]);
    assert_eq!(log.reader().snapshot().index(), index, "nothing written");

    // A filter that does not parse is a 500 with ronin's text.
    let r = delete(&api, "", r#"{"Filter":"JobID =="}"#).await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        text(r).await.starts_with("invalid filter expression: "),
        "ronin's filter text"
    );
}

/// Asserts that the successful delete `r` answers as the recorded `step`:
/// its status, `Content-Type`, the same query meta headers (the index
/// only, no `KnownLeader` or `LastContact`), `Count` and the index.
async fn as_recorded_success(r: Response, step: &str, count: u64, index: u64) {
    let want = recorded("system", step);
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap()
    );
    assert_eq!(
        r.headers()[CONTENT_TYPE],
        want["headers"]["content-type"].as_str().unwrap()
    );
    let nomad = |names: Vec<String>| -> Vec<String> {
        let mut names: Vec<String> = names
            .into_iter()
            .filter(|n| {
                [
                    "x-nomad-index",
                    "x-nomad-knownleader",
                    "x-nomad-lastcontact",
                ]
                .contains(&n.as_str())
            })
            .collect();
        names.sort();
        names
    };
    assert_eq!(
        nomad(r.headers().keys().map(|k| k.as_str().to_owned()).collect()),
        nomad(
            want["headers"]
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect()
        ),
        "{step}: headers"
    );
    assert_eq!(r.headers()["x-nomad-index"], index.to_string().as_str());
    assert_eq!(
        want["body"]["Count"],
        json!(count),
        "{step}: the recorded count"
    );
    assert_eq!(json_of(r).await, json!({"Count": count, "Index": index}));
}

// req: API-004 (a delete by ID and by filter answer as recorded: 200,
// JSON, `X-Nomad-Index` only; the by-ID delete refreshes its job's
// status, the filter delete moves no table index; observed on the 2.0.7
// reference, 2026-12-19 — `docs/protocol/http-api.md` (`DELETE
// /v1/evaluations`))
#[tokio::test]
async fn deletes_answer_as_recorded() {
    let (api, log) = writable_api();
    let job = json!({"Job": {
        "ID": "pa", "Name": "pa", "Type": "service", "Datacenters": ["*"],
        "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec",
            "Config": {"command": "/bin/true"}}]}]
    }});
    let registered = json_of(send(api.clone(), "PUT", "/v1/jobs", &job).await).await;
    let eval_id = registered["EvalID"].as_str().unwrap().to_owned();
    let evals = (10..28).map(|n| eval(n, "pv", "default")).collect();
    log.write(Write::Evaluations(evals)).await.unwrap();
    pause(&api).await;
    assert_eq!(
        log.reader().snapshot().job("default", "pa").unwrap().status,
        "pending"
    );

    let body = json!({"EvalIDs": [eval_id]}).to_string();
    let r = delete(&api, "", &body).await;
    let index = log.reader().snapshot().index();
    as_recorded_success(r, "del-by-id", 1, index).await;
    let s = log.reader().snapshot();
    let pa = s.job("default", "pa").unwrap();
    assert_eq!((pa.status.as_str(), pa.modify_index), ("dead", index));
    assert_eq!(s.table_index(Table::Evals), index);

    let r = delete(&api, "", r#"{"Filter":"JobID == \"pv\""}"#).await;
    let filtered = log.reader().snapshot().index();
    assert!(filtered > index);
    as_recorded_success(r, "del-filter", 18, filtered).await;
    assert_eq!(log.reader().snapshot().table_index(Table::Evals), index);
}

/// A log whose state holds the evaluation `0…01` with the broker paused,
/// and whose writes find it gone: deleted since the route looked.
#[derive(Debug)]
struct Raced(ronin_state::StateReader);

impl Log for Raced {
    fn write(
        &self,
        _: Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async {
            Err(ronin_server::log::LogError::Commit(
                ronin_server::commit::CommitError::NotFound {
                    what: "eval",
                    id: eval(1, "rj", "default").id.clone(),
                },
            ))
        })
    }

    fn reader(&self) -> ronin_state::StateReader {
        self.0.clone()
    }
}

// req: API-003 (an evaluation deleted between the check and the write is
// the recorded 500 `eval not found`, not a 404, Q128)
#[tokio::test]
async fn an_eval_deleted_meanwhile_is_not_found() {
    let mut store = ronin_state::StateStore::new();
    let mut txn = store.txn(2).unwrap();
    txn.upsert_eval(eval(1, "rj", "default"));
    txn.set_scheduler_config(ronin_structs::SchedulerConfiguration {
        pause_eval_broker: true,
        ..Default::default()
    });
    txn.commit();
    let api = Api {
        log: Arc::new(Raced(store.reader())),
        ..common::api(&store)
    };
    let body = json!({"EvalIDs": [eval(1, "rj", "default").id]}).to_string();
    as_recorded(delete(&api, "", &body).await, "del-again").await;
}

/// A log whose state holds the evaluation `0…01` with the broker paused,
/// and whose writes commit at index 9 but find it gone: every match of a
/// filter vanished since the route looked.
#[derive(Debug)]
struct Vanished(ronin_state::StateReader);

impl Log for Vanished {
    fn write(
        &self,
        _: Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async { Ok((9, ronin_server::commit::Applied::default())) })
    }

    fn reader(&self) -> ronin_state::StateReader {
        self.0.clone()
    }
}

// req: API-004 (a filter delete whose every match vanished before the
// write answers as one matching nothing: `{"Count":0,"Index":0}` at index
// 0, recorded `del-filter-none`; plan Q128, provisional)
#[tokio::test]
async fn a_filter_whose_matches_vanished_answers_as_matching_none() {
    let mut store = ronin_state::StateStore::new();
    let mut txn = store.txn(2).unwrap();
    txn.upsert_eval(eval(1, "rj", "default"));
    txn.set_scheduler_config(ronin_structs::SchedulerConfiguration {
        pause_eval_broker: true,
        ..Default::default()
    });
    txn.commit();
    let api = Api {
        log: Arc::new(Vanished(store.reader())),
        ..common::api(&store)
    };
    let r = delete(&api, "", r#"{"Filter":"JobID == \"rj\""}"#).await;
    let want = recorded("system", "del-filter-none");
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        r.headers()["x-nomad-index"],
        want["headers"]["x-nomad-index"].as_str().unwrap()
    );
    assert_eq!(json_of(r).await, want["body"]);
}
