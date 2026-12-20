//! Prefix search, `PUT|POST /v1/search` (API-001…004; public search API
//! docs <https://developer.hashicorp.com/nomad/api-docs/search>; recorded
//! `search.toml`; jobs HTTP API plan Q138, Q139, Q141).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::http::Request;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use common::{api, concrete, index_of, json_of, recording, send_raw, text};
use ronin_http::{Api, router};
use ronin_state::{StateReader, StateStore, Txn};
use ronin_structs::variable::Variable;
use ronin_structs::{Deployment, Evaluation, Job, Namespace, NodePool};
use serde_json::{Value, json};
use tower::ServiceExt as _;

/// The UUID a recording's `<uuid:N>` stands for ([`common::concrete`]).
fn uuid(n: u64) -> String {
    format!("{n:08x}-0000-0000-0000-000000000000")
}

fn job(namespace: &str, id: &str) -> Job {
    Job {
        id: id.into(),
        name: id.into(),
        namespace: namespace.into(),
        ..Default::default()
    }
}

fn eval(namespace: &str, id: &str, job: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: namespace.into(),
        job_id: job.into(),
        ..Default::default()
    }
}

fn deployment(namespace: &str, id: &str) -> Deployment {
    Deployment {
        id: id.into(),
        namespace: namespace.into(),
        ..Default::default()
    }
}

fn variable(namespace: &str, path: &str) -> Variable {
    Variable {
        namespace: namespace.into(),
        path: path.into(),
        ..Default::default()
    }
}

/// Writes `write` into `store` as the transaction at `index`.
fn at(store: &mut StateStore, index: u64, write: impl FnOnce(&mut Txn<'_>)) {
    let mut txn = store.txn(index).unwrap();
    write(&mut txn);
    txn.commit();
}

/// The jobs of `default` before the limits section, in ID order (`alpaca`
/// is in `apps`).
const EARLY_JOBS: [&str; 8] = [
    "ab", "abxxx", "abz", "alpha", "alpine", "beta", "runner", "xab",
];

/// The `t01`–`t25` jobs of the limits section.
fn t_jobs() -> Vec<String> {
    (1..=25).map(|n| format!("t{n:02}")).collect()
}

/// The recorded scenario's state after its writes (section 1), each table
/// at the index the recording answers for it: node pools 1, namespaces 2,
/// the deployment (`<uuid:11>`) 12, jobs 20, evaluations 21 (`runner`'s is
/// `<uuid:9>`), the variable 22.
fn early_store() -> StateStore {
    let mut store = StateStore::new();
    at(&mut store, 1, |t| {
        for name in ["all", "default", "empty"] {
            t.upsert_node_pool(NodePool {
                name: name.into(),
                ..Default::default()
            });
        }
    });
    at(&mut store, 2, |t| {
        for name in ["default", "apps"] {
            t.upsert_namespace(Namespace {
                name: name.into(),
                ..Default::default()
            });
        }
    });
    at(&mut store, 12, |t| {
        t.upsert_deployment(deployment("default", &uuid(11)));
    });
    at(&mut store, 20, |t| {
        for id in EARLY_JOBS {
            t.upsert_job(job("default", id));
        }
        t.upsert_job(job("apps", "alpaca"));
    });
    at(&mut store, 21, |t| {
        for (n, id) in (100..).zip(EARLY_JOBS) {
            let eval_id = if id == "runner" { uuid(9) } else { uuid(n) };
            t.upsert_eval(eval("default", &eval_id, id));
        }
        t.upsert_eval(eval("apps", &uuid(99), "alpaca"));
    });
    at(&mut store, 22, |t| {
        t.upsert_variable(variable("default", "app/db"));
    });
    store
}

/// [`early_store`] after the limits section's writes: the jobs
/// `t01`–`t25` at 71 and their evaluations at 72.
fn late_store() -> StateStore {
    let mut store = early_store();
    at(&mut store, 71, |t| {
        for id in t_jobs() {
            t.upsert_job(job("default", &id));
        }
    });
    at(&mut store, 72, |t| {
        for (n, id) in (200..).zip(t_jobs()) {
            t.upsert_eval(eval("default", &uuid(n), &id));
        }
    });
    store
}

/// The recorded step `step` of `search`.
fn step(name: &str) -> Value {
    recording("search")["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == name)
        .unwrap_or_else(|| panic!("no step search/{name}"))
        .clone()
}

/// Sends the recorded request of `name` to `api`, placeholders replaced.
async fn replay(api: &Api, name: &str) -> Response {
    let request = concrete(&step(name)["request"]);
    let body = match &request["body"] {
        Value::Null => Vec::new(),
        Value::Object(m) if m.len() == 1 && m.contains_key("text") => {
            m["text"].as_str().unwrap().as_bytes().to_vec()
        }
        other => other.to_string().into_bytes(),
    };
    send_raw(
        api.clone(),
        request["method"].as_str().unwrap(),
        request["path"].as_str().unwrap(),
        &body,
    )
    .await
}

/// Asserts that `r` answers as the recorded step `name`: the status, the
/// content type, the index and leader headers (an error carries neither),
/// and the body, JSON with placeholders replaced or the error text.
async fn as_recorded(r: Response, name: &str) {
    let want = step(name)["response"].clone();
    assert_eq!(
        u64::from(r.status().as_u16()),
        want["status"].as_u64().unwrap(),
        "{name}: status"
    );
    let header = |r: &Response, h: &str| r.headers().get(h).map(|v| v.to_str().unwrap().to_owned());
    let headers = &want["headers"];
    assert_eq!(
        header(&r, CONTENT_TYPE.as_str()).as_deref(),
        headers["content-type"].as_str(),
        "{name}: content type"
    );
    assert_eq!(
        header(&r, "x-nomad-index"),
        headers["x-nomad-index"]
            .as_str()
            .map(|i| index_of(i).to_string()),
        "{name}: index"
    );
    for h in [
        "x-nomad-knownleader",
        "x-nomad-lastcontact",
        "x-nomad-protocol",
    ] {
        assert_eq!(
            header(&r, h).as_deref(),
            headers[h].as_str(),
            "{name}: header {h}"
        );
    }
    let body = text(r).await;
    if let Some(raw) = want["body"].get("raw") {
        assert_eq!(body, raw.as_str().unwrap(), "{name}: text");
    } else {
        let got: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(got, concrete(&want["body"]), "{name}: body");
    }
}

/// `PUT /v1/search{query}` with the JSON `body`; the answer's status and
/// JSON.
async fn search(api: &Api, query: &str, body: &Value) -> (StatusCode, Value) {
    let r = send_raw(
        api.clone(),
        "PUT",
        &format!("/v1/search{query}"),
        body.to_string().as_bytes(),
    )
    .await;
    let status = r.status();
    let headers_index = r.headers().get("x-nomad-index").cloned();
    let body = json_of(r).await;
    assert_eq!(
        headers_index.unwrap().to_str().unwrap(),
        body["Index"].to_string(),
        "the index header is the body's"
    );
    (status, body)
}

/// The `Matches` and `Truncations` of prefix `prefix` over `context`.
async fn found(api: &Api, query: &str, prefix: &str, context: &str) -> (Value, Value) {
    let (status, body) = search(api, query, &json!({"Prefix": prefix, "Context": context})).await;
    assert_eq!(status, StatusCode::OK, "{prefix} over {context}");
    (body["Matches"].clone(), body["Truncations"].clone())
}

/// The twelve contexts as the error text lists them.
const CONTEXTS: [&str; 12] = [
    "allocs",
    "jobs",
    "nodes",
    "node_pools",
    "evals",
    "deployment",
    "plugins",
    "volumes",
    "scaling_policy",
    "vars",
    "namespaces",
    "host_volumes",
];

/// The eight contexts that are no UUIDs.
const NOT_UUIDS: [&str; 8] = [
    "host_volumes",
    "jobs",
    "namespaces",
    "node_pools",
    "plugins",
    "scaling_policy",
    "vars",
    "volumes",
];

// req: API-001 (PUT and POST /v1/search), API-002 (the answers' shape),
// API-004 (their headers): every 200 step on /v1/search as recorded (Q138,
// Q139, Q141)
#[tokio::test]
async fn prefix_matches_as_recorded() {
    let early = early_store();
    let api_early = api(&early);
    for name in [
        "prefix-g-all",
        "prefix-zz-all",
        "prefix-al",
        "prefix-al-apps",
        "prefix-al-any",
        "prefix-al-nope",
        "prefix-al-body-apps",
        "prefix-ab",
        "prefix-empty-namespaces",
        "prefix-empty-node-pools",
        "prefix-empty-vars",
        "prefix-app-vars",
        "prefix-zz-deployment",
        "prefix-post",
        "prefix-eval-id",
        "prefix-deployment-id",
        "prefix-dot-star",
        "prefix-bracket",
    ] {
        as_recorded(replay(&api_early, name).await, name).await;
    }
    let late = late_store();
    let api_late = api(&late);
    for name in [
        "prefix-g-all-late",
        "prefix-g-jobs-late",
        "prefix-g-evals-late",
        "prefix-x-all-late",
        "prefix-t-all-late",
        "prefix-t",
    ] {
        as_recorded(replay(&api_late, name).await, name).await;
    }
}

// req: API-003 (the recorded errors of /v1/search: the context's 500, the
// 405, an empty and a broken body's 400; Q138)
#[tokio::test]
async fn search_errors_as_recorded() {
    let store = early_store();
    let api = api(&store);
    for name in [
        "context-bogus",
        "context-variables",
        "context-missing",
        "prefix-get",
        "prefix-no-body",
        "prefix-broken-body",
    ] {
        as_recorded(replay(&api, name).await, name).await;
    }
    // A null body has no context; a null Context is none either.
    for body in ["null", r#"{"Prefix":null,"Context":null}"#] {
        let r = send_raw(api.clone(), "PUT", "/v1/search", body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert!(text(r).await.ends_with(r#"got """#), "{body}");
    }
    // Field names match without case, as Go's decoder matches them; other
    // fields are ignored, and a later duplicate replaces an earlier one,
    // `null` with an empty value.
    let r = send_raw(
        api.clone(),
        "PUT",
        "/v1/search",
        br#"{"prefix":"al","context":"jobs","Other":[1],"Region":"global"}"#,
    )
    .await;
    assert_eq!(
        json_of(r).await["Matches"],
        json!({"jobs": ["alpha", "alpine"]})
    );
    let r = send_raw(
        api.clone(),
        "PUT",
        "/v1/search",
        br#"{"Prefix":"zz","Prefix":null,"Context":"jobs","Namespace":"apps","namespace":null}"#,
    )
    .await;
    assert_eq!(
        json_of(r).await["Matches"],
        json!({"jobs": ["ab", "abxxx", "abz", "alpha", "alpine", "beta", "runner", "xab"]})
    );
    // A `Text` is no field of a prefix search: ignored, of any type
    // (observed on the 2.0.7 reference, 2026-12-20).
    let r = send_raw(
        api.clone(),
        "PUT",
        "/v1/search",
        br#"{"Prefix":"al","Context":"jobs","Text":1}"#,
    )
    .await;
    assert_eq!(
        json_of(r).await["Matches"],
        json!({"jobs": ["alpha", "alpine"]})
    );
    // Values of the wrong type are Go's type errors (observed on the 2.0.7
    // reference, 2026-12-20).
    for (body, want) in [
        (
            "[]",
            "json: cannot unmarshal array into Go value of type structs.SearchRequest",
        ),
        (
            "1",
            "json: cannot unmarshal number into Go value of type structs.SearchRequest",
        ),
        (
            r#"{"Context":["jobs"]}"#,
            "json: cannot unmarshal array into Go struct field .Context of type structs.Context",
        ),
        (
            r#"{"Prefix":1,"Context":"jobs"}"#,
            "json: cannot unmarshal number into Go struct field .Prefix of type string",
        ),
        (
            r#"{"Prefix":"a","Context":true}"#,
            "json: cannot unmarshal bool into Go struct field .Context of type structs.Context",
        ),
        (
            r#"{"Prefix":"a","Context":"jobs","Namespace":[]}"#,
            "json: cannot unmarshal array into Go struct field .Namespace of type string",
        ),
    ] {
        let r = send_raw(api.clone(), "PUT", "/v1/search", body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(text(r).await, want, "{body}");
    }
}

/// A store with the jobs `ids` of `default` at index 5.
fn jobs_store(ids: &[String]) -> StateStore {
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        for id in ids {
            t.upsert_job(job("default", id));
        }
    });
    store
}

// req: API-002 (at most 20 IDs per context, `true` past that, also over
// every namespace; Q139, recorded `prefix-t`)
#[tokio::test]
async fn prefix_truncates_at_twenty() {
    let store = jobs_store(&t_jobs());
    let api = api(&store);
    let (matches, truncations) = found(&api, "", "t", "jobs").await;
    let twenty: Vec<String> = t_jobs().into_iter().take(20).collect();
    assert_eq!(matches, json!({"jobs": twenty}));
    assert_eq!(truncations, json!({"jobs": true}));
    // Exactly 20 is not truncated.
    let (matches, truncations) = found(&api, "", "t0", "jobs").await;
    assert_eq!(matches["jobs"].as_array().unwrap().len(), 9);
    assert_eq!(truncations, json!({"jobs": false}));
    let store = jobs_store(&twenty);
    let (matches, truncations) = found(&api_of(&store), "", "t", "jobs").await;
    assert_eq!(matches, json!({"jobs": twenty}));
    assert_eq!(truncations, json!({"jobs": false}));

    // Half the jobs in `apps`: the limit covers the whole answer, which
    // is sorted across the namespaces.
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        for (i, id) in t_jobs().iter().enumerate() {
            let ns = if i % 2 == 0 { "default" } else { "apps" };
            t.upsert_job(job(ns, id));
        }
    });
    let api = api_of(&store);
    let (matches, truncations) = found(&api, "?namespace=*", "t", "jobs").await;
    assert_eq!(matches, json!({"jobs": twenty}));
    assert_eq!(truncations, json!({"jobs": true}));
    let (matches, truncations) = found(&api, "?namespace=apps", "t", "jobs").await;
    assert_eq!(matches["jobs"].as_array().unwrap().len(), 12);
    assert_eq!(truncations, json!({"jobs": false}));
}

fn api_of(store: &StateStore) -> Api {
    api(store)
}

/// A store with `n` evaluations and deployments whose IDs start with
/// `abc` and their number, in `default`.
fn uuid_store(n: u64) -> StateStore {
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        for i in 0..n {
            let id = format!("abc{i:05x}-0000-0000-0000-000000000000");
            t.upsert_eval(eval("default", &id, "j"));
            t.upsert_deployment(deployment("default", &id));
        }
        t.upsert_job(job("default", "zzz"));
    });
    store
}

// req: API-002 (UUID contexts: hex prefixes match by string prefix, a
// non-hex one matches nothing, an even-length one is dropped; Q139)
#[tokio::test]
async fn uuid_prefixes() {
    let store = uuid_store(3);
    let api = api(&store);
    let ids = json!([
        "abc00000-0000-0000-0000-000000000000",
        "abc00001-0000-0000-0000-000000000000",
        "abc00002-0000-0000-0000-000000000000"
    ]);
    for context in ["evals", "deployment"] {
        // Hex prefixes of odd and even length, with a hyphen.
        for prefix in ["a", "abc", "abc0", "abc00002-", "abc00002-00"] {
            let (matches, truncations) = found(&api, "", prefix, context).await;
            let want: Vec<&Value> = ids
                .as_array()
                .unwrap()
                .iter()
                .filter(|id| id.as_str().unwrap().starts_with(prefix))
                .collect();
            assert_eq!(matches, json!({context: want}), "{prefix} over {context}");
            assert_eq!(truncations, json!({context: false}), "{prefix}");
        }
        // A non-hex prefix of odd length matches nothing.
        for prefix in ["z", "abG", "zzz"] {
            let (matches, truncations) = found(&api, "", prefix, context).await;
            assert_eq!(matches, json!({context: null}), "{prefix} over {context}");
            assert_eq!(truncations, json!({context: false}), "{prefix}");
        }
        // One of even length drops the context from both maps.
        for prefix in ["zz", "abcG", "ab-cG"] {
            let (matches, truncations) = found(&api, "", prefix, context).await;
            assert_eq!(matches, json!({}), "{prefix} over {context}");
            assert_eq!(truncations, json!({}), "{prefix}");
        }
    }
    // Under `all`, `zz` leaves the eight contexts that are no UUIDs, and
    // jobs are no UUIDs: `zz` matches `zzz` there.
    let (matches, truncations) = found(&api, "", "zz", "all").await;
    let keys: Vec<&String> = matches.as_object().unwrap().keys().collect();
    assert_eq!(keys, NOT_UUIDS);
    assert_eq!(matches["jobs"], json!(["zzz"]));
    let keys: Vec<&String> = truncations.as_object().unwrap().keys().collect();
    assert_eq!(keys, NOT_UUIDS);
    // `abc` under `all` matches in both UUID contexts.
    let (matches, _) = found(&api, "", "abc", "all").await;
    assert_eq!(matches["evals"], ids);
    assert_eq!(matches["deployment"], ids);
    assert_eq!(matches["allocs"], Value::Null);

    // More than 20 evaluations: `g` is `null` with `true`, as recorded
    // (`prefix-g-evals-late`); `abc` alone looks up past the first 20.
    let store = uuid_store(21);
    let api = api_of(&store);
    let (matches, truncations) = found(&api, "", "g", "evals").await;
    assert_eq!(matches, json!({"evals": null}));
    assert_eq!(truncations, json!({"evals": true}));
    let (matches, truncations) = found(&api, "", "abc0", "evals").await;
    assert_eq!(matches["evals"].as_array().unwrap().len(), 20);
    assert_eq!(truncations, json!({"evals": true}));
    // An odd number of hex digits scans the first 20 alone too
    // (provisional, Q139): `abc0001` finds `abc00010`–`abc00013`, not the
    // 21st, `abc00014`.
    let (matches, truncations) = found(&api, "", "abc0001", "evals").await;
    let scanned: Vec<String> = (0x10..0x14)
        .map(|i| format!("abc{i:05x}-0000-0000-0000-000000000000"))
        .collect();
    assert_eq!(matches, json!({ "evals": scanned }));
    assert_eq!(truncations, json!({"evals": true}));
    let (matches, truncations) = found(&api, "", "abc00014", "evals").await;
    assert_eq!(
        matches,
        json!({"evals": ["abc00014-0000-0000-0000-000000000000"]})
    );
    assert_eq!(truncations, json!({"evals": false}));
}

// req: API-002 (under `all`, each context scans its first 20 objects in
// ID order, `true` when it holds more; Q139, recorded `prefix-t-all-late`,
// `prefix-x-all-late`, `prefix-g-all-late`)
#[tokio::test]
async fn prefix_under_all_scans_twenty() {
    let mut ids: Vec<String> = ["ab", "abxxx", "abz", "alpha", "alpine", "beta", "runner"]
        .map(String::from)
        .to_vec();
    ids.extend(t_jobs());
    ids.push("xab".into());
    let store = jobs_store(&ids);
    let api = api(&store);
    let (matches, truncations) = found(&api, "", "t", "all").await;
    let thirteen: Vec<String> = t_jobs().into_iter().take(13).collect();
    assert_eq!(matches["jobs"], json!(thirteen));
    assert_eq!(truncations["jobs"], json!(true));
    let keys: Vec<&String> = matches.as_object().unwrap().keys().collect();
    let mut all = CONTEXTS.to_vec();
    all.sort_unstable();
    assert_eq!(keys, all);
    let (matches, truncations) = found(&api, "", "x", "all").await;
    assert_eq!(matches["jobs"], Value::Null);
    assert_eq!(truncations["jobs"], json!(true));
    let (matches, truncations) = found(&api, "", "g", "all").await;
    assert_eq!(matches["jobs"], Value::Null);
    assert_eq!(truncations["jobs"], json!(true));
    for context in CONTEXTS.iter().filter(|c| **c != "jobs") {
        assert_eq!(matches[context], Value::Null, "{context}");
        assert_eq!(truncations[context], json!(false), "{context}");
    }
    // The jobs alone look up past the scan.
    let (matches, _) = found(&api, "", "x", "jobs").await;
    assert_eq!(matches, json!({"jobs": ["xab"]}));
    // Exactly 20 objects are not truncated.
    let store = jobs_store(&ids[..20]);
    let (_, truncations) = found(&api_of(&store), "", "t", "all").await;
    assert_eq!(truncations["jobs"], json!(false));
}

// req: API-004 (the index is the searched context's table index, the
// highest of them under `all`, 0 for a context ronin does not store; Q138)
#[tokio::test]
async fn the_index_is_the_contexts_table() {
    let mut store = StateStore::new();
    at(&mut store, 3, |t| {
        t.upsert_namespace(Namespace {
            name: "default".into(),
            ..Default::default()
        });
    });
    at(&mut store, 5, |t| t.upsert_job(job("default", "a")));
    at(&mut store, 7, |t| {
        t.upsert_eval(eval("default", &uuid(1), "a"));
    });
    let api = api(&store);
    for (context, want) in [
        ("jobs", 5),
        ("evals", 7),
        ("namespaces", 3),
        ("nodes", 0),
        ("allocs", 0),
        ("deployment", 0),
        ("node_pools", 0),
        ("vars", 0),
        ("plugins", 0),
        ("volumes", 0),
        ("scaling_policy", 0),
        ("host_volumes", 0),
        ("all", 7),
    ] {
        let (_, body) = search(&api, "", &json!({"Prefix": "", "Context": context})).await;
        assert_eq!(body["Index"], json!(want), "{context}");
    }
    // A dropped context still answers its table's index.
    let (_, body) = search(&api, "", &json!({"Prefix": "zz", "Context": "evals"})).await;
    assert_eq!(body["Index"], json!(7));
    assert_eq!(body["Matches"], json!({}));
    // Each table counts under `all`.
    for (index, write) in [
        (
            10,
            Box::new(|t: &mut Txn<'_>| t.upsert_node_pool(NodePool::default()))
                as Box<dyn FnOnce(&mut Txn<'_>)>,
        ),
        (
            11,
            Box::new(|t: &mut Txn<'_>| t.upsert_variable(variable("default", "v"))),
        ),
        (
            12,
            Box::new(|t: &mut Txn<'_>| t.upsert_deployment(deployment("default", &uuid(2)))),
        ),
        (
            13,
            Box::new(|t: &mut Txn<'_>| {
                t.upsert_alloc(ronin_structs::Allocation {
                    id: uuid(3),
                    namespace: "default".into(),
                    ..Default::default()
                });
            }),
        ),
        (
            14,
            Box::new(|t: &mut Txn<'_>| {
                t.upsert_node(ronin_structs::Node {
                    id: uuid(4),
                    ..Default::default()
                });
            }),
        ),
    ] {
        at(&mut store, index, write);
        let (_, body) = search(&api, "", &json!({"Prefix": "", "Context": "all"})).await;
        assert_eq!(body["Index"], json!(index));
    }
    for (context, want) in [
        ("node_pools", 10),
        ("vars", 11),
        ("deployment", 12),
        ("allocs", 13),
        ("nodes", 14),
    ] {
        let (_, body) = search(&api, "", &json!({"Prefix": "", "Context": context})).await;
        assert_eq!(body["Index"], json!(want), "{context}");
    }
}

/// A log that counts the readers the routes take.
#[derive(Debug)]
struct Counting {
    reader: StateReader,
    readers: AtomicUsize,
}

impl ronin_server::log::Log for Counting {
    fn write(
        &self,
        _: ronin_server::commit::Write,
    ) -> ronin_server::worker::BoxFuture<
        '_,
        Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>,
    > {
        Box::pin(async { Err(ronin_server::log::LogError::Halted("read-only".into())) })
    }

    fn reader(&self) -> StateReader {
        self.readers.fetch_add(1, Ordering::SeqCst);
        self.reader.clone()
    }
}

// req: API-002 (a search answers from one state read, Review Focus)
#[tokio::test]
async fn search_reads_one_snapshot() {
    let store = late_store();
    let log = Arc::new(Counting {
        reader: store.reader(),
        readers: AtomicUsize::new(0),
    });
    let api = Api {
        log: log.clone(),
        ..api(&store)
    };
    let r = router(api)
        .oneshot(
            Request::put("/v1/search")
                .body(Body::from(r#"{"Prefix":"","Context":"all"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(log.readers.load(Ordering::SeqCst), 1);
    let body = json_of(r).await;
    assert_eq!(body["Index"], json!(72));
    assert_eq!(body["Matches"]["vars"], json!(["app/db"]));

    // Writes land while searches run: each write at index k replaces the
    // one job by `j<k>`, so an answer whose index and match disagree read
    // two states.
    let mut store = StateStore::new();
    let reader = store.reader();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let done = done.clone();
        std::thread::spawn(move || {
            let mut k = 1_u64;
            while !done.load(Ordering::SeqCst) {
                at(&mut store, k, |t| {
                    t.delete_job("default", &format!("j{:06}", k - 1));
                    t.upsert_job(job("default", &format!("j{k:06}")));
                });
                k += 1;
            }
        })
    };
    let api = Api {
        log: Arc::new(Counting {
            reader,
            readers: AtomicUsize::new(0),
        }),
        ..api_of(&StateStore::new())
    };
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..300 {
        let (_, body) = search(&api, "", &json!({"Prefix": "j", "Context": "jobs"})).await;
        let index = body["Index"].as_u64().unwrap();
        if index > 0 {
            assert_eq!(body["Matches"]["jobs"], json!([format!("j{index:06}")]));
            seen.insert(index);
        }
    }
    done.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert!(seen.len() > 1, "the writes landed between the searches");
}

// req: API-002 (a prefix with pattern characters matches literally, never
// a 500; Review Focus; recorded `prefix-dot-star`, `prefix-bracket`), and a
// variable path with `/`
#[tokio::test]
async fn special_characters_match_literally() {
    let ids: Vec<String> = [".*x", "[a", "\\b", "abc", "a.c", "x*"]
        .map(String::from)
        .to_vec();
    let mut store = jobs_store(&ids);
    at(&mut store, 6, |t| {
        for path in ["app/db", "apple", "app/x/y"] {
            t.upsert_variable(variable("default", path));
        }
    });
    let api = api(&store);
    for (prefix, want) in [
        (".*", json!([".*x"])),
        ("[", json!(["[a"])),
        ("\\", json!(["\\b"])),
        ("a.", json!(["a.c"])),
        ("x*", json!(["x*"])),
        ("*", Value::Null),
        (".", json!([".*x"])),
    ] {
        for context in ["jobs", "all"] {
            let (matches, _) = found(&api, "", prefix, context).await;
            assert_eq!(matches["jobs"], want, "{prefix} over {context}");
        }
    }
    let (matches, _) = found(&api, "", "app/", "vars").await;
    assert_eq!(matches, json!({"vars": ["app/db", "app/x/y"]}));
    let (matches, _) = found(&api, "", "app", "vars").await;
    assert_eq!(matches, json!({"vars": ["app/db", "app/x/y", "apple"]}));
}

// req: API-003 (both search bodies decode as Go decodes them: the fuzzy
// one also reads `Prefix`, the prefix one ignores `Text`; observed on the
// 2.0.7 reference, 2026-12-20)
#[test]
fn both_request_shapes_decode() {
    use ronin_http::search::{Kind, Request, request};
    let body = br#"{"prefix":"p","Text":"t","Context":"jobs","Namespace":"apps"}"#;
    assert_eq!(
        request(body, Kind::Prefix).unwrap(),
        Request {
            prefix: "p".into(),
            text: String::new(),
            context: "jobs".into(),
            namespace: "apps".into(),
        }
    );
    assert_eq!(
        request(body, Kind::Fuzzy).unwrap(),
        Request {
            prefix: "p".into(),
            text: "t".into(),
            context: "jobs".into(),
            namespace: "apps".into(),
        }
    );
    assert_eq!(
        request(br#"{"Text":1}"#, Kind::Prefix).unwrap(),
        Request::default()
    );
    assert_eq!(request(b"null", Kind::Fuzzy).unwrap(), Request::default());
    for (body, kind, want) in [
        (
            &br#"{"Text":1}"#[..],
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Text of type string",
        ),
        (
            br#"{"Prefix":1}"#,
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Prefix of type string",
        ),
        (
            br#"{"Context":1}"#,
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Context of type structs.Context",
        ),
        (
            br#"{"Namespace":1}"#,
            Kind::Fuzzy,
            "json: cannot unmarshal number into Go struct field .Namespace of type string",
        ),
        (
            b"[]",
            Kind::Fuzzy,
            "json: cannot unmarshal array into Go value of type structs.FuzzySearchRequest",
        ),
        (
            br#""x""#,
            Kind::Prefix,
            "json: cannot unmarshal string into Go value of type structs.SearchRequest",
        ),
        (b"", Kind::Fuzzy, "Request body is empty"),
        (b"{", Kind::Prefix, "unexpected EOF"),
    ] {
        assert_eq!(request(body, kind).unwrap_err(), want, "{body:?}");
    }
}

// req: API-002 (the query's namespace wins over the body's; under `*` an
// ID in two namespaces is listed twice; observed on the 2.0.7 reference,
// 2026-12-20)
#[tokio::test]
async fn namespaces_of_the_query_and_the_body() {
    let mut store = StateStore::new();
    at(&mut store, 5, |t| {
        t.upsert_job(job("default", "alpaca"));
        t.upsert_job(job("apps", "alpaca"));
        t.upsert_job(job("apps", "bonly"));
        t.upsert_eval(eval("default", &uuid(1), "alpaca"));
        t.upsert_eval(eval("apps", &uuid(2), "alpaca"));
    });
    let api = api(&store);
    for (query, namespace, prefix, want) in [
        ("?namespace=default", "apps", "b", Value::Null),
        ("?namespace=apps", "default", "b", json!(["bonly"])),
        ("", "apps", "b", json!(["bonly"])),
        ("?namespace=*", "", "al", json!(["alpaca", "alpaca"])),
    ] {
        let body = json!({"Prefix": prefix, "Context": "jobs", "Namespace": namespace});
        let (_, body) = search(&api, query, &body).await;
        assert_eq!(body["Matches"]["jobs"], want, "{query} {namespace}");
    }
    // The duplicates count towards the limit, as do the namespaces' order.
    let (matches, _) = found(&api, "?namespace=*", "", "all").await;
    assert_eq!(matches["jobs"], json!(["alpaca", "alpaca", "bonly"]));
    assert_eq!(matches["evals"], json!([uuid(1), uuid(2)]));
    let (matches, _) = found(&api, "?namespace=*", "000", "evals").await;
    assert_eq!(matches["evals"], json!([uuid(1), uuid(2)]));
    let (matches, _) = found(&api, "?namespace=apps", "000", "evals").await;
    assert_eq!(matches["evals"], json!([uuid(2)]));
}
