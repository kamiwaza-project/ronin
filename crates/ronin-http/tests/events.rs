//! `/v1/event/stream` (API-007; recorded scenario `events.toml`; jobs HTTP
//! API plan H18, Q111, Q115, Q116).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use common::{recorded, send, text, writable_api, writable_api_with_pools};
use http_body_util::BodyExt;
use ronin_http::Api;
use ronin_http::events::{ERR_INDEX_NEGATIVE, ERR_NO_BROKER, HEARTBEAT};
use ronin_server::log::Log;
use serde_json::{Value, json};
use tower::ServiceExt;

/// `GET uri` against `api`, with the extra `headers`.
async fn open_with(api: &Api, uri: &str, headers: &[(&str, &str)]) -> Response {
    let mut request = Request::get(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    ronin_http::router(api.clone())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

/// `GET uri` against `api`.
async fn open(api: &Api, uri: &str) -> Response {
    open_with(api, uri, &[]).await
}

/// The next line of a stream, waiting at most `wait`; `None` when none
/// came. Every chunk is one whole line.
async fn line_within(body: &mut Body, wait: Duration) -> Option<String> {
    let frame = tokio::time::timeout(wait, body.frame()).await.ok()?;
    let data = frame.unwrap().unwrap().into_data().unwrap();
    let line = String::from_utf8(data.to_vec()).unwrap();
    let text = line.strip_suffix('\n').expect("a line ends with a newline");
    assert!(!text.contains('\n'), "one line per chunk: {line:?}");
    Some(text.to_owned())
}

/// The next line of a stream.
async fn line(body: &mut Body) -> String {
    line_within(body, Duration::from_secs(5))
        .await
        .expect("a line")
}

/// Every line a stream sends until it is quiet for a second.
async fn lines_until_quiet(body: &mut Body) -> Vec<String> {
    let mut lines = Vec::new();
    while let Some(l) = line_within(body, Duration::from_secs(1)).await {
        lines.push(l);
    }
    lines
}

/// The job the `events` scenario registers, in `namespace`.
fn job(id: &str, namespace: &str) -> Value {
    json!({"Job": {
        "ID": id, "Name": id, "Type": "service", "Namespace": namespace,
        "Datacenters": ["*"], "NodePool": "empty",
        "TaskGroups": [{"Name": "g", "Count": 1, "Tasks": [{
            "Name": "t", "Driver": "raw_exec",
            "Config": {"command": "/bin/sleep", "args": ["3600"]},
            "Resources": {"CPU": 50, "MemoryMB": 32}
        }]}]
    }})
}

async fn write_ok(api: &Api, method: &str, uri: &str, body: &Value) {
    let r = send(api.clone(), method, uri, body).await;
    assert_eq!(r.status(), StatusCode::OK, "{method} {uri}");
}

/// An API whose buffer holds: the pool `empty` (index 2, after the
/// bootstrapped pools); the job `cf` in `default` and its evaluation
/// (index 3); the job `co` in `other` and its evaluation (index 5; the
/// namespace write at 4 emits nothing).
async fn written() -> Api {
    let (api, _log) = writable_api_with_pools();
    write_ok(&api, "PUT", "/v1/node/pools", &json!({"Name": "empty"})).await;
    write_ok(&api, "PUT", "/v1/jobs", &job("cf", "default")).await;
    write_ok(&api, "PUT", "/v1/namespace", &json!({"Name": "other"})).await;
    write_ok(&api, "PUT", "/v1/jobs", &job("co", "other")).await;
    api
}

/// The events a stream from `query` sends, as `(Topic, Key, Namespace)`
/// with the first filter key, after its first `{}`.
async fn events_of(api: &Api, query: &str) -> Vec<(String, String, String, String)> {
    let r = open(api, &format!("/v1/event/stream?{query}")).await;
    assert_eq!(r.status(), StatusCode::OK, "{query}");
    let mut body = r.into_body();
    let lines = lines_until_quiet(&mut body).await;
    assert_eq!(lines.first().map(String::as_str), Some("{}"), "{query}");
    let mut events = Vec::new();
    for l in &lines[1..] {
        let frame: Value = serde_json::from_str(l).unwrap();
        let es = frame["Events"].as_array().unwrap();
        assert!(!es.is_empty(), "a frame without events: {l}");
        for e in es {
            assert_eq!(e["Index"], frame["Index"]);
            events.push((
                e["Topic"].as_str().unwrap().to_owned(),
                e["Key"].as_str().unwrap().to_owned(),
                e["Namespace"].as_str().unwrap().to_owned(),
                e["FilterKeys"][0].as_str().unwrap_or_default().to_owned(),
            ));
        }
    }
    events
}

/// `(Topic, Key or first filter key)` of `events`, for short expectations.
fn short(events: &[(String, String, String, String)]) -> Vec<(String, String)> {
    events
        .iter()
        .map(|(topic, key, _, filter)| {
            let key = if topic == "Evaluation" { filter } else { key };
            (topic.clone(), key.clone())
        })
        .collect()
}

fn pairs(want: &[(&str, &str)]) -> Vec<(String, String)> {
    want.iter()
        .map(|(t, k)| ((*t).to_owned(), (*k).to_owned()))
        .collect()
}

// req: API-007 (the recorded answer: 200, its headers, `{}` first, and a
// registration's two frames as lines)
#[tokio::test]
async fn the_stream_answer() {
    let (api, _log) = writable_api_with_pools();
    write_ok(&api, "PUT", "/v1/node/pools", &json!({"Name": "empty"})).await;
    let r = open(&api, "/v1/event/stream?index=99").await;
    let want = recorded("events", "from-register");
    assert_eq!(r.status(), StatusCode::OK);
    for name in ["content-type", "cache-control", "vary"] {
        assert_eq!(
            r.headers()[name],
            want["headers"][name].as_str().unwrap(),
            "{name}"
        );
    }
    for name in [
        "x-nomad-index",
        "x-nomad-knownleader",
        "x-nomad-protocol",
        "content-length",
        "content-encoding",
    ] {
        assert!(r.headers().get(name).is_none(), "{name}");
    }
    let mut body = r.into_body();
    assert_eq!(line(&mut body).await, "{}");
    // The pool's frame is the newest below 99.
    let pool: Value = serde_json::from_str(&line(&mut body).await).unwrap();
    assert_eq!(pool["Events"][0]["Topic"], "NodePool");
    let index = pool["Index"].as_u64().unwrap();
    write_ok(&api, "PUT", "/v1/jobs", &job("cf", "default")).await;
    let job_frame: Value = serde_json::from_str(&line(&mut body).await).unwrap();
    let eval_frame: Value = serde_json::from_str(&line(&mut body).await).unwrap();
    let keys = |v: &Value| -> Vec<String> { v.as_object().unwrap().keys().cloned().collect() };
    assert_eq!(keys(&job_frame), ["Events", "Index"]);
    assert_eq!(job_frame["Index"], index + 1);
    assert_eq!(job_frame["Events"][0]["Topic"], "Job");
    assert_eq!(job_frame["Events"][0]["Type"], "JobRegistered");
    assert_eq!(job_frame["Events"][0]["Key"], "cf");
    assert_eq!(job_frame["Events"][0]["Payload"]["Job"]["ID"], "cf");
    assert_eq!(eval_frame["Index"], index + 1);
    assert_eq!(eval_frame["Events"][0]["Topic"], "Evaluation");
    assert_eq!(eval_frame["Events"][0]["FilterKeys"], json!(["cf", ""]));
}

// req: API-007 (heartbeats: `{}` at once, then every 30 s from the
// opening, whether frames came or not)
#[tokio::test(start_paused = true)]
async fn heartbeats_every_thirty_seconds() {
    assert_eq!(HEARTBEAT, Duration::from_secs(30));
    let (api, _log) = writable_api();
    let start = tokio::time::Instant::now();
    let mut body = open(&api, "/v1/event/stream").await.into_body();
    assert_eq!(line(&mut body).await, "{}");
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(
        line_within(&mut body, Duration::from_secs(29)).await,
        None,
        "nothing before 30 s"
    );
    assert_eq!(line(&mut body).await, "{}");
    assert_eq!(start.elapsed(), Duration::from_secs(30));
    let third = line_within(&mut body, Duration::from_secs(31)).await;
    assert_eq!(third.as_deref(), Some("{}"));
    assert_eq!(start.elapsed(), Duration::from_secs(60));
}

// req: API-007 (neither `Accept-Encoding: gzip` nor `pretty` changes the
// stream)
#[tokio::test(start_paused = true)]
async fn stream_is_neither_compressed_nor_pretty() {
    let api = written().await;
    let r = open_with(
        &api,
        "/v1/event/stream?pretty&index=1",
        &[("accept-encoding", "gzip, deflate")],
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(r.headers().get("content-encoding").is_none());
    assert_eq!(r.headers()["vary"], "Accept-Encoding");
    let mut body = r.into_body();
    let lines = lines_until_quiet(&mut body).await;
    assert_eq!(lines[0], "{}");
    let pool: Value = serde_json::from_str(&lines[1]).unwrap();
    assert_eq!(pool["Events"][0]["Topic"], "NodePool");
    assert!(lines[1].starts_with(r#"{"Events":[{"FilterKeys":null,"Index":2,"Key":"empty""#));
}

// req: API-007 (the `topic` filter: `Topic:Key`, keys matching `Key` or
// `FilterKeys`, `*`, case-sensitive topics, repeated topics adding up)
#[tokio::test(start_paused = true)]
async fn topic_filters() {
    let api = written().await;
    let all = pairs(&[("NodePool", "empty"), ("Job", "cf"), ("Evaluation", "cf")]);
    assert_eq!(
        short(&events_of(&api, "topic=Job:cf").await),
        pairs(&[("Job", "cf")])
    );
    let evals = events_of(&api, "topic=Evaluation:cf").await;
    assert_eq!(short(&evals), pairs(&[("Evaluation", "cf")]));
    assert_ne!(evals[0].1, "cf", "matched through FilterKeys, not Key");
    assert_eq!(short(&events_of(&api, "topic=*:*").await), all);
    assert_eq!(short(&events_of(&api, "").await), all);
    assert_eq!(
        short(&events_of(&api, "topic=Job:*").await),
        pairs(&[("Job", "cf")])
    );
    assert_eq!(
        short(&events_of(&api, "topic=Job").await),
        pairs(&[("Job", "cf")])
    );
    assert_eq!(
        short(&events_of(&api, "topic=*:cf").await),
        pairs(&[("Job", "cf"), ("Evaluation", "cf")])
    );
    assert_eq!(events_of(&api, "topic=job").await, vec![]);
    assert_eq!(events_of(&api, "topic=Job:nope").await, vec![]);
    assert_eq!(events_of(&api, "topic=Evaluation:nope").await, vec![]);
    assert_eq!(events_of(&api, "topic=").await, vec![]);
    assert_eq!(
        short(&events_of(&api, "topic=Job&topic=NodePool").await),
        pairs(&[("NodePool", "empty"), ("Job", "cf")])
    );
    // An empty key matches the evaluation's empty deployment ID (observed).
    assert_eq!(
        short(&events_of(&api, "topic=*:").await),
        pairs(&[("Evaluation", "cf")])
    );
}

// req: API-007 (the `namespace` filter: `default` by default, `*` for all,
// pool events in every namespace, an unknown namespace no error, the first
// value deciding)
#[tokio::test(start_paused = true)]
async fn namespace_filters() {
    let api = written().await;
    let default = pairs(&[("NodePool", "empty"), ("Job", "cf"), ("Evaluation", "cf")]);
    assert_eq!(short(&events_of(&api, "namespace=default").await), default);
    assert_eq!(short(&events_of(&api, "namespace=").await), default);
    assert_eq!(
        short(&events_of(&api, "namespace=other").await),
        pairs(&[("NodePool", "empty"), ("Job", "co"), ("Evaluation", "co")])
    );
    assert_eq!(
        short(&events_of(&api, "namespace=nope").await),
        pairs(&[("NodePool", "empty")])
    );
    let every = events_of(&api, "namespace=*").await;
    assert_eq!(
        short(&every),
        pairs(&[
            ("NodePool", "empty"),
            ("Job", "cf"),
            ("Evaluation", "cf"),
            ("Job", "co"),
            ("Evaluation", "co"),
        ])
    );
    assert_eq!(every[0].2, "");
    assert_eq!(every[3].2, "other");
    assert_eq!(
        short(&events_of(&api, "namespace=nope&namespace=default").await),
        pairs(&[("NodePool", "empty")])
    );
}

// req: API-007 (the `index` filter: the first frame at it, else the newest
// below it, else the oldest)
#[tokio::test(start_paused = true)]
async fn index_starts_the_stream() {
    let api = written().await;
    let ns = "namespace=*";
    let topics = |events: Vec<(String, String, String, String)>| short(&events);
    assert_eq!(
        topics(events_of(&api, &format!("{ns}&index=3")).await),
        pairs(&[
            ("Job", "cf"),
            ("Evaluation", "cf"),
            ("Job", "co"),
            ("Evaluation", "co")
        ])
    );
    assert_eq!(
        topics(events_of(&api, &format!("{ns}&index=100")).await),
        pairs(&[("Evaluation", "co")])
    );
    assert_eq!(events_of(&api, &format!("{ns}&index=0")).await.len(), 5);
    assert_eq!(events_of(&api, &format!("{ns}&index=")).await.len(), 5);
    // A sign is Go's `strconv.Atoi` (`%2B` is `+`).
    assert_eq!(events_of(&api, &format!("{ns}&index=%2B5")).await.len(), 2);
    // No frame at 4: the newest below it.
    assert_eq!(events_of(&api, &format!("{ns}&index=4")).await.len(), 3);
    assert_eq!(events_of(&api, &format!("{ns}&index=-0")).await.len(), 5);
    // Of repeated values the first decides.
    assert_eq!(
        events_of(&api, &format!("{ns}&index=5&index=abc"))
            .await
            .len(),
        2
    );
}

/// The status and text of `GET /v1/event/stream?{query}`; a stream that
/// does not end is reported, not waited for.
async fn refused(api: &Api, query: &str) -> (StatusCode, String) {
    let r = open(api, &format!("/v1/event/stream?{query}")).await;
    let status = r.status();
    let body = tokio::time::timeout(Duration::from_secs(2), text(r))
        .await
        .unwrap_or_else(|_| "<a stream>".to_owned());
    (status, body)
}

fn atoi(value: &str, reason: &str) -> String {
    format!("Unable to parse index: strconv.Atoi: parsing \"{value}\": {reason}")
}

// req: API-007 (the recorded 400s of `topic` and `index`, Go's
// `strconv.Atoi` texts, a negative index refused)
#[tokio::test]
async fn filter_errors() {
    let (api, _log) = writable_api();
    let bad = StatusCode::BAD_REQUEST;
    let recorded_text = |step: &str| {
        recorded("events", step)["body"]["text"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(
        refused(&api, "topic=Job:cf:x").await,
        (bad, recorded_text("topic-two-colons"))
    );
    assert_eq!(
        refused(&api, "topic=Job:a:b").await,
        (
            bad,
            "Invalid topic query: error parsing topics: Invalid key value pair for topic, topic: Job:a:b"
                .to_owned()
        )
    );
    assert_eq!(
        refused(&api, "topic=Job&topic=a:b:").await.1,
        "Invalid topic query: error parsing topics: Invalid key value pair for topic, topic: a:b:"
    );
    assert_eq!(
        refused(&api, "index=abc").await,
        (bad, recorded_text("index-not-a-number"))
    );
    // `+` in a query is a space (observed: `parsing " 1"`).
    assert_eq!(
        refused(&api, "index=+1").await,
        (bad, atoi(" 1", "invalid syntax"))
    );
    for (value, reason) in [
        ("99999999999999999999", "value out of range"),
        ("-99999999999999999999", "value out of range"),
        ("9223372036854775808", "value out of range"),
        ("-9223372036854775809", "value out of range"),
        ("1_0", "invalid syntax"),
        ("-", "invalid syntax"),
        ("%2B", "invalid syntax"),
        ("1a", "invalid syntax"),
        // Observed: the digits are read as a u64 first.
        ("99999999999999999999x", "value out of range"),
        ("18446744073709551616x", "value out of range"),
        ("9999999999999999999x", "invalid syntax"),
        ("9223372036854775808x", "invalid syntax"),
        ("18446744073709551615", "value out of range"),
        ("1234567890123456789x", "invalid syntax"),
        ("%22", "invalid syntax"),
    ] {
        let shown = match value {
            "%2B" => "+",
            "%22" => "\\\"",
            v => v,
        };
        assert_eq!(
            refused(&api, &format!("index={value}")).await,
            (bad, atoi(shown, reason)),
            "{value}"
        );
    }
    for value in ["-1", "-9223372036854775808"] {
        assert_eq!(
            refused(&api, &format!("index={value}")).await,
            (bad, ERR_INDEX_NEGATIVE.to_owned()),
            "{value}"
        );
    }
    assert_eq!(
        ERR_INDEX_NEGATIVE,
        "Unable to parse index: must not be negative"
    );
    // The index is read first, then the topics.
    assert_eq!(
        refused(&api, "topic=a:b:c&index=x").await.1,
        atoi("x", "invalid syntax")
    );
    for ok in ["index=%2B1", "index=9223372036854775807", "index=0001"] {
        let r = open(&api, &format!("/v1/event/stream?{ok}")).await;
        assert_eq!(r.status(), StatusCode::OK, "{ok}");
    }
    // Errors follow the shared conventions: compressed when asked, with the
    // protocol header (observed).
    let r = open_with(
        &api,
        "/v1/event/stream?index=abc",
        &[("accept-encoding", "gzip")],
    )
    .await;
    assert_eq!(r.status(), bad);
    assert_eq!(r.headers()["content-encoding"], "gzip");
    assert_eq!(r.headers()["content-type"], "text/plain; charset=utf-8");
    assert_eq!(r.headers()["vary"], "Accept-Encoding");
    assert_eq!(r.headers()["x-nomad-protocol"], "HTTP/1.1");
}

// req: API-007 (a client that hangs up unsubscribes: a thousand short
// streams leave no subscriber)
#[tokio::test]
async fn a_dropped_stream_unsubscribes() {
    let (api, log) = writable_api();
    let broker = log.events().unwrap();
    assert_eq!(broker.subscribers(), 0);
    let mut body = open(&api, "/v1/event/stream").await.into_body();
    assert_eq!(line(&mut body).await, "{}");
    assert_eq!(broker.subscribers(), 1);
    drop(body);
    assert_eq!(broker.subscribers(), 0);
    for i in 0..1000 {
        let r = open(&api, "/v1/event/stream").await;
        if i % 2 == 0 {
            let mut body = r.into_body();
            assert_eq!(line(&mut body).await, "{}");
        }
    }
    assert_eq!(broker.subscribers(), 0);
}

// req: API-007 (`PUT`, `POST`, `DELETE` and `HEAD` are the recorded 405)
#[tokio::test]
async fn the_refused_stream_methods() {
    let (api, log) = writable_api();
    for (method, step) in [
        ("PUT", Some("put")),
        ("POST", Some("post")),
        ("DELETE", Some("delete")),
        ("HEAD", None),
        ("OPTIONS", None),
    ] {
        let r = ronin_http::router(api.clone())
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri("/v1/event/stream")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert!(r.headers().get("allow").is_none(), "{method}");
        assert_eq!(r.headers()["content-type"], "text/plain; charset=utf-8");
        assert_eq!(r.headers()["vary"], "Accept-Encoding");
        assert_eq!(r.headers()["x-nomad-protocol"], "HTTP/1.1");
        if let Some(step) = step {
            let want = recorded("events", step);
            assert_eq!(r.status().as_u16(), want["status"]);
            assert_eq!(text(r).await, want["body"]["raw"].as_str().unwrap());
        }
    }
    assert_eq!(log.events().unwrap().subscribers(), 0);
}

// req: API-007 (a log without an event broker: 500, Q116)
#[tokio::test]
async fn no_broker_is_a_500() {
    let api = common::api(&ronin_state::StateStore::new());
    assert!(api.log.events().is_none());
    let r = open(&api, "/v1/event/stream").await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(r.headers()["content-type"], "text/plain; charset=utf-8");
    assert_eq!(text(r).await, ERR_NO_BROKER);
    assert_eq!(ERR_NO_BROKER, "event broker is not enabled");
    // The filters are read first.
    assert_eq!(
        refused(&api, "index=x").await,
        (StatusCode::BAD_REQUEST, atoi("x", "invalid syntax"))
    );
}

// req: API-007 (a closed broker ends an open stream's body, so the server's
// graceful shutdown does not wait for it forever)
#[tokio::test]
async fn a_closed_broker_ends_the_stream() {
    let (api, log) = writable_api();
    let broker = log.events().unwrap();
    let mut body = open(&api, "/v1/event/stream").await.into_body();
    assert_eq!(line(&mut body).await, "{}");
    broker.close();
    let end = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("the body ends");
    assert!(end.is_none(), "no more lines");
    assert_eq!(broker.subscribers(), 0);
}

// req: API-002 (a dispatched child's payload: `GET /v1/job/:id` shows it
// decoded, and `null` without one; `/versions` and the event stream show
// the stored snappy block: recorded `backlog` `child-hello`, `child-none`,
// `child-hello-versions`, `payload-events`; plan Q133)
#[tokio::test]
async fn a_payload_reads_decoded() {
    let (api, _log) = writable_api_with_pools();
    write_ok(&api, "PUT", "/v1/node/pools", &json!({"Name": "empty"})).await;
    let mut parent = job("pj", "default");
    parent["Job"]["Type"] = json!("batch");
    parent["Job"]["ParameterizedJob"] = json!({"Payload": "optional"});
    write_ok(&api, "PUT", "/v1/jobs", &parent).await;
    let dispatch = async |body: Value| {
        let r = send(api.clone(), "POST", "/v1/job/pj/dispatch", &body).await;
        assert_eq!(r.status(), StatusCode::OK, "{body}");
        common::json_of(r).await["DispatchedJobID"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let hello = dispatch(json!({"Payload": "aGVsbG8="})).await;
    // The test API's IDs are not random: a template tells them apart.
    let none = dispatch(json!({"IdPrefixTemplate": "none"})).await;
    assert_ne!(hello, none);
    let read = async |uri: String| {
        let r = send(api.clone(), "GET", &uri, &Value::Null).await;
        assert_eq!(r.status(), StatusCode::OK, "{uri}");
        common::json_of(r).await
    };
    let path = |id: &str| format!("/v1/job/{}", id.replace('/', "%2F"));
    assert_eq!(read(path(&hello)).await["Payload"], "aGVsbG8=");
    assert_eq!(read(path(&none)).await["Payload"], Value::Null);
    let versions = read(format!("{}/versions", path(&hello))).await;
    assert_eq!(versions["Versions"][0]["Payload"], "BRBoZWxsbw==");
    let versions = read(format!("{}/versions", path(&none))).await;
    assert_eq!(versions["Versions"][0]["Payload"], "AA==");
    let r = open(&api, "/v1/event/stream?index=1&topic=Job").await;
    let mut body = r.into_body();
    let mut streamed = std::collections::BTreeMap::new();
    for l in lines_until_quiet(&mut body).await.iter().skip(1) {
        let frame: Value = serde_json::from_str(l).unwrap();
        for e in frame["Events"].as_array().unwrap() {
            streamed.insert(
                e["Key"].as_str().unwrap().to_owned(),
                e["Payload"]["Job"]["Payload"].clone(),
            );
        }
    }
    assert_eq!(streamed[&hello], "BRBoZWxsbw==");
    assert_eq!(streamed[&none], "AA==");
}
