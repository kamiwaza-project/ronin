//! A follower forwards requests to the leader (WIRE-004; raft operations
//! plan Q3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::Request;
use common::{bytes, get, text};
use ronin_http::forward::{ERR_NOT_FORWARDED, HEADER_FORWARDED, Local};
use ronin_http::{Api, Forwarder, router};
use ronin_rpc::{ERR_TIMED_OUT, ERR_TOO_LARGE, HttpRequest, HttpResponse, MAX_VALUE};
use ronin_server::worker::BoxFuture;
use ronin_state::StateStore;
use tower::ServiceExt as _;

/// A [`Forwarder`] that records what it forwards and answers `answer`.
#[derive(Debug)]
struct Counting {
    leader: Option<String>,
    answer: Result<HttpResponse, String>,
    seen: Mutex<Vec<HttpRequest>>,
}

impl Forwarder for Counting {
    fn leader(&self) -> Option<String> {
        self.leader.clone()
    }

    fn forward(&self, req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>> {
        self.seen.lock().unwrap().push(req);
        Box::pin(std::future::ready(self.answer.clone()))
    }
}

fn leader_answers(answer: Result<HttpResponse, String>) -> Arc<Counting> {
    Arc::new(Counting {
        leader: Some("10.0.0.1:4647".into()),
        answer,
        seen: Mutex::default(),
    })
}

fn ok(body: &[u8]) -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: vec![
            ("content-type".into(), "application/json".into()),
            ("x-nomad-index".into(), "42".into()),
        ],
        body: body.to_vec(),
    }
}

fn api_with(forwarder: &Arc<Counting>) -> Api {
    Api {
        forwarder: Some(Arc::clone(forwarder) as Arc<dyn Forwarder>),
        ..common::api(&StateStore::new())
    }
}

fn forwarded(f: &Counting) -> usize {
    f.seen.lock().unwrap().len()
}

// req: WIRE-004 (a consistent read on a follower is the leader's answer,
// index and all)
#[tokio::test]
async fn a_consistent_read_is_the_leaders_answer() {
    let f = leader_answers(Ok(ok(b"[]")));
    let r = get(api_with(&f), "/v1/jobs?prefix=a").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-nomad-index"], "42");
    assert_eq!(r.headers()["vary"], "Accept-Encoding");
    assert_eq!(bytes(r).await, b"[]");
    let seen = f.seen.lock().unwrap();
    assert_eq!(seen[0].method, "GET");
    assert_eq!(seen[0].path_and_query, "/v1/jobs?prefix=a");
}

// req: WIRE-004 (a stale read is answered from the local state, with no
// RPC; `stale` set to a Go false is no stale read)
#[tokio::test]
async fn a_stale_read_is_answered_locally() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    for uri in ["/v1/jobs?stale", "/v1/jobs?stale=", "/v1/jobs?stale=true"] {
        let r = get(api_with(&f), uri).await;
        assert_eq!(text(r).await, "[]", "{uri}");
    }
    assert_eq!(forwarded(&f), 0);
    for uri in ["/v1/jobs?stale=false", "/v1/jobs?stale=0"] {
        assert_eq!(text(get(api_with(&f), uri).await).await, "forwarded");
    }
    assert_eq!(forwarded(&f), 2);
}

// req: WIRE-004 (the agent, status, event stream, snapshot, metrics and
// regions routes answer locally; so does all outside /v1/)
#[tokio::test]
async fn local_routes_are_never_forwarded() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    for uri in [
        "/v1/agent/self",
        "/v1/status/leader",
        "/v1/metrics",
        "/v1/regions",
        "/v1/operator/snapshot",
        "/ui/",
        "/v1",
    ] {
        let r = get(api_with(&f), uri).await;
        assert_ne!(bytes(r).await, b"forwarded", "{uri}");
    }
    assert_eq!(forwarded(&f), 0);
    // The event stream would never end; its refused method shows it local.
    let r = router(api_with(&f))
        .oneshot(
            Request::delete("/v1/event/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(text(r).await, "forwarded");
    assert_eq!(forwarded(&f), 0);
    // Not under them: forwarded.
    let r = get(api_with(&f), "/v1/agents").await;
    assert_eq!(text(r).await, "forwarded");
}

// req: WIRE-004 (a request that was forwarded once is answered where it
// arrives, never forwarded again: a write on a server that does not lead
// is the 500 `No cluster leader`)
#[tokio::test]
async fn a_forwarded_request_is_not_forwarded_again() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let (api, _log) = common::writable_api();
    let api = Api {
        forwarder: Some(Arc::clone(&f) as Arc<dyn Forwarder>),
        ..api
    };
    let r = router(api)
        .oneshot(
            Request::put("/v1/system/gc")
                .header(HEADER_FORWARDED, "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, "No cluster leader");
    assert_eq!(forwarded(&f), 0);
}

// req: WIRE-004 (without a known leader the request is answered locally)
#[tokio::test]
async fn without_a_leader_nothing_is_forwarded() {
    let f = Arc::new(Counting {
        leader: None,
        answer: Ok(ok(b"forwarded")),
        seen: Mutex::default(),
    });
    assert_eq!(text(get(api_with(&f), "/v1/jobs").await).await, "[]");
    assert_eq!(forwarded(&f), 0);
}

// req: WIRE-004 (the forwarded request keeps method, path, query, body and
// headers but Host, Connection and Accept-Encoding, and is marked; the
// answer is compressed here as the client asks)
#[tokio::test]
async fn what_is_forwarded_and_what_comes_back() {
    let f = leader_answers(Ok(ok(b"{\"a\":1}")));
    let r = router(api_with(&f))
        .oneshot(
            Request::put("/v1/job/x/plan?pretty=1")
                .header("host", "x")
                .header("connection", "close")
                .header("accept-encoding", "gzip")
                .header("x-nomad-token", "t")
                .header("x-a", "1")
                .header("x-a", "2")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.headers()["content-encoding"], "gzip");
    let mut plain = String::new();
    std::io::Read::read_to_string(
        &mut flate2::read::GzDecoder::new(&bytes(r).await[..]),
        &mut plain,
    )
    .unwrap();
    assert_eq!(plain, "{\"a\":1}");
    let seen = f.seen.lock().unwrap();
    assert_eq!(seen[0].method, "PUT");
    assert_eq!(seen[0].path_and_query, "/v1/job/x/plan?pretty=1");
    assert_eq!(seen[0].body, b"{}");
    let pairs = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    assert_eq!(
        seen[0].headers,
        pairs(&[
            ("x-nomad-token", "t"),
            ("x-a", "1"),
            ("x-a", "2"),
            ("x-ronin-forwarded", "1"),
        ])
    );
}

// req: WIRE-004 (a failed forward is a 500 with its reason)
#[tokio::test]
async fn a_failed_forward_says_why() {
    let f = leader_answers(Err(ERR_TIMED_OUT.into()));
    let r = get(api_with(&f), "/v1/jobs").await;
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, "forwarding to the leader timed out");
}

// req: WIRE-004 (a forwarded answer over 16 MiB is a clear 500)
#[tokio::test]
async fn an_oversized_forwarded_response_is_refused() {
    let f = leader_answers(Ok(ok(&vec![b' '; MAX_VALUE + 1])));
    let r = get(api_with(&f), "/v1/jobs").await;
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, ERR_TOO_LARGE);
    let f = leader_answers(Ok(ok(&vec![b' '; MAX_VALUE])));
    assert_eq!(get(api_with(&f), "/v1/jobs").await.status(), 200);
}

// req: WIRE-004 (a request body over 16 MiB is not forwarded)
#[tokio::test]
async fn an_oversized_request_is_not_forwarded() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let r = router(api_with(&f))
        .oneshot(
            Request::put("/v1/jobs")
                .body(Body::from(vec![b' '; MAX_VALUE + 1]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), 500);
    assert_eq!(text(r).await, ERR_TOO_LARGE);
    assert_eq!(forwarded(&f), 0);
}

// req: WIRE-004 (the leader answers a forwarded request with its own
// routes, as forwarded; one that is no HTTP request is a 400)
#[tokio::test]
async fn the_leader_answers_a_forwarded_request() {
    let f = leader_answers(Ok(ok(b"forwarded")));
    let local = Local::new(api_with(&f));
    let answer = local
        .clone()
        .answer(HttpRequest {
            method: "GET".into(),
            path_and_query: "/v1/jobs?pretty".into(),
            headers: vec![("x-a".into(), "1".into())],
            body: Vec::new(),
        })
        .await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body, b"[]\n");
    assert!(
        answer
            .headers
            .contains(&("x-nomad-index".into(), "0".into())),
        "{answer:?}"
    );
    assert_eq!(forwarded(&f), 0, "never forwarded again");
    let bad = local
        .answer(HttpRequest {
            method: "G E T".into(),
            ..HttpRequest::default()
        })
        .await;
    assert_eq!(bad.status, 400);
    assert_eq!(String::from_utf8(bad.body).unwrap(), "invalid HTTP method");
}

/// A forwarded `GET path`.
fn get_req(path: &str) -> HttpRequest {
    HttpRequest {
        method: "GET".into(),
        path_and_query: path.into(),
        ..HttpRequest::default()
    }
}

// req: WIRE-004 (the leader refuses a forwarded request to a path each
// server answers itself: an endless event stream is never started)
#[tokio::test]
async fn the_leader_refuses_local_only_paths() {
    let local = Local::new(common::api(&StateStore::new()));
    for path in [
        "/v1/event/stream",
        "/v1/operator/snapshot",
        "/v1/agent/self",
        "/v1/status/leader",
        "/ui/",
    ] {
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            local.clone().answer(get_req(path)),
        )
        .await
        .expect("answered at once");
        assert_eq!(answer.status, 400, "{path}");
        assert_eq!(answer.body, ERR_NOT_FORWARDED.as_bytes(), "{path}");
    }
}

// req: WIRE-004 (the leader reads its answer to a forwarded request up to
// 16 MiB: a larger one is the 500 `forwarded request exceeds 16 MiB`)
#[tokio::test]
async fn the_leaders_answer_over_16_mib_is_refused() {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_job(ronin_structs::Job {
        id: "big".into(),
        name: "big".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        meta: Some(
            [("k".to_owned(), "x".repeat(MAX_VALUE))]
                .into_iter()
                .collect(),
        ),
        ..Default::default()
    });
    txn.commit();
    let answer = Local::new(common::api(&store))
        .answer(get_req("/v1/job/big"))
        .await;
    assert_eq!(answer.status, 500);
    assert_eq!(answer.body, ERR_TOO_LARGE.as_bytes());
}
