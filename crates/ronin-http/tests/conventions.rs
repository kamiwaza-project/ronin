//! Conventions every route shares (API-004, API-008; recorded scenario
//! `conventions.toml`; jobs HTTP API plan H10, Q48–Q54).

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
use common::{SOME_ADDR, recorded, writable_api};
use http_body_util::BodyExt;
use ronin_http::response::pretty_flag;
use ronin_http::{Api, router};
use serde_json::{Value, json};
use tower::ServiceExt;

/// `method uri` with `headers` against `api`.
async fn call(
    api: &Api,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Response {
    let mut request = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    router(api.clone())
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap()
}

async fn bytes(r: Response) -> Vec<u8> {
    r.into_body().collect().await.unwrap().to_bytes().to_vec()
}

/// A recorded raw body, with its addresses made ronin's.
fn raw(step: &str) -> String {
    let body = &recorded("conventions", step)["body"];
    let raw = body.get("body").unwrap_or(body)["raw"].as_str().unwrap();
    raw.replace("<addr>", SOME_ADDR)
}

fn header<'a>(r: &'a Response, name: &str) -> Option<&'a str> {
    r.headers().get(name).map(|v| v.to_str().unwrap())
}

const REGISTER: &str = r#"{"Job": {"ID": "web", "Name": "web", "Type": "batch", "Datacenters": ["*"],
  "TaskGroups": [{"Name": "g", "Count": 1, "Tasks": [{"Name": "t", "Driver": "raw_exec",
  "Config": {"command": "/bin/true"}, "Resources": {"CPU": 50, "MemoryMB": 32}}]}]}}"#;

mod pretty {
    use super::*;

    // req: API-004 (pretty is on when present, unless its value is exactly
    // 0, as recorded)
    #[test]
    fn the_pretty_flag() {
        for on in ["", "true", "false", "FALSE", "f", "no", "00", "1", "-1"] {
            assert!(pretty_flag(Some(on)), "{on:?}");
        }
        assert!(!pretty_flag(None));
        assert!(!pretty_flag(Some("0")));
    }

    // req: API-004 (the recorded pretty bodies: 4-space indent, a trailing
    // newline; =0 is minimized; a JSON string is formatted too)
    #[tokio::test]
    async fn pretty_matches_the_recording() {
        let (api, _log) = writable_api();
        for (uri, step) in [
            ("/v1/status/peers?pretty", "pretty"),
            ("/v1/status/peers?pretty=false", "pretty-false"),
            ("/v1/status/peers?pretty=0", "pretty-zero"),
            ("/v1/status/leader?pretty", "pretty-string"),
        ] {
            let r = call(&api, "GET", uri, &[], "").await;
            assert_eq!(r.status(), StatusCode::OK);
            assert_eq!(
                String::from_utf8(bytes(r).await).unwrap(),
                raw(step),
                "{uri}"
            );
        }
        let empty = call(&api, "GET", "/v1/jobs?pretty", &[], "").await;
        assert_eq!(bytes(empty).await, b"[]\n");
    }

    // req: API-004 (the indent keeps strings with escapes, key order and
    // empty containers; whitespace between tokens is dropped)
    #[test]
    fn indent_keeps_strings_and_order() {
        use ronin_http::conventions::indent;
        let got = indent(br#"{"b":[1,{"a":"x\"],{"}],"c":{},"d":[] ,"e":"\\"}"#);
        let want = "{\n    \"b\": [\n        1,\n        {\n            \"a\": \"x\\\"],{\"\n        }\n    ],\n    \"c\": {},\n    \"d\": [],\n    \"e\": \"\\\\\"\n}\n";
        assert_eq!(String::from_utf8(got).unwrap(), want);
    }

    // req: API-004 (a body that claims JSON but does not parse passes
    // unchanged)
    #[tokio::test]
    async fn broken_json_passes_unchanged() {
        use axum::Router;
        use axum::http::header::CONTENT_TYPE;
        use axum::routing::get;
        let app = Router::new()
            .route(
                "/",
                get(|| async { ([(CONTENT_TYPE, "application/json")], "{") }),
            )
            .layer(axum::middleware::from_fn(ronin_http::conventions::pretty));
        let r = app
            .oneshot(
                Request::builder()
                    .uri("/?pretty")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bytes(r).await, b"{");
    }

    // req: API-004 (writes are formatted too, and keep their index header)
    #[tokio::test]
    async fn pretty_formats_writes() {
        let (api, _log) = writable_api();
        let r = call(&api, "PUT", "/v1/jobs?pretty", &[], REGISTER).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert!(header(&r, "x-nomad-index").is_some());
        let text = String::from_utf8(bytes(r).await).unwrap();
        assert!(text.starts_with("{\n    \"EvalCreateIndex\": "), "{text}");
        assert!(text.ends_with("}\n"));
    }

    // req: API-004 (text errors pass unchanged; the index, leader and
    // next-token headers survive; Content-Length is the new body's)
    #[tokio::test]
    async fn pretty_leaves_text_alone() {
        let (api, _log) = writable_api();
        let r = call(&api, "GET", "/v1/job/gone?pretty", &[], "").await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        assert!(header(&r, "x-nomad-index").is_some());
        assert_eq!(header(&r, "x-nomad-knownleader"), Some("true"));
        assert_eq!(bytes(r).await, raw("pretty-error").as_bytes());
        for id in ["a", "b"] {
            call(
                &api,
                "PUT",
                "/v1/jobs",
                &[],
                &REGISTER.replace("\"web\"", &format!("\"{id}\"")),
            )
            .await;
        }
        let r = call(&api, "GET", "/v1/jobs?pretty&per_page=1", &[], "").await;
        assert_eq!(header(&r, "x-nomad-nexttoken"), Some("b"));
        let length = header(&r, "content-length").map(|l| l.parse::<usize>().unwrap());
        let body = bytes(r).await;
        if let Some(length) = length {
            assert_eq!(length, body.len());
        }
        let list: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["ID"], json!("a"));
    }
}
