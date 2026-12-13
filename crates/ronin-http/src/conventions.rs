//! Conventions every route shares, as the 2.0.7 reference answers them
//! (recorded scenario `conventions.toml`; jobs HTTP API plan H10, Q48–Q54).
//!
//! `pretty` formats a JSON body with a 4-space indent and a trailing
//! newline, keeping its key order; any other body passes unchanged.

use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::middleware::Next;
use axum::response::Response;
use serde::de::IgnoredAny;

use crate::response::pretty_flag;

/// The value of the query parameter `key` in `query`: `Some("")` for a bare
/// key, `None` when it is absent.
fn query_value<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    query?
        .split('&')
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v)
}

/// `json` (valid, minimized or not) indented by 4 spaces, with a trailing
/// newline; strings and key order are kept as they are, and empty
/// containers stay `[]` and `{}`.
#[must_use]
pub fn indent(json: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(json.len() * 2);
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut bytes = json.iter().copied().peekable();
    let newline = |out: &mut Vec<u8>, depth: usize| {
        out.push(b'\n');
        out.extend(std::iter::repeat_n(b' ', depth * 4));
    };
    while let Some(b) = bytes.next() {
        if in_string {
            out.push(b);
            match (escaped, b) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => {
                in_string = true;
                out.push(b);
            }
            b'{' | b'[' => {
                out.push(b);
                let close = if b == b'{' { b'}' } else { b']' };
                if bytes.peek() == Some(&close) {
                    // An empty container stays on one line.
                    out.push(close);
                    bytes.next();
                } else {
                    depth += 1;
                    newline(&mut out, depth);
                }
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                newline(&mut out, depth);
                out.push(b);
            }
            b',' => {
                out.push(b);
                newline(&mut out, depth);
            }
            b':' => out.extend_from_slice(b": "),
            b if b.is_ascii_whitespace() => {}
            b => out.push(b),
        }
    }
    out.push(b'\n');
    out
}

/// Formats a JSON answer when the request asks for `pretty` (Q48, Q49).
pub async fn pretty(request: Request, next: Next) -> Response {
    let wanted = pretty_flag(query_value(request.uri().query(), "pretty"));
    let response = next.run(request).await;
    let json = response
        .headers()
        .get(CONTENT_TYPE)
        .is_some_and(|t| t.as_bytes().starts_with(b"application/json"));
    if !wanted || !json {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    // Answers are built in memory, so reading them back cannot fail.
    let bytes = to_bytes(body, usize::MAX).await.unwrap_or_default();
    let body = if serde_json::from_slice::<IgnoredAny>(&bytes).is_ok() {
        parts.headers.remove(CONTENT_LENGTH);
        Body::from(indent(&bytes))
    } else {
        Body::from(bytes)
    };
    Response::from_parts(parts, body)
}
