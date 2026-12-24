//! Conventions every route shares, as the 2.0.7 reference answers them
//! (recorded scenario `conventions.toml`; jobs HTTP API plan H10, Q48–Q54).
//!
//! Outermost first: [`compress`] gzips or deflates what the client accepts
//! and marks every answer `Vary: Accept-Encoding`; [`protocol_and_methods`],
//! on matched paths only, names the HTTP version in `X-Nomad-Protocol` and
//! refuses `HEAD` and any method the path does not take with
//! [`INVALID_METHOD`] (an unknown path is axum's empty 404 without it, and
//! [`bare_method_not_allowed`] does not name the version either);
//! [`pretty`] formats a JSON body with a 4-space indent and a trailing
//! newline, keeping its key order. The middlewares buffer whole bodies.
//! Formatting and compressing run on tokio's blocking pool, so a large
//! answer does not hold up an async worker; a formatted, compressed answer
//! still holds about three times its minimized size in memory while it is
//! built. The event stream (API-007) streams, so it sits outside them all
//! and applies [`compress_answer`] and [`protocol_value`] to its errors
//! only (`crate::events`).

use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::header::{
    ACCEPT_ENCODING, ALLOW, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, LOCATION, VARY,
};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Version};
use axum::middleware::Next;
use axum::response::Response;
use serde::de::IgnoredAny;

use crate::response::{TEXT_PLAIN, pretty_flag};

/// The value of the query parameter `key` in `query`: `Some("")` for a bare
/// key, `None` when it is absent.
#[must_use]
pub fn query_value<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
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
    let formatted = off_worker(move || Formatted {
        indented: serde_json::from_slice::<IgnoredAny>(&bytes)
            .is_ok()
            .then(|| indent(&bytes)),
        original: bytes,
    })
    .await;
    let body = match formatted.indented {
        Some(indented) => {
            parts.headers.remove(CONTENT_LENGTH);
            Body::from(indented)
        }
        None => Body::from(formatted.original),
    };
    Response::from_parts(parts, body)
}

/// A JSON body, and its indented form when it is valid JSON.
#[derive(Default)]
struct Formatted {
    indented: Option<Vec<u8>>,
    original: axum::body::Bytes,
}

/// Runs `work` on tokio's blocking pool, so a large body does not hold up
/// an async worker. `work` does not panic, so it only fails to finish when
/// the runtime shuts down; the answer is then `T`'s default (empty), which
/// no client is left to read.
async fn off_worker<T: Default + Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(work).await.unwrap_or_default()
}

/// A content coding the API compresses with (Q50).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coding {
    /// gzip.
    Gzip,
    /// Raw DEFLATE (RFC 1951), as the reference sends it.
    Deflate,
}

impl Coding {
    fn name(self) -> &'static str {
        match self {
            Self::Gzip => "gzip",
            Self::Deflate => "deflate",
        }
    }
}

/// A q-value in thousandths (`1` → 1000, `0.5` → 500): at most one digit
/// before the point and three after (RFC 9110); anything else is `None`.
fn thousandths(q: &str) -> Option<u32> {
    let (whole, fraction) = q.split_once('.').unwrap_or((q, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.len() != 1 || fraction.len() > 3 || !digits(whole) || !digits(fraction) {
        return None;
    }
    let padded = format!("{whole}{fraction:0<3}");
    padded.parse().ok().filter(|q| *q <= 1000)
}

/// The coding `accept` (the request's `Accept-Encoding` values, joined)
/// asks for (Q50): `gzip` or `deflate`, matched case-sensitively, with
/// their q-values (`q` or `Q`, RFC 9110; default 1; 0 or a malformed q
/// refuses); the highest q
/// wins, gzip on a tie; `*` and other codings are ignored.
#[must_use]
pub fn negotiate(accept: &str) -> Option<Coding> {
    accept
        .split(',')
        .filter_map(|item| {
            let mut parts = item.split(';').map(str::trim);
            let coding = match parts.next() {
                Some("gzip") => Coding::Gzip,
                Some("deflate") => Coding::Deflate,
                _ => return None,
            };
            let q = parts
                .filter_map(|p| p.split_once('='))
                .find(|(name, _)| name.trim().eq_ignore_ascii_case("q"))
                .map_or(Some(1000), |(_, v)| thousandths(v.trim()))
                .unwrap_or(0);
            (q > 0).then_some((q, coding == Coding::Gzip, coding))
        })
        .max_by_key(|(q, gzip, _)| (*q, *gzip))
        .map(|(_, _, coding)| coding)
}

/// `bytes` compressed with `coding`.
fn compressed(coding: Coding, bytes: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let level = flate2::Compression::default();
    // Writing into a Vec cannot fail.
    match coding {
        Coding::Gzip => {
            let mut e = flate2::write::GzEncoder::new(Vec::new(), level);
            let _ = e.write_all(bytes);
            e.finish().unwrap_or_default()
        }
        Coding::Deflate => {
            let mut e = flate2::write::DeflateEncoder::new(Vec::new(), level);
            let _ = e.write_all(bytes);
            e.finish().unwrap_or_default()
        }
    }
}

/// The coding the request's `Accept-Encoding` values ask for (Q50).
#[must_use]
pub fn accepted_coding(headers: &HeaderMap) -> Option<Coding> {
    let accept = headers
        .get_all(ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect::<Vec<_>>()
        .join(",");
    negotiate(&accept)
}

/// Compresses every answer the request accepts compressed, and marks every
/// answer `Vary: Accept-Encoding` (Q50).
pub async fn compress(request: Request, next: Next) -> Response {
    let coding = accepted_coding(request.headers());
    let response = next.run(request).await;
    compress_answer(coding, response).await
}

/// `response` marked `Vary: Accept-Encoding` and, with a `coding`,
/// compressed in full (what [`compress`] does to every answer).
pub async fn compress_answer(coding: Option<Coding>, mut response: Response) -> Response {
    // An answer that names its own `Vary` keeps it (variables answers,
    // docs/protocol/http-api.md, Variables, `Vary`).
    response
        .headers_mut()
        .entry(VARY)
        .or_insert(HeaderValue::from_static("Accept-Encoding"));
    let Some(coding) = coding else {
        return response;
    };
    let (mut parts, body) = response.into_parts();
    // Answers are built in memory, so reading them back cannot fail.
    let bytes = to_bytes(body, usize::MAX).await.unwrap_or_default();
    let body = off_worker(move || compressed(coding, &bytes)).await;
    parts.headers.remove(CONTENT_LENGTH);
    // A gzipped snapshot loses its type (recorded `save-gzip`, plan Q100).
    if parts
        .headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        == Some(crate::snapshot::SNAPSHOT_TYPE)
    {
        parts.headers.remove(CONTENT_TYPE);
    }
    parts
        .headers
        .insert(CONTENT_ENCODING, HeaderValue::from_static(coding.name()));
    Response::from_parts(parts, Body::from(body))
}

/// The header naming the request's HTTP version on every answer (Q53).
pub const HEADER_PROTOCOL: &str = "x-nomad-protocol";

/// The answer to a bare path prefix (`/v1/job`): 307 to the prefix with
/// `/`, the query kept. `GET` and `HEAD` carry Go's link text as
/// `text/html`, other methods nothing (recorded steps `redirect-*`, plan
/// Q65). It runs outside the route layer: no `X-Nomad-Protocol`.
pub async fn redirect(request: Request) -> Response {
    let uri = request.uri();
    let location = match uri.query() {
        Some(query) => format!("{}/?{query}", uri.path()),
        None => format!("{}/", uri.path()),
    };
    redirect_to(request.method(), &location)
}

/// A 307 to `location` as Go's mux sends it: `GET` and `HEAD` carry the
/// link text as `text/html`, other methods nothing (recorded steps
/// `redirect-*`, `path-double-slash`).
pub fn redirect_to(method: &Method, location: &str) -> Response {
    let link = matches!(*method, Method::GET | Method::HEAD);
    let mut response = if link {
        Response::new(Body::from(format!(
            "<a href=\"{}\">Temporary Redirect</a>.\n\n",
            html_escaped(location)
        )))
    } else {
        Response::new(Body::empty())
    };
    *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    if link {
        response.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
    }
    // A request path and query are visible ASCII, so a valid header value.
    response.headers_mut().extend(
        HeaderValue::from_str(location)
            .ok()
            .map(|value| (LOCATION, value)),
    );
    response
}

/// `text` with `&`, `<`, `>`, `"` and `'` escaped as Go's HTML escaping
/// does.
#[must_use]
pub fn html_escaped(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// Takes away the `Allow` header axum puts on a 405: the reference
/// answers without one (recorded steps `options-jobs`, `method-refused*`).
pub async fn without_allow(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response.headers_mut().remove(ALLOW);
    response
}

/// The text of a refused method's 405 (recorded).
pub const INVALID_METHOD: &str = "Invalid method";

/// The recorded 405: text/plain [`INVALID_METHOD`], no `Allow`.
#[must_use]
pub fn invalid_method() -> Response {
    let mut refused = Response::new(Body::from(INVALID_METHOD));
    *refused.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
    refused
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_PLAIN));
    refused
}

/// The 404 `Invalid method` some operator routes answer for a method
/// they do not take, where others answer the 405 (recorded `peer-get`,
/// `autopilot-post`, `autopilot-delete`; plan Q103, Q104).
pub async fn invalid_method_not_found() -> Response {
    let mut refused = invalid_method();
    *refused.status_mut() = StatusCode::NOT_FOUND;
    refused
}

/// The bare 405 with an empty body some operator routes answer (recorded
/// `raft-configuration-put`; plan Q103).
pub async fn bare_method_not_allowed() -> Response {
    let mut refused = Response::new(Body::empty());
    *refused.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
    refused.extensions_mut().insert(Deliberate);
    refused
}

/// Marks a 405 a handler answers on purpose, which
/// [`protocol_and_methods`] keeps as it is.
#[derive(Debug, Clone, Copy)]
struct Deliberate;

/// The [`HEADER_PROTOCOL`] value naming `version` (`HTTP/1.1`).
#[must_use]
pub fn protocol_value(version: Version) -> HeaderValue {
    HeaderValue::from_str(&format!("{version:?}"))
        .unwrap_or_else(|_| HeaderValue::from_static("HTTP/1.1"))
}

/// On a matched path (a route layer): adds [`HEADER_PROTOCOL`] to every
/// answer but [`bare_method_not_allowed`], and refuses `HEAD` (which axum
/// would answer from `GET`) and every method the path does not take with
/// [`invalid_method`] (Q53, Q54; recorded steps `head-*`, `options-jobs`,
/// `method-refused*`). hyper drops a HEAD answer's body and keeps its
/// length. A refused method keeps the `Vary` lines the path's own layers set
/// (the variables routes' `Origin`, recorded `list-delete`).
pub async fn protocol_and_methods(request: Request, next: Next) -> Response {
    let protocol = protocol_value(request.version());
    let mut response = if request.method() == Method::HEAD {
        invalid_method()
    } else {
        let response = next.run(request).await;
        if response.status() == StatusCode::METHOD_NOT_ALLOWED
            && response.extensions().get::<Deliberate>().is_none()
        {
            let mut refused = invalid_method();
            for vary in response.headers().get_all(VARY) {
                refused.headers_mut().append(VARY, vary.clone());
            }
            refused
        } else {
            response
        }
    };
    // The bare 405 does not name it (recorded `noleader-raft-configuration-put`).
    if response.extensions().get::<Deliberate>().is_none() {
        response.headers_mut().insert(HEADER_PROTOCOL, protocol);
    }
    response
}
