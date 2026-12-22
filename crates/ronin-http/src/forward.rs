//! Forwarding to the leader (WIRE-004; raft operations plan Q3, Q4).
//!
//! On a server that does not lead, [`forward`] hands a request to the
//! leader through the [`Forwarder`] when all of these hold:
//!
//! - it is under `/v1/`;
//! - it is no stale read: `stale` is absent or a Go false (`?stale` alone
//!   is a stale read);
//! - it is none of `/v1/agent/*`, `/v1/status/*`, `/v1/event/stream`,
//!   `/v1/operator/snapshot`, `/v1/metrics` and `/v1/regions`, which this
//!   server answers itself;
//! - it was not forwarded already ([`HEADER_FORWARDED`]);
//! - a leader is known.
//!
//! The leader answers it with [`Local::answer`]. The request travels
//! without `Host`, `Connection` and `Accept-Encoding`, the answer comes
//! back whole and is compressed here as the client asks. Header values that
//! are no UTF-8 are dropped on the way. A request or an answer over
//! [`MAX_VALUE`] is the 500 [`ERR_TOO_LARGE`].

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use ronin_rpc::{ERR_TOO_LARGE, HttpRequest, HttpResponse, MAX_VALUE};
use tower::ServiceExt as _;

use crate::conventions::{accepted_coding, compress_answer, query_value};
use crate::query::go_bool;
use crate::response::ApiError;
use crate::{Api, router};

/// Marks a forwarded request: the server it reaches answers it itself.
pub const HEADER_FORWARDED: &str = "x-ronin-forwarded";

/// The paths this server answers itself.
const LOCAL: [&str; 4] = [
    "/v1/event/stream",
    "/v1/operator/snapshot",
    "/v1/metrics",
    "/v1/regions",
];
/// The prefixes of the paths this server answers itself.
const LOCAL_PREFIXES: [&str; 2] = ["/v1/agent/", "/v1/status/"];

/// Whether `request` goes to the leader, if there is one (module docs).
fn forwards(request: &Request) -> bool {
    let path = request.uri().path();
    let stale = query_value(request.uri().query(), "stale")
        .is_some_and(|v| v.is_empty() || !matches!(go_bool("stale", v), Ok(false)));
    path.starts_with("/v1/")
        && !LOCAL.contains(&path)
        && !LOCAL_PREFIXES.iter().any(|p| path.starts_with(p))
        && !stale
        && !request.headers().contains_key(HEADER_FORWARDED)
}

/// Hands a request to the leader when this server does not lead (module
/// docs); every other request goes on to the routes.
pub async fn forward(State(api): State<Api>, request: Request, next: Next) -> Response {
    let forwarder = match &api.forwarder {
        Some(f) if forwards(&request) && f.leader().is_some() => f,
        _ => return next.run(request).await,
    };
    let coding = accepted_coding(request.headers());
    let answer = match outgoing(request).await {
        Some(req) => forwarder.forward(req).await.and_then(|r| {
            (r.body.len() <= MAX_VALUE)
                .then_some(r)
                .ok_or_else(|| ERR_TOO_LARGE.to_owned())
        }),
        None => Err(ERR_TOO_LARGE.to_owned()),
    };
    let response = answer.map_or_else(|e| ApiError::Refused(e).into_response(), incoming);
    compress_answer(coding, response).await
}

/// `request` as it is forwarded; `None` when its body is over
/// [`MAX_VALUE`] (or the client went away while it was read).
// shortcut: forwarding is bounded by one RPC value, stream large bodies when snapshots forward
// (R2c)
async fn outgoing(request: Request) -> Option<HttpRequest> {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, MAX_VALUE).await.ok()?;
    let mut headers = pairs(&parts.headers);
    headers.retain(|(k, _)| !["host", "connection", "accept-encoding"].contains(&k.as_str()));
    headers.push((HEADER_FORWARDED.to_owned(), "1".to_owned()));
    Some(HttpRequest {
        method: parts.method.to_string(),
        path_and_query: parts
            .uri
            .path_and_query()
            .map(ToString::to_string)
            .unwrap_or_default(),
        headers,
        body: body.to_vec(),
    })
}

/// The leader's answer as this server's response.
fn incoming(answer: HttpResponse) -> Response {
    let mut response = Response::new(Body::from(answer.body));
    *response.status_mut() =
        StatusCode::from_u16(answer.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    response
        .headers_mut()
        .extend(answer.headers.into_iter().filter_map(|(k, v)| {
            Some((
                HeaderName::try_from(k).ok()?,
                HeaderValue::try_from(v).ok()?,
            ))
        }));
    response
}

/// `headers` as name and value pairs, in order; values that are no UTF-8
/// are left out.
fn pairs(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
        .collect()
}

/// The leader's routes, answering forwarded requests.
#[derive(Debug, Clone)]
pub struct Local(Router);

impl Local {
    /// The routes over `api`.
    #[must_use]
    pub fn new(api: Api) -> Self {
        Self(router(api))
    }

    /// The routes' answer to `req`, which is marked forwarded so that it is
    /// never forwarded again; a 400 when it is no HTTP request.
    pub async fn answer(self, req: HttpRequest) -> HttpResponse {
        let builder = axum::http::Request::builder()
            .method(req.method.as_str())
            .uri(req.path_and_query);
        let built = req
            .headers
            .iter()
            .fold(builder, |b, (k, v)| b.header(k, v))
            .body(Body::from(req.body));
        let mut request = match built {
            Ok(request) => request,
            Err(e) => {
                return HttpResponse {
                    status: 400,
                    headers: Vec::new(),
                    body: e.to_string().into_bytes(),
                };
            }
        };
        request.headers_mut().insert(
            HeaderName::from_static(HEADER_FORWARDED),
            HeaderValue::from_static("1"),
        );
        let Ok(response) = self.0.oneshot(request).await;
        let (parts, body) = response.into_parts();
        // Answers are built in memory, so reading them back cannot fail.
        let body = to_bytes(body, usize::MAX).await.unwrap_or_default();
        HttpResponse {
            status: parts.status.as_u16(),
            headers: pairs(&parts.headers),
            body: body.to_vec(),
        }
    }
}
