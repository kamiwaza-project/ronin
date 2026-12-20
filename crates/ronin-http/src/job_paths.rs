//! Job IDs containing `/` on the `/v1/job/` routes (jobs HTTP API plan
//! Q136).
//!
//! A dispatched or periodic child's ID holds a `/`
//! (`pj/dispatch-1797717531-8567fb69`), and clients send it unencoded
//! (recorded `backlog` `child-hello`, `child-hello-versions`). The routes
//! match one path segment per ID, so before routing [`encode_job_id`]
//! turns every `/` of the ID into `%2F`, which the routes' `Path`
//! extractor decodes again.
//!
//! The rule: the part after `/v1/job/` that ends in `/<sub-route>` (one
//! of [`SUB_ROUTES`]) after a non-empty ID is that sub-route of the ID,
//! whatever the method; any other rest is the ID as a whole, the job's
//! own route. So `POST /v1/job/pj/dispatch` dispatches `pj`, and
//! `GET /v1/job/pj/dispatch-1-a/versions` lists the child's versions
//! (both recorded). Unrecorded, provisional: a job whose own ID ends in a
//! sub-route's name (`a/versions`) is reachable only percent-encoded, an
//! encoded `%2F` in the path stays part of the ID, a trailing `/` belongs
//! to the ID (`/v1/job/a/` reads the job `a/`), and a path with an empty
//! segment (`//`) is left as it is.

use axum::extract::Request;
use axum::http::Uri;

/// The prefix of the job routes.
const PREFIX: &str = "/v1/job/";

/// The sub-routes of `/v1/job/<id>/…` (the routes in `crate::routes`
/// and `/deployments`).
pub const SUB_ROUTES: [&str; 15] = [
    "evaluate",
    "versions",
    "summary",
    "submission",
    "evaluations",
    "allocations",
    "deployment",
    "deployments",
    "plan",
    "revert",
    "scale",
    "stable",
    "periodic/force",
    "dispatch",
    "dispatch/payload",
];

/// `path` with the `/` of its job ID percent-encoded, or `None` when it
/// is no job route or its ID has no `/`.
#[must_use]
pub fn encoded_path(path: &str) -> Option<String> {
    let rest = path.strip_prefix(PREFIX)?;
    // Go's mux answers a path with an empty segment before any handler
    // (recorded only for variables, `path-double-slash`): left alone.
    if rest.contains("//") || rest.starts_with('/') {
        return None;
    }
    let (id, sub) = SUB_ROUTES
        .iter()
        .find_map(|sub| {
            let id = rest.strip_suffix(sub)?.strip_suffix('/')?;
            (!id.is_empty()).then_some((id, Some(*sub)))
        })
        .unwrap_or((rest, None));
    if !id.contains('/') {
        return None;
    }
    let id = id.replace('/', "%2F");
    Some(match sub {
        Some(sub) => format!("{PREFIX}{id}/{sub}"),
        None => format!("{PREFIX}{id}"),
    })
}

/// `request` with its job ID's `/` percent-encoded ([`encoded_path`]),
/// the query kept; any other request as it is.
pub fn encode_job_id(mut request: Request) -> Request {
    if let Some(uri) = encoded_uri(request.uri()) {
        *request.uri_mut() = uri;
    }
    request
}

/// `uri` with its job ID's `/` percent-encoded, or `None` when nothing is
/// to encode. The path came from a valid URI and gains only `%2F`, so it
/// parses.
fn encoded_uri(uri: &Uri) -> Option<Uri> {
    let path = encoded_path(uri.path())?;
    let path_and_query = match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path,
    };
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(path_and_query.parse().ok()?);
    Uri::from_parts(parts).ok()
}
