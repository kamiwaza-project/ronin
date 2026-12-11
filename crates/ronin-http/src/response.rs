//! Responses and request scope shared by the routes (`docs/protocol/
//! http-api.md`, "Observed conventions").

use axum::Json;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use ronin_jobspec::validate::INVALID_TYPE;
use ronin_scheduler::generic::Unsupported;
use serde::{Deserialize, Serialize};

/// The index header of reads and writes.
pub const HEADER_INDEX: &str = "x-nomad-index";
/// The leader header of reads.
pub const HEADER_KNOWN_LEADER: &str = "x-nomad-knownleader";
/// The content type of errors.
pub const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// A write's answer: 200, JSON, `X-Nomad-Index`.
pub fn json_write<T: Serialize>(index: u64, body: &T) -> Response {
    let mut r = Json(body).into_response();
    r.headers_mut()
        .insert(HEADER_INDEX, HeaderValue::from(index));
    r
}

/// A read's answer: as [`json_write`], with `X-Nomad-KnownLeader: true`.
pub fn json_read<T: Serialize>(index: u64, body: &T) -> Response {
    let mut r = json_write(index, body);
    r.headers_mut()
        .insert(HEADER_KNOWN_LEADER, HeaderValue::from_static("true"));
    r
}

/// Why a request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    /// 400: the request is malformed.
    BadRequest(String),
    /// 404 `{what} not found`, at the state index `index`.
    NotFound {
        /// What was looked for (`job`, `alloc`, …).
        what: &'static str,
        /// The state index of the read.
        index: u64,
    },
    /// 500: the request failed validation.
    Invalid(Vec<String>),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, text, index) = match self {
            Self::BadRequest(text) => (StatusCode::BAD_REQUEST, text, None),
            Self::NotFound { what, index } => (
                StatusCode::NOT_FOUND,
                format!("{what} not found"),
                Some(index),
            ),
            Self::Invalid(errors) => (StatusCode::INTERNAL_SERVER_ERROR, multierror(&errors), None),
        };
        let mut r = (status, text).into_response();
        let headers = r.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_PLAIN));
        if let Some(index) = index {
            headers.insert(HEADER_INDEX, HeaderValue::from(index));
            headers.insert(HEADER_KNOWN_LEADER, HeaderValue::from_static("true"));
        }
        r
    }
}

/// A job type no scheduler runs fails validation, as [`INVALID_TYPE`].
impl From<Unsupported> for ApiError {
    fn from(u: Unsupported) -> Self {
        let Unsupported::JobType(kind) = u;
        Self::Invalid(vec![format!("{INVALID_TYPE}: {kind}")])
    }
}

/// `errors` as Go's multierror prints them: `1 error occurred:\n\t* …\n\n`
/// (recorded), `{n} errors occurred:` for several (provisional).
#[must_use]
pub fn multierror(errors: &[String]) -> String {
    let mut text = if errors.len() == 1 {
        "1 error occurred:".to_owned()
    } else {
        format!("{} errors occurred:", errors.len())
    };
    for e in errors {
        text.push_str("\n\t* ");
        text.push_str(e);
    }
    text.push_str("\n\n");
    text
}

/// The `region` and `namespace` query parameters.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Scope {
    /// The region asked for, if any.
    pub region: Option<String>,
    /// The namespace; `default` when not given.
    #[serde(default = "default_namespace")]
    pub namespace: String,
}

fn default_namespace() -> String {
    "default".to_owned()
}
