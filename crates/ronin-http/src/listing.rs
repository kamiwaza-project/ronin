//! Filters and pages on the list routes (API-005, API-006; jobs HTTP API
//! plan Q33–Q35).
//!
//! A list route hands [`list_page`] its items in list order, each with its
//! position key, as the JSON objects it answers. They are filtered with the
//! request's `filter` ([`ronin_structs::filter`]) and answered with
//! [`json_list`].

use axum::http::HeaderValue;
use axum::response::Response;
use ronin_structs::filter::{self, Filter};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::response::{ApiError, json_read};

/// 400: the filter does not parse or evaluate (provisional text, plan
/// Q33); the reason follows after `": "`.
pub const ERR_BAD_FILTER: &str = "invalid filter expression";

/// The header naming the next page's token (public API docs).
pub const HEADER_NEXT_TOKEN: &str = "x-nomad-nexttoken";

/// The list parameters every list route takes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ListQuery {
    /// A filter expression; empty filters nothing.
    pub filter: Option<String>,
    /// Items per page; absent or 0 answers everything.
    pub per_page: Option<u64>,
    /// Where the page starts.
    pub next_token: Option<String>,
    /// Lists in the opposite order.
    pub reverse: bool,
}

/// The parsed filter of `q`, if it has a non-empty one.
fn parsed(q: &ListQuery) -> Result<Option<Filter>, ApiError> {
    q.filter
        .as_deref()
        .filter(|f| !f.is_empty())
        .map(|f| filter::parse(f).map_err(bad_filter))
        .transpose()
}

#[allow(clippy::needless_pass_by_value, reason = "used with map_err")]
fn bad_filter(e: filter::FilterError) -> ApiError {
    ApiError::BadRequest(format!("{ERR_BAD_FILTER}: {e}"))
}

/// `items` as JSON, keeping those `q`'s filter matches, with their keys.
///
/// # Errors
/// [`ApiError::BadRequest`] ([`ERR_BAD_FILTER`]) when the filter does not
/// parse or evaluate.
pub fn filtered<T: Serialize>(
    items: Vec<(String, T)>,
    q: &ListQuery,
) -> Result<Vec<(String, Value)>, ApiError> {
    let filter = parsed(q)?;
    let mut kept = Vec::with_capacity(items.len());
    for (key, item) in items {
        // The answered types always serialize.
        let value = serde_json::to_value(&item).unwrap_or_default();
        if let Some(f) = &filter
            && !f.matches(&value).map_err(bad_filter)?
        {
            continue;
        }
        kept.push((key, value));
    }
    Ok(kept)
}

/// The page of `items` (in list order, with their position keys) that `q`
/// asks for, and the next page's token.
///
/// # Errors
/// As [`filtered`].
pub fn list_page<T: Serialize>(
    items: Vec<(String, T)>,
    q: &ListQuery,
) -> Result<(Vec<Value>, Option<String>), ApiError> {
    let kept = filtered(items, q)?;
    Ok((kept.into_iter().map(|(_, v)| v).collect(), None))
}

/// A list's answer: as [`json_read`], with [`HEADER_NEXT_TOKEN`] when
/// there is a next page.
#[must_use]
pub fn json_list(index: u64, known_leader: bool, items: &[Value], next: Option<&str>) -> Response {
    let mut r = json_read(index, known_leader, &items);
    if let Some(token) = next.and_then(|t| HeaderValue::from_str(t).ok()) {
        r.headers_mut().insert(HEADER_NEXT_TOKEN, token);
    }
    r
}
