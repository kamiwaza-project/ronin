//! Filters and pages on the list routes (API-005, API-006; jobs HTTP API
//! plan Q33–Q35).
//!
//! A list route hands [`list_page`] its items in list order, each with its
//! position [`Key`], as the JSON objects it answers. They are filtered with
//! the request's `filter` ([`ronin_structs::filter`]), reversed with
//! `reverse`, and paged: a page starts at the first item whose key is at or
//! past `next_token` in list order (at or before it, reversed), so a token
//! whose item has gone continues with the next one. The answer carries the
//! next page's first key as its token ([`json_list`]).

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

/// An item's position in its list: the segments it is ordered by, in
/// order (`[id]`, or `[namespace, id]` for jobs across namespaces). Keys
/// compare as tuples; a token is the segments joined by `.` (plan Q35).
pub type Key = Vec<String>;

/// The key a token names, for keys of `arity` segments: everything up to
/// the first `.` is the first segment of a two-segment key (namespace names
/// hold no `.`).
fn token_key(token: &str, arity: usize) -> Key {
    match token.split_once('.') {
        Some((first, rest)) if arity == 2 => vec![first.to_owned(), rest.to_owned()],
        _ => vec![token.to_owned()],
    }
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
    items: Vec<(Key, T)>,
    q: &ListQuery,
) -> Result<Vec<(Key, Value)>, ApiError> {
    // The answered types always serialize.
    let values = items
        .into_iter()
        .map(|(k, item)| (k, serde_json::to_value(&item).unwrap_or_default()))
        .collect();
    keep_matching(values, q)
}

fn keep_matching(values: Vec<(Key, Value)>, q: &ListQuery) -> Result<Vec<(Key, Value)>, ApiError> {
    let Some(filter) = parsed(q)? else {
        return Ok(values);
    };
    let mut kept = Vec::with_capacity(values.len());
    for (key, value) in values {
        if filter.matches(&value).map_err(bad_filter)? {
            kept.push((key, value));
        }
    }
    Ok(kept)
}

/// The page of `items` (in list order, with their position keys) that `q`
/// asks for, and the next page's token.
///
/// # Errors
/// As [`filtered`].
pub fn list_page<T: Serialize>(
    items: Vec<(Key, T)>,
    q: &ListQuery,
) -> Result<(Vec<Value>, Option<String>), ApiError> {
    let arity = items.first().map_or(1, |(k, _)| k.len());
    Ok(page(filtered(items, q)?, arity, q))
}

/// The page `q` asks for out of `kept`, whose keys have `arity` segments.
fn page(mut kept: Vec<(Key, Value)>, arity: usize, q: &ListQuery) -> (Vec<Value>, Option<String>) {
    if q.reverse {
        kept.reverse();
    }
    let start = q
        .next_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map_or(0, |t| {
            let token = token_key(t, arity);
            kept.iter()
                .position(|(k, _)| if q.reverse { *k <= token } else { *k >= token })
                .unwrap_or(kept.len())
        });
    let mut page = kept.split_off(start);
    let per_page = q
        .per_page
        .filter(|&n| n > 0)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(usize::MAX);
    // With exactly `per_page` left, nothing follows: no token.
    let next = if page.len() > per_page {
        page.split_off(per_page).first().map(|(k, _)| k.join("."))
    } else {
        None
    };
    (page.into_iter().map(|(_, v)| v).collect(), next)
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
