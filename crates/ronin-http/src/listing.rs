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

/// 500: the next page's token cannot be sent as a header (provisional
/// text).
pub const ERR_BAD_NEXT_TOKEN: &str = "next token is not a valid header value";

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

/// An answered item as JSON (the answered types always serialize).
fn to_json<T: Serialize>(item: &T) -> Value {
    serde_json::to_value(item).unwrap_or_default()
}

/// How many of `items` `q`'s filter matches; only a filter reads them.
///
/// # Errors
/// [`ApiError::BadRequest`] ([`ERR_BAD_FILTER`]) when the filter does not
/// parse or evaluate.
pub fn count_matching<T: Serialize>(items: &[T], q: &ListQuery) -> Result<usize, ApiError> {
    let filter = parsed(q)?;
    let matched = matching(items.len(), filter.as_ref(), &mut |i| {
        items.get(i).map(to_json)
    })?;
    Ok(matched.len())
}

/// The positions below `n` (with their JSON, when a filter read it) whose
/// item `filter` matches; `item` gives an item's JSON.
fn matching(
    n: usize,
    filter: Option<&Filter>,
    item: &mut dyn FnMut(usize) -> Option<Value>,
) -> Result<Vec<(usize, Option<Value>)>, ApiError> {
    let Some(filter) = filter else {
        return Ok((0..n).map(|i| (i, None)).collect());
    };
    let mut kept = Vec::new();
    for (i, value) in (0..n).filter_map(|i| item(i).map(|v| (i, v))) {
        if filter.matches(&value).map_err(bad_filter)? {
            kept.push((i, Some(value)));
        }
    }
    Ok(kept)
}

/// The page of `items` (in list order, with their position keys) that `q`
/// asks for, as JSON, and the next page's token. Only the page's items are
/// serialized, unless a filter reads them all.
///
/// # Errors
/// As [`count_matching`].
pub fn list_page<T: Serialize>(
    items: Vec<(Key, T)>,
    q: &ListQuery,
) -> Result<(Vec<Value>, Option<String>), ApiError> {
    let filter = parsed(q)?;
    let (keys, items): (Vec<Key>, Vec<T>) = items.into_iter().unzip();
    page(keys, filter.as_ref(), q, &mut |i| items.get(i).map(to_json))
}

/// [`list_page`] over the items' `keys`, once for every item type.
fn page(
    keys: Vec<Key>,
    filter: Option<&Filter>,
    q: &ListQuery,
    item: &mut dyn FnMut(usize) -> Option<Value>,
) -> Result<(Vec<Value>, Option<String>), ApiError> {
    let arity = keys.first().map_or(1, Vec::len);
    // The matched positions ascend: pair each with its key.
    let mut matched = matching(keys.len(), filter, item)?.into_iter().peekable();
    let mut kept: Vec<(usize, Key, Option<Value>)> = keys
        .into_iter()
        .enumerate()
        .filter_map(|(i, key)| matched.next_if(|(j, _)| *j == i).map(|(_, v)| (i, key, v)))
        .collect();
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
                .position(|(_, k, _)| if q.reverse { *k <= token } else { *k >= token })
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
        page.split_off(per_page)
            .first()
            .map(|(_, k, _)| k.join("."))
    } else {
        None
    };
    let values = page
        .into_iter()
        .filter_map(|(i, _, value)| value.or_else(|| item(i)))
        .collect();
    Ok((values, next))
}

/// A list's answer: as [`json_read`], with [`HEADER_NEXT_TOKEN`] when
/// there is a next page.
///
/// # Errors
/// [`ApiError::Refused`] ([`ERR_BAD_NEXT_TOKEN`]) when the next token is
/// not a header value (an ID with a control character): the client would
/// take the page for the last.
pub fn json_list(
    index: u64,
    known_leader: bool,
    items: &[Value],
    next: Option<&str>,
) -> Result<Response, ApiError> {
    let mut r = json_read(index, known_leader, &items);
    if let Some(token) = next {
        let token = HeaderValue::from_str(token)
            .map_err(|_| ApiError::Refused(ERR_BAD_NEXT_TOKEN.to_owned()))?;
        r.headers_mut().insert(HEADER_NEXT_TOKEN, token);
    }
    Ok(r)
}
