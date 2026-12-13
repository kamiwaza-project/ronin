//! Blocking queries (BQ-1…BQ-3, STS-3; public API docs "Blocking
//! Queries"; jobs HTTP API plan Q36–Q38).
//!
//! A state read runs through [`blocking`]. Without an `index` (or with 0)
//! it answers at once. Otherwise it answers as soon as its index (Q7) is
//! greater than `index`; until then it waits for a change to the tables it
//! reads ([`ronin_state::WatchSet`]) and reads again, at most until `wait`
//! (default [`DEFAULT_WAIT`], capped at [`MAX_WAIT`]) plus a jitter below
//! `wait/16` has passed on the API's clock. Then it answers what it reads,
//! which may carry the same index. A dropped request drops its watch.
//! `stale` is accepted and changes nothing: the dev agent is the only
//! server (Q37). Every answer, 200 or 404, carries `X-Nomad-LastContact:
//! 0`, as the reference's reads do (Q51).

use std::time::Duration;

use axum::http::HeaderValue;
use axum::response::{IntoResponse, Response};
use ronin_core::rng::below;
use ronin_state::{Snapshot, Table, WatchSet};
use serde::Deserialize;

use crate::Api;
use crate::reads::read_index;
use crate::response::ApiError;

/// The header with the milliseconds since the leader last contacted the
/// answering server (public API docs), on every state read.
pub const HEADER_LAST_CONTACT: &str = "x-nomad-lastcontact";

/// 400: `index` is not a number (provisional text).
pub const ERR_BAD_INDEX: &str = "invalid index";
/// 400: `wait` is not a duration (provisional text).
pub const ERR_BAD_WAIT: &str = "invalid wait";
/// How long a blocking query waits without `wait`.
pub const DEFAULT_WAIT: Duration = Duration::from_mins(5);
/// The longest a blocking query waits.
pub const MAX_WAIT: Duration = Duration::from_mins(10);

/// The blocking parameters of a state read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct BlockingQuery {
    /// The index the client has seen.
    pub index: Option<String>,
    /// How long to wait at most, as a Go duration.
    pub wait: Option<String>,
    /// Whether any server may answer (accepted; one server answers).
    pub stale: Option<String>,
}

/// `s` as a Go duration: an optional `+`, then `0` or one or more
/// decimal numbers (`5`, `1.5`, `.5`, `5.`), each with a unit (`ns`, `us`,
/// `µs` or `μs`, `ms`, `s`, `m`, `h`). A negative wait is refused.
#[must_use]
pub fn parse_wait(s: &str) -> Option<Duration> {
    let mut rest = s.strip_prefix('+').unwrap_or(s);
    if rest == "0" {
        return Some(Duration::ZERO);
    }
    let mut total = 0.0_f64;
    if rest.is_empty() {
        return None;
    }
    while !rest.is_empty() {
        let number_len = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let (number, tail) = rest.split_at(number_len);
        // At most one `.`, and a digit on one side of it.
        let valid =
            number.matches('.').count() <= 1 && number.contains(|c: char| c.is_ascii_digit());
        if !valid {
            return None;
        }
        // Digits with at most one `.` always parse (`5.` and `.5` too).
        let value: f64 = number.parse().unwrap_or_default();
        let unit_len = tail
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_len);
        let nanos = match unit {
            "ns" => 1.0,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60e9,
            "h" => 3600e9,
            _ => return None,
        };
        total += value * nanos;
        rest = tail;
    }
    // Go durations are whole nanoseconds; a wait above u64 nanoseconds is
    // capped later anyway.
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "non-negative, rounded, and saturating by `as`"
    )]
    Some(Duration::from_nanos(total.round() as u64))
}

/// The client's index, 0 when there is none.
fn parse_index(index: Option<&str>) -> Result<u64, ApiError> {
    match index {
        None | Some("") => Ok(0),
        // Decimal digits only (`u64::from_str` would take a leading `+`).
        Some(i) => Some(i)
            .filter(|i| !i.starts_with('+'))
            .and_then(|i| i.parse().ok())
            .ok_or_else(|| ApiError::BadRequest(ERR_BAD_INDEX.to_owned())),
    }
}

/// Answers `read` over the state, blocking per `q` on `tables` (module
/// docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait`; whatever
/// `read` answers.
pub async fn blocking(
    api: &Api,
    q: &BlockingQuery,
    tables: &[Table],
    read: impl Fn(&Snapshot) -> Result<Response, ApiError> + Sync,
) -> Result<Response, ApiError> {
    with_last_contact(block(api, q, tables, &read).await)
}

/// A read's answer, 200 or 404, with [`HEADER_LAST_CONTACT`] `0`: the dev
/// agent is its own leader (recorded, plan Q51). Other errors (a malformed
/// query) are no read and stay as they are.
fn with_last_contact(answer: Result<Response, ApiError>) -> Result<Response, ApiError> {
    let mut response = match answer {
        Ok(response) => response,
        Err(e @ ApiError::NotFound { .. }) => e.into_response(),
        Err(e) => return Err(e),
    };
    response
        .headers_mut()
        .insert(HEADER_LAST_CONTACT, HeaderValue::from_static("0"));
    Ok(response)
}

/// [`blocking`], once for every route.
async fn block(
    api: &Api,
    q: &BlockingQuery,
    tables: &[Table],
    read: &(dyn Fn(&Snapshot) -> Result<Response, ApiError> + Sync),
) -> Result<Response, ApiError> {
    let seen = parse_index(q.index.as_deref())?;
    let wait = match q.wait.as_deref() {
        None => DEFAULT_WAIT,
        Some(w) => parse_wait(w).ok_or_else(|| ApiError::BadRequest(ERR_BAD_WAIT.to_owned()))?,
    }
    .min(MAX_WAIT);
    let reader = api.reader();
    let mut state = reader.snapshot();
    if seen == 0 || read_index(&state, tables) > seen {
        return read(&state);
    }
    let bound = u64::try_from(wait.as_nanos() / 16).unwrap_or(u64::MAX);
    let jitter = Duration::from_nanos(below(&*api.rng, bound).unwrap_or(0));
    let mut deadline = api.clock.sleep(wait + jitter);
    let mut set = WatchSet::new();
    for t in tables {
        set.table(*t);
    }
    loop {
        // Wake on a change after this snapshot: a spurious wakeup only
        // reads again.
        tokio::select! {
            () = reader.watch(&set, state.index()) => {}
            () = &mut deadline => return read(&reader.snapshot()),
        }
        state = reader.snapshot();
        if read_index(&state, tables) > seen {
            return read(&state);
        }
    }
}
