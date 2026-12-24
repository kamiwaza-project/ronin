//! The bound on a write's answer (raft liveness plan Q4).
//!
//! openraft never gives up a lead, so a write whose leader lost its majority
//! waits until the majority is back; one whose leader stepped down waits for
//! the next leader. [`bounded`] answers its request once the majority is lost
//! or no leader follows ([`crate::ClusterStatus::majority_lost`]), as 2.0.7 does
//! (`fixtures/api/probes/lost-quorum.json`). It bounds the answer, not the
//! write: the handler runs in a task of its own and goes on, also when the
//! client goes away. So a route of several writes is never cut between two of
//! them, and no handler sees an error for a write that may still commit.
//!
//! Not bounded:
//! - `GET` and `HEAD`;
//! - the paths each server answers itself (`forward.rs`): `agent/join` must
//!   work without a majority;
//! - `/v1/operator/raft/*`: `remove-peer` and `transfer-leadership` answer
//!   within 10 s with their own texts ([`crate::ClusterControl`]).

use axum::extract::{Request, State};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};

use crate::Api;
use crate::forward::local_only;
use crate::response::ApiError;

/// 500: the leader lost its majority while the request waited (recorded
/// `unnoticed-job-register`). The write may still commit.
pub const ERR_LEADERSHIP_LOST: &str = "leadership lost while committing log";

/// Whether the answer to `request` is bounded (module docs).
fn writes(request: &Request) -> bool {
    let path = request.uri().path();
    !matches!(*request.method(), Method::GET | Method::HEAD)
        && !local_only(path)
        && !path.starts_with("/v1/operator/raft/")
}

/// Runs the handler of a write in its own task and answers what it answers,
/// or [`ERR_LEADERSHIP_LOST`] once the majority is lost (module docs).
pub async fn bounded(State(api): State<Api>, request: Request, next: Next) -> Response {
    if !writes(&request) {
        return next.run(request).await;
    }
    let handler = tokio::spawn(next.run(request));
    tokio::select! {
        biased;
        answer = handler => answer.unwrap_or_else(|_| ApiError::Internal.into_response()),
        () = api.cluster.majority_lost() => {
            ApiError::Refused(ERR_LEADERSHIP_LOST.to_owned()).into_response()
        }
    }
}
