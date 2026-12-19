//! The system routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/system>; recorded
//! scenario `system.toml`; jobs HTTP API plan H20, Q126, Q127).
//!
//! Both answer `PUT` with a 200 without body, `Content-Type` or index
//! headers (recorded); other methods are the 405 `Invalid method`.
//!
//! - `PUT /v1/system/gc` asks the leader for a forced collection and
//!   answers at once ("an asynchronous operation", the docs): the leader's
//!   outbox writes the deletes in their parts (Q126). Without a leader it
//!   is the 500 `No cluster leader`.
//! - `PUT /v1/system/reconcile/summaries` rewrites every job's summary in
//!   one write (Q127) and answers once it is committed.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use ronin_server::commit::Write;

use crate::Api;
use crate::job_routes::ERR_NO_LEADER;
use crate::response::ApiError;
use crate::writes::refused;

/// `PUT /v1/system/gc`: a forced collection by the leader (Q126).
///
/// # Errors
/// [`ApiError::Refused`] with [`ERR_NO_LEADER`] when this server does not
/// lead.
pub async fn gc(State(api): State<Api>) -> Result<Response, ApiError> {
    let no_leader = || ApiError::Refused(ERR_NO_LEADER.to_owned());
    let leader = api.leader.as_ref().ok_or_else(no_leader)?;
    let state = api.reader().snapshot();
    if !leader.with(|l| l.force_gc(&state)) {
        return Err(no_leader());
    }
    Ok(StatusCode::OK.into_response())
}

/// `PUT /v1/system/reconcile/summaries`: every job's summary rewritten
/// (Q127).
///
/// # Errors
/// [`ApiError::Refused`] when the log refuses the write.
pub async fn reconcile_summaries(State(api): State<Api>) -> Result<Response, ApiError> {
    api.log
        .write(Write::ReconcileSummaries)
        .await
        .map_err(|e| refused(&api, &e))?;
    Ok(StatusCode::OK.into_response())
}
