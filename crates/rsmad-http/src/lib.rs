//! The `/v1` HTTP API (spec 04 §1; `docs/protocol/http-api.md`).
//!
//! [`router`] serves the routes over an [`Api`]: the state to read, the
//! region the servers run in, and the injected clock and randomness. The
//! conventions every route shares live in [`response`]:
//!
//! - success bodies are JSON (`application/json`); writes carry
//!   `X-Nomad-Index`, reads also `X-Nomad-KnownLeader: true`;
//! - errors are plain text: 400 for a malformed request, 404 `… not found`
//!   with both index headers, and 500 with Go's multierror text for a
//!   request that fails validation (as Nomad answers);
//! - `region` and `namespace` (default `default`) come from the query.
//!
//! Routes: `POST`/`PUT /v1/job/:job_id/plan` ([`jobs::plan`]).
//!
//! Blocking queries, ACL tokens and request forwarding come later.

pub mod jobs;
pub mod response;

use std::sync::Arc;

use axum::Router;
use axum::routing::post;
use rsmad_core::{Clock, Rng};
use rsmad_state::StateReader;

/// What the routes work with.
#[derive(Debug, Clone)]
pub struct Api {
    /// The state the routes read.
    pub reader: StateReader,
    /// The region the servers run in.
    pub region: String,
    /// Wall-clock time.
    pub clock: Arc<dyn Clock>,
    /// Randomness for scheduling (`job plan`).
    pub rng: Arc<dyn Rng>,
}

/// The `/v1` routes over `api`.
pub fn router(api: Api) -> Router {
    Router::new()
        .route("/v1/job/{job_id}/plan", post(jobs::plan).put(jobs::plan))
        .with_state(api)
}
