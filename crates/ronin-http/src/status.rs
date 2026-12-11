//! The status reads (public status API docs; jobs HTTP API plan Q17):
//! the leader's address and the servers' addresses, as JSON, with no
//! index or leader headers (as recorded).

use axum::Json;
use axum::extract::State;
use axum::response::{IntoResponse, Response};

use crate::Api;

/// `GET /v1/status/leader`: the leader's RPC address, `""` when there is
/// none.
pub async fn leader(State(api): State<Api>) -> Response {
    Json(api.cluster.leader()).into_response()
}

/// `GET /v1/status/peers`: the servers' RPC addresses.
pub async fn peers(State(api): State<Api>) -> Response {
    Json(api.cluster.peers()).into_response()
}
