//! The snapshot routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/snapshot>;
//! recorded scenario `snapshot.toml`, against a 2.0.7 server without
//! `-dev`; jobs HTTP API plan H16, Q99–Q101).
//!
//! `GET /v1/operator/snapshot` answers the archive of the committed state
//! as `application/x-gzip` with `Digest: sha-256=<base64>`, no index
//! headers; `stale` and the blocking parameters are ignored. The dev agent
//! snapshots like a server without `-dev` (Q99).

use axum::body::Body;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::response::Response;
use base64::Engine as _;
use ronin_fsm::archive::{Configuration, Server, SnapshotMeta};
use sha2::Digest as _;

use crate::Api;
use crate::response::ApiError;

/// The content type of a snapshot (recorded `save`).
pub const SNAPSHOT_TYPE: &str = "application/x-gzip";

/// The Raft index the configuration was written at: the dev agent's one
/// server is there from the start (plan Q100, provisional).
const CONFIGURATION_INDEX: u64 = 1;

/// `GET /v1/operator/snapshot` (module docs).
///
/// # Errors
/// [`ApiError::Internal`] if the state cannot be encoded.
pub async fn save(State(api): State<Api>) -> Result<Response, ApiError> {
    let state = api.log.reader().snapshot();
    let servers = api.cluster.servers();
    let term = servers
        .iter()
        .find(|s| s.leader)
        .map_or(1, |s| s.term.max(1));
    let configuration = Configuration {
        servers: servers
            .iter()
            .map(|s| Server {
                suffrage: 0,
                id: s.id.clone(),
                address: s.address.clone(),
            })
            .collect(),
    };
    let now = api.clock.now();
    let millis = u64::try_from(now.as_millisecond()).unwrap_or_default();
    let seconds = u64::try_from(now.as_second()).unwrap_or_default();
    let meta = SnapshotMeta::new(
        term,
        state.index(),
        millis,
        configuration,
        CONFIGURATION_INDEX,
    );
    let archive =
        ronin_server::snapshot::save(&state, &meta, seconds).map_err(|_| ApiError::Internal)?;
    let digest = format!(
        "sha-256={}",
        base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(&archive))
    );
    let mut response = Response::new(Body::from(archive));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(SNAPSHOT_TYPE));
    // Base64 is always a valid header value.
    headers.insert(
        "digest",
        HeaderValue::from_str(&digest).unwrap_or(HeaderValue::from_static("sha-256=")),
    );
    Ok(response)
}
