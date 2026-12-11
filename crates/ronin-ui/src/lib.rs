//! Web UI served under `/ui` (spec 07): server-rendered askama templates,
//! htmx 4 for partial updates and live data, Tabler for styling.
//!
//! Phase 0 contains the pattern spike ([`spike`]); product pages follow once
//! the API they display exists.

pub mod assets;
pub mod security;
pub mod spike;

use axum::Router;
use axum::middleware;
use axum::response::Redirect;
use axum::routing::get;

/// The UI router with its security layer.
pub fn router(state: spike::SpikeState) -> Router {
    Router::new()
        .route("/ui", get(|| async { Redirect::to("/ui/spike") }))
        .route("/ui/assets/{file}", get(assets::serve))
        .merge(spike::routes(state))
        .layer(middleware::from_fn(security::layer))
}
