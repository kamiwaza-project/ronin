//! The scheduler configuration routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/scheduler>;
//! recorded scenario `operator.toml`; jobs HTTP API plan H15, Q93–Q95).
//!
//! `GET /v1/operator/scheduler/configuration` answers `{Index, KnownLeader,
//! LastContact, NextToken, SchedulerConfig}` at the configuration's
//! `ModifyIndex`, with the read headers; it blocks on the configuration.

use axum::extract::{Query, State};
use axum::response::Response;
use ronin_state::Table;
use ronin_structs::SchedulerConfiguration;
use serde::Serialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::response::{ApiError, json_read};

/// The read's envelope (recorded `fresh`).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct ConfigRead<'a> {
    index: u64,
    known_leader: bool,
    last_contact: u64,
    next_token: &'static str,
    scheduler_config: &'a SchedulerConfiguration,
}

/// `GET /v1/operator/scheduler/configuration`.
///
/// # Errors
/// [`ApiError::NotFound`] (`scheduler config not found`, provisional) for
/// a store that never stored one; [`ApiError::BadRequest`] for a malformed
/// `index` or `wait`.
pub async fn scheduler_config(
    State(api): State<Api>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::SchedulerConfig], |state| {
        let cfg = state.scheduler_config().ok_or(ApiError::NotFound {
            what: "scheduler config",
            index: state.table_index(Table::SchedulerConfig),
            known_leader: api.known_leader(),
        })?;
        let body = ConfigRead {
            index: cfg.modify_index,
            known_leader: api.known_leader(),
            last_contact: 0,
            next_token: "",
            scheduler_config: cfg,
        };
        Ok(json_read(cfg.modify_index, api.known_leader(), &body))
    })
    .await
}
