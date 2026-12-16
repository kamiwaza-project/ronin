//! The autopilot routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/autopilot>;
//! recorded scenario `raft.toml`; jobs HTTP API plan H16, Q104, Q105).
//!
//! `GET /v1/operator/autopilot/configuration` answers the bare
//! configuration without index headers; it does not block.
//!
//! `PUT` replaces the whole configuration (a field left out is its zero
//! value, `null` leaves it as it is, a `null` body writes all zeros) and answers the bare
//! `true`, or `false` when `cas` names another `ModifyIndex` (the write
//! still takes an index). The body is read as Go's decoder reads it
//! ([`crate::gojson`]): type errors first, naming the field as the body
//! spells it, then the durations as `time.ParseDuration` reads them; every
//! error behind the lead `Error parsing autopilot config: `. `POST` and
//! `DELETE` are the 404 `Invalid method`.
//!
//! `GET /v1/operator/autopilot/health` reports the servers of
//! [`crate::ClusterStatus::servers`], all healthy (Q105).

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::response::{IntoResponse as _, Response};
use ronin_server::commit::Write;
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::duration::parse_go_signed;

use crate::Api;
use crate::gojson::{self, Node, check_scalar, fold_eq, parse_uint};
use crate::operator::ConfigWriteQuery;
use crate::response::ApiError;
use crate::writes::refused;

/// The lead of a body error (recorded `autopilot-empty`).
pub const ERR_PARSE: &str = "Error parsing autopilot config";

/// The Go type a body that is not an object fails to decode into
/// (recorded `autopilot-array`).
const BODY_TYPE: &str =
    "struct { LastContactThreshold string; ServerStabilizationTime string; *api.Alias }";

/// `GET /v1/operator/autopilot/configuration`.
///
/// # Errors
/// [`ApiError::NotFound`] (`autopilot config not found`, provisional) for
/// a store that never stored one.
pub async fn configuration(State(api): State<Api>) -> Result<Response, ApiError> {
    let state = api.log.reader().snapshot();
    let cfg = state.autopilot_config().ok_or(ApiError::NotFound {
        what: "autopilot config",
        index: 0,
        known_leader: api.known_leader(),
    })?;
    Ok(Json(&**cfg).into_response())
}

/// The fields of the body, by Go's name, and the Go type each decodes as.
const FIELDS: [(&str, &str); 10] = [
    ("LastContactThreshold", "string"),
    ("ServerStabilizationTime", "string"),
    ("CleanupDeadServers", "bool"),
    ("MaxTrailingLogs", "uint64"),
    ("MinQuorum", "uint"),
    ("EnableRedundancyZones", "bool"),
    ("DisableUpgradeMigration", "bool"),
    ("EnableCustomUpgrades", "bool"),
    ("CreateIndex", "uint64"),
    ("ModifyIndex", "uint64"),
];

/// A duration field's text: `""` (and `null`) is zero.
fn duration(text: Option<&str>) -> Result<i64, String> {
    match text {
        None | Some("") => Ok(0),
        Some(text) => parse_go_signed(text),
    }
}

/// Reads a configuration body as Go's decoder reads it (module docs).
fn config_body(raw: &[u8]) -> Result<AutopilotConfig, String> {
    let zero = AutopilotConfig {
        last_contact_threshold: 0,
        server_stabilization_time: 0,
        cleanup_dead_servers: false,
        max_trailing_logs: 0,
        min_quorum: 0,
        enable_redundancy_zones: false,
        disable_upgrade_migration: false,
        enable_custom_upgrades: false,
        create_index: 0,
        modify_index: 0,
    };
    let members = match gojson::decode(raw)? {
        Node::Null => return Ok(zero),
        Node::Object(members) => members,
        other => {
            return Err(format!(
                "json: cannot unmarshal {} into Go value of type {BODY_TYPE}",
                other.kind()
            ));
        }
    };
    let mut cfg = zero;
    let (mut contact, mut stabilization) = (None, None);
    for (key, node) in &members {
        let Some((field, go_type)) = FIELDS.into_iter().find(|(f, _)| fold_eq(f, key)) else {
            continue;
        };
        check_scalar(node, key, go_type)?;
        // `null` has no effect on a value field: an earlier duplicate's
        // value stays (public Go docs, encoding/json Unmarshal).
        if matches!(node, Node::Null) {
            continue;
        }
        let number = || match node {
            Node::Number(n) => n.parse::<u64>().unwrap_or_default(),
            _ => 0,
        };
        let flag = matches!(node, Node::Bool(true));
        let text = match node {
            Node::String(s) => Some(s.clone()),
            _ => None,
        };
        match field {
            "LastContactThreshold" => contact = text,
            "ServerStabilizationTime" => stabilization = text,
            "CleanupDeadServers" => cfg.cleanup_dead_servers = flag,
            "MaxTrailingLogs" => cfg.max_trailing_logs = number(),
            "MinQuorum" => cfg.min_quorum = number(),
            "EnableRedundancyZones" => cfg.enable_redundancy_zones = flag,
            "DisableUpgradeMigration" => cfg.disable_upgrade_migration = flag,
            "EnableCustomUpgrades" => cfg.enable_custom_upgrades = flag,
            // `CreateIndex` and `ModifyIndex`: checked, not taken.
            _ => {}
        }
    }
    cfg.last_contact_threshold = duration(contact.as_deref())?;
    cfg.server_stabilization_time = duration(stabilization.as_deref())?;
    Ok(cfg)
}

/// `PUT /v1/operator/autopilot/configuration` (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `cas` or a body Go cannot decode
/// (recorded texts).
pub async fn set_configuration(
    State(api): State<Api>,
    Query(q): Query<ConfigWriteQuery>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let cas = q
        .cas
        .as_deref()
        .map(|cas| {
            parse_uint(cas)
                .map_err(|e| ApiError::BadRequest(format!("Error parsing cas value: {e}")))
        })
        .transpose()?;
    let config =
        config_body(&body).map_err(|e| ApiError::BadRequest(format!("{ERR_PARSE}: {e}")))?;
    let (_, applied) = api
        .log
        .write(Write::AutopilotConfig {
            config: Box::new(config),
            cas,
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    Ok(Json(applied.updated.unwrap_or(true)).into_response())
}

/// One server's health (recorded `autopilot-health`).
#[derive(serde::Serialize)]
#[serde(rename_all = "PascalCase")]
struct ServerHealth<'a> {
    last_contact: &'static str,
    #[serde(rename = "ID")]
    id: &'a str,
    name: &'a str,
    address: &'a str,
    serf_status: &'static str,
    version: &'static str,
    leader: bool,
    last_term: u64,
    last_index: u64,
    healthy: bool,
    voter: bool,
    stable_since: String,
}

/// The health answer (recorded `autopilot-health`).
#[derive(serde::Serialize)]
#[serde(rename_all = "PascalCase")]
struct Health<'a> {
    failure_tolerance: usize,
    healthy: bool,
    leader: &'a str,
    servers: Vec<ServerHealth<'a>>,
    voters: Vec<&'a str>,
}

/// `GET /v1/operator/autopilot/health`: every server healthy and alive,
/// last in contact now, at the state's index; the failure tolerance is the
/// voters beyond a quorum (plan Q105; provisional beyond one server).
pub async fn health(State(api): State<Api>) -> Response {
    let servers = api.cluster.servers();
    let index = api.log.reader().snapshot().index();
    let voters: Vec<&str> = servers
        .iter()
        .filter(|s| s.voter)
        .map(|s| s.id.as_str())
        .collect();
    let (_, failure_tolerance) = health_of(&servers);
    Json(Health {
        failure_tolerance,
        healthy: true,
        leader: servers
            .iter()
            .find(|s| s.leader)
            .map_or("", |s| s.id.as_str()),
        servers: servers
            .iter()
            .map(|s| ServerHealth {
                last_contact: "0s",
                id: &s.id,
                name: &s.name,
                address: &s.address,
                serf_status: "alive",
                version: crate::agent::COMPAT_VERSION,
                leader: s.leader,
                last_term: s.term,
                last_index: index,
                healthy: true,
                voter: s.voter,
                stable_since: s.stable_since.strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
            })
            .collect(),
        voters,
    })
    .into_response()
}

/// Whether the cluster of `servers` is healthy, and how many voters it can
/// lose: the voters beyond a quorum (plan Q105). Every reported server is
/// healthy, so the cluster is when it has a voter (plan Q107).
#[must_use]
pub fn health_of(servers: &[crate::RaftServer]) -> (bool, usize) {
    let voters = servers.iter().filter(|s| s.voter).count();
    let quorum = voters / 2 + 1;
    (voters > 0, voters.saturating_sub(quorum))
}
