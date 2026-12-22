//! Regions and the agent routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/agent>,
//! <https://developer.hashicorp.com/nomad/api-docs/regions>; recorded
//! scenarios `operator.toml` and `agent.toml`; jobs HTTP API plan H15, Q97,
//! Q98).
//!
//! None of them carries index headers. The dev agent has no client, so
//! health reports the server only. `members` and `self` report one server
//! with the numbers and tags the recording shows; the version is the
//! compatibility version `2.0.7` with ronin's own beside it (OQ-03's
//! proposed default).

use axum::Json;
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::{Api, RaftStats};

/// The Nomad version ronin reports (OQ-03's proposed default).
pub const COMPAT_VERSION: &str = "2.0.7";

/// The Serf port a member reports (recorded `members`).
const SERF_PORT: u16 = 4648;

/// The RPC port a member's tags report (recorded `members`).
const RPC_PORT: &str = "4647";

/// `GET /v1/regions`: the agent's region (recorded `regions`).
pub async fn regions(State(api): State<Api>) -> Response {
    Json([api.region]).into_response()
}

/// The query of `agent/health`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct HealthQuery {
    /// `server`, `client`, or none for both.
    pub r#type: Option<String>,
}

/// `GET /v1/agent/health`: the server part (no client, plan Q97).
pub async fn health(Query(q): Query<HealthQuery>) -> Response {
    let ok = json!({"message": "ok", "ok": true});
    let body = match q.r#type.as_deref() {
        None | Some("server") => json!({ "server": ok }),
        Some(_) => json!({}),
    };
    Json(body).into_response()
}

/// `GET /v1/agent/servers`: the servers' RPC addresses, as the peers.
pub async fn servers(State(api): State<Api>) -> Response {
    Json(api.cluster.peers()).into_response()
}

/// This agent's members entry (recorded `members`, plan Q98).
fn member(api: &Api) -> Value {
    let a = &api.agent;
    json!({
        "Addr": a.advertise_addr,
        "DelegateCur": 4,
        "DelegateMax": 5,
        "DelegateMin": 2,
        "Name": format!("{}.{}", a.node_name, api.region),
        "Port": SERF_PORT,
        "ProtocolCur": 2,
        "ProtocolMax": 5,
        "ProtocolMin": 1,
        "Status": "alive",
        "Tags": {
            "bootstrap": "1",
            "build": COMPAT_VERSION,
            "dc": a.datacenter,
            "expect": "1",
            "id": a.agent_id,
            "port": RPC_PORT,
            "raft_vsn": "3",
            "region": api.region,
            "revision": a.revision,
            "role": "nomad",
            "rpc_addr": a.advertise_addr,
            "vsn": "1",
        },
    })
}

/// `GET /v1/agent/members`: this agent alone (plan Q98).
pub async fn members(State(api): State<Api>) -> Response {
    Json(json!({
        "Members": [member(&api)],
        "ServerDC": api.agent.datacenter,
        "ServerName": api.agent.node_name,
        "ServerRegion": api.region,
    }))
    .into_response()
}

/// Go's name for the CPU architecture (`GOARCH`).
fn go_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    }
}

/// `stats.raft` without a Raft log: one leading server in term 1 at the
/// state's index (plan Q98).
fn state_raft_stats(api: &Api, leader: &str) -> RaftStats {
    let index = api.reader().snapshot().index();
    RaftStats {
        state: "Leader".into(),
        term: 1,
        last_log_index: index,
        last_log_term: 1,
        commit_index: index,
        applied_index: index,
        num_peers: 0,
        latest_configuration: format!(
            "[{{Suffrage:Voter ID:{} Address:{leader}}}]",
            api.agent.agent_id
        ),
    }
}

/// `stats` of `agent/self`: `nomad`, `raft` and `runtime` (plan Q98);
/// `raft` from the Raft log's metrics where there is one (RFT-006).
fn stats(api: &Api) -> Value {
    let leader = api.cluster.leader();
    let cpus = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .to_string();
    let (r, backend) = api.cluster.raft_stats().map_or_else(
        || (state_raft_stats(api, &leader), "ronin-memory"),
        |r| (r, "ronin-redb"),
    );
    let raft: Map<String, Value> = [
        ("applied_index", r.applied_index.to_string()),
        ("commit_index", r.commit_index.to_string()),
        ("fsm_pending", "0".into()),
        ("last_contact", "0".into()),
        ("last_log_index", r.last_log_index.to_string()),
        ("last_log_term", r.last_log_term.to_string()),
        ("last_snapshot_index", "0".into()),
        ("last_snapshot_term", "0".into()),
        ("latest_configuration", r.latest_configuration),
        ("latest_configuration_index", "0".into()),
        ("logstore_backend", backend.into()),
        ("num_peers", r.num_peers.to_string()),
        ("protocol_version", "3".into()),
        ("protocol_version_max", "3".into()),
        ("protocol_version_min", "0".into()),
        ("snapshot_version_max", "1".into()),
        ("snapshot_version_min", "0".into()),
        ("state", r.state),
        ("term", r.term.to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), Value::String(v)))
    .collect();
    json!({
        "nomad": {
            "bootstrap": "true",
            "known_regions": "1",
            "leader": (!leader.is_empty()).to_string(),
            "leader_addr": leader,
            "server": "true",
        },
        "raft": raft,
        "runtime": {
            "arch": go_arch(),
            "cpu_count": cpus,
            "goroutines": "0",
            "kernel.name": std::env::consts::OS,
            "max_procs": cpus,
            "version": format!("ronin {}", env!("CARGO_PKG_VERSION")),
        },
    })
}

/// `GET /v1/agent/self`: `config` (the keys plan Q98 names), `member`,
/// `stats`.
pub async fn agent_self(State(api): State<Api>) -> Response {
    let a = &api.agent;
    Json(json!({
        "config": {
            "ACL": {"Enabled": false},
            "Client": {"Enabled": false},
            "Datacenter": a.datacenter,
            "DevMode": a.dev,
            "NodeName": a.node_name,
            "Region": api.region,
            "RoninVersion": env!("CARGO_PKG_VERSION"),
            "Server": {"Enabled": true},
            "Version": {
                "BuildDate": "",
                "Revision": a.revision,
                "Version": COMPAT_VERSION,
                "VersionMetadata": "",
                "VersionPrerelease": "",
            },
        },
        "member": member(&api),
        "stats": stats(&api),
    }))
    .into_response()
}
