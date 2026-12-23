//! Regions and the agent routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/agent>,
//! <https://developer.hashicorp.com/nomad/api-docs/regions>; recorded
//! scenarios `operator.toml` and `agent.toml`; jobs HTTP API plan H15, Q97,
//! Q98).
//!
//! None of them carries index headers. The dev agent has no client, so
//! health reports the server only. `members` lists the servers of the
//! gossip pool and `self` this agent's member of it, with the numbers and
//! tags the recording shows; the version is the compatibility version
//! `2.0.7` with ronin's own beside it (OQ-03's proposed default). `join`
//! and `force-leave` act on the pool (WIRE-003).

use axum::Json;
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::query::go_bool;
use crate::response::ApiError;
use crate::{Api, GossipMember, RaftStats};

/// The Nomad version ronin reports (OQ-03's proposed default).
pub const COMPAT_VERSION: &str = "2.0.7";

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

/// A members entry (recorded `members`): every member reports the
/// protocol versions of ronin's own pool (WIRE-008).
fn member(m: &GossipMember) -> Value {
    json!({
        "Addr": m.addr,
        "DelegateCur": 4,
        "DelegateMax": 5,
        "DelegateMin": 2,
        "Name": m.name,
        "Port": m.port,
        "ProtocolCur": 2,
        "ProtocolMax": 5,
        "ProtocolMin": 1,
        "Status": m.status,
        "Tags": m.tags,
    })
}

/// `GET /v1/agent/members`: the servers of the gossip pool (WIRE-003).
pub async fn members(State(api): State<Api>) -> Response {
    let members: Vec<Value> = api.membership.members().iter().map(member).collect();
    Json(json!({
        "Members": members,
        "ServerDC": api.agent.datacenter,
        "ServerName": api.agent.node_name,
        "ServerRegion": api.region,
    }))
    .into_response()
}

/// `PUT|POST /v1/agent/join?address=…`, `address` repeatable: joins the
/// gossip pool through each; how many answered, or the error with none
/// joined (recorded `join-nowhere`; WIRE-003).
pub async fn join(State(api): State<Api>, Query(q): Query<Vec<(String, String)>>) -> Response {
    let addrs = q
        .into_iter()
        .filter(|(k, _)| k == "address")
        .map(|(_, v)| v)
        .collect();
    let (joined, error) = match api.membership.join(addrs).await {
        Ok(n) => (n, String::new()),
        Err(e) => (0, e),
    };
    Json(json!({"error": error, "num_joined": joined, "warning": ""})).into_response()
}

/// The query of `agent/force-leave`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ForceLeaveQuery {
    /// The member's name.
    pub node: Option<String>,
    /// `prune`, as Go's `strconv.ParseBool` reads it (provisional: only `1`
    /// is recorded, from the CLI).
    pub prune: Option<String>,
}

/// The 400 of `agent/force-leave` without a node (recorded
/// `force-leave-no-node`).
pub const MISSING_NODE: &str = "missing node to force leave";

/// `PUT|POST /v1/agent/force-leave?node=…[&prune=…]`: forces the member out
/// of the gossip pool; 200 without a body, also for a node the pool does
/// not know (recorded `force-leave-unknown`; WIRE-003). A refusal is a 500
/// with its text (provisional: unrecorded).
///
/// # Errors
/// [`MISSING_NODE`] without a node; a `prune` Go cannot parse as a bool.
pub async fn force_leave(
    State(api): State<Api>,
    Query(q): Query<ForceLeaveQuery>,
) -> Result<Response, ApiError> {
    let node = q
        .node
        .filter(|n| !n.is_empty())
        .ok_or_else(|| ApiError::BadRequest(MISSING_NODE.into()))?;
    let prune = q.prune.map_or(Ok(false), |p| go_bool("prune", &p))?;
    api.membership
        .force_leave(node, prune)
        .await
        .map_err(ApiError::Refused)?;
    Ok(axum::http::StatusCode::OK.into_response())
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

/// `stats.raft.last_contact`: the time since the leader last contacted
/// this server as a Go duration, `0` on the leader (raft safety plan Q8).
fn raft_last_contact(api: &Api) -> String {
    let contact = api.cluster.last_contact();
    if contact.is_zero() {
        "0".into()
    } else {
        ronin_structs::duration::format_go(contact)
    }
}

/// `stats` of `agent/self`: `nomad`, `raft` and `runtime` (plan Q98);
/// `raft` from the Raft log's metrics where there is one (RFT-006).
async fn stats(api: &Api) -> Value {
    let leader = api.cluster.leader();
    let cpus = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .to_string();
    let (r, backend) = api.cluster.raft_stats().await.map_or_else(
        || (state_raft_stats(api, &leader), "ronin-memory"),
        |r| (r, "ronin-redb"),
    );
    let raft: Map<String, Value> = [
        ("applied_index", r.applied_index.to_string()),
        ("commit_index", r.commit_index.to_string()),
        ("fsm_pending", "0".into()),
        ("last_contact", raft_last_contact(api)),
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
        "member": api
            .membership
            .members()
            .iter()
            .find(|m| m.name == format!("{}.{}", a.node_name, api.region))
            .map_or(Value::Null, member),
        "stats": stats(&api).await,
    }))
    .into_response()
}
