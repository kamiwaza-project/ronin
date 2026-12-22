//! The Raft routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/raft>; recorded
//! scenario `raft.toml`; jobs HTTP API plan H16, Q102, Q103). They read the
//! cluster from [`crate::ClusterStatus::servers`].
//!
//! - `GET /v1/operator/raft/configuration`: `{Index: 0, Servers}`, no index
//!   headers; it does not block. `PUT` is a bare 405.
//! - `DELETE /v1/operator/raft/peer`: by `id` only. Removing the last voter
//!   is the recorded 500, and nothing changes. `GET`, `POST` and `PUT` are
//!   the 404 `Invalid method`.
//! - `PUT`/`POST /v1/operator/raft/transfer-leadership`: by `id` (a UUID,
//!   compared exactly) or `address`; to the leader itself a `Noop`.
//!
//! [`RaftCluster`] is the cluster a server's Raft log reports.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};
use axum::response::{IntoResponse as _, Response};
use ronin_server::raft::RaftLog;
use ronin_structs::go::quote;
use serde::{Deserialize, Serialize};

use crate::response::ApiError;
use crate::{Api, ClusterStatus, RaftServer, RaftStats};

/// The cluster as this server's Raft log sees it (RFT-006): the leader and
/// the servers from its membership, the numbers from its metrics. Another
/// server shows its Raft node ID and address until servers learn each
/// other's IDs (R2).
#[derive(Debug)]
pub struct RaftCluster {
    /// This server's log.
    pub log: Arc<RaftLog>,
    /// This server's ID (the agent ID).
    pub id: String,
    /// This server's `<node name>.<region>`.
    pub name: String,
    /// Since when it runs (autopilot's `StableSince`).
    pub since: jiff::Timestamp,
}

impl ClusterStatus for RaftCluster {
    fn leader(&self) -> String {
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        m.current_leader
            .and_then(|l| m.membership_config.membership().get_node(&l))
            .map(|n| n.addr.clone())
            .unwrap_or_default()
    }

    fn peers(&self) -> Vec<String> {
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        let members = m.membership_config.membership();
        members
            .voter_ids()
            .filter_map(|id| members.get_node(&id))
            .map(|n| n.addr.clone())
            .collect()
    }

    fn servers(&self) -> Vec<RaftServer> {
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        let members = m.membership_config.membership();
        let voters: Vec<u64> = members.voter_ids().collect();
        members
            .nodes()
            .map(|(&node, n)| {
                let (id, name) = if node == m.id {
                    (self.id.clone(), self.name.clone())
                } else {
                    (node.to_string(), n.addr.clone())
                };
                RaftServer {
                    id,
                    name,
                    address: n.addr.clone(),
                    leader: m.current_leader == Some(node),
                    voter: voters.contains(&node),
                    term: m.current_term,
                    stable_since: self.since,
                }
            })
            .collect()
    }

    fn raft_stats(&self) -> Option<RaftStats> {
        // Before the metrics are borrowed: `servers` borrows them too.
        let servers = self.servers();
        let raft = self.log.raft();
        let last_log = raft.data_metrics().borrow().last_log;
        let metrics = raft.metrics();
        let m = metrics.borrow();
        let applied = m.last_applied.map_or(0, |id| id.index);
        let configuration: Vec<String> = servers
            .iter()
            .map(|s| {
                let suffrage = if s.voter { "Voter" } else { "Nonvoter" };
                format!("{{Suffrage:{suffrage} ID:{} Address:{}}}", s.id, s.address)
            })
            .collect();
        Some(RaftStats {
            state: format!("{:?}", m.state),
            term: m.current_term,
            last_log_index: last_log.map_or(0, |id| id.index),
            last_log_term: last_log.map_or(0, |id| id.leader_id.term),
            // shortcut: openraft's metrics carry no commit index, and a
            // server applies what it learns is committed at once; read
            // openraft's state instead once followers report it (R2).
            commit_index: applied,
            applied_index: applied,
            num_peers: servers
                .iter()
                .filter(|s| s.voter)
                .filter(|s| s.id != self.id)
                .count(),
            latest_configuration: format!("[{}]", configuration.join(" ")),
        })
    }
}

/// The Raft protocol version every server reports (recorded).
const RAFT_PROTOCOL: &str = "3";

/// One server of the configuration (recorded `raft-configuration`).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct ConfigServer<'a> {
    address: &'a str,
    #[serde(rename = "ID")]
    id: &'a str,
    leader: bool,
    node: &'a str,
    raft_protocol: &'static str,
    voter: bool,
}

/// The configuration's answer.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Configuration<'a> {
    index: u64,
    servers: Vec<ConfigServer<'a>>,
}

/// `GET /v1/operator/raft/configuration`.
pub async fn configuration(State(api): State<Api>) -> Response {
    let servers = api.cluster.servers();
    Json(Configuration {
        index: 0,
        servers: servers
            .iter()
            .map(|s| ConfigServer {
                address: &s.address,
                id: &s.id,
                leader: s.leader,
                node: &s.name,
                raft_protocol: RAFT_PROTOCOL,
                voter: s.voter,
            })
            .collect(),
    })
    .into_response()
}

/// The query of the peer and transfer routes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct PeerQuery {
    /// The server's ID.
    pub id: Option<String>,
    /// The server's RPC address.
    pub address: Option<String>,
}

/// The refusal of a change of the configuration, which waits for servers
/// that join each other (R2; provisional, plan Q103).
const NEEDS_RAFT: &str = "ronin: changing the Raft configuration needs a Raft cluster";

/// `DELETE /v1/operator/raft/peer` (module docs).
///
/// # Errors
/// The recorded 400s and 500s.
pub async fn remove_peer(
    State(api): State<Api>,
    Query(q): Query<PeerQuery>,
) -> Result<Response, ApiError> {
    if q.address.is_some() {
        return Err(ApiError::BadRequest(
            "Removing a peer by address is not supported in the current raft protocol version"
                .into(),
        ));
    }
    let Some(id) = q.id else {
        return Err(ApiError::BadRequest(
            "Must specify the peer's ID to remove".into(),
        ));
    };
    let servers = api.cluster.servers();
    if !servers.iter().any(|s| s.id == id) {
        return Err(ApiError::Refused(format!(
            "id {} was not found in the Raft configuration",
            quote(&id)
        )));
    }
    // The configuration without it must keep a voter.
    if !servers.iter().any(|s| s.id != id && s.voter) {
        return Err(ApiError::Refused(
            "need at least one voter in configuration: {[]}".into(),
        ));
    }
    Err(ApiError::Refused(NEEDS_RAFT.into()))
}

/// Why `id` is not a UUID, in the words of the reference's parser
/// (recorded `transfer-short-id`, `transfer-bad-uuid`; the dash check is
/// provisional).
fn uuid_error(id: &str) -> Option<String> {
    if id.len() != 36 {
        return Some("uuid string is wrong length".into());
    }
    let bytes = id.as_bytes();
    if [8, 13, 18, 23].iter().any(|&i| bytes.get(i) != Some(&b'-')) {
        return Some("uuid is improperly formatted".into());
    }
    bytes
        .iter()
        .enumerate()
        .filter(|(i, _)| ![8, 13, 18, 23].contains(i))
        .map(|(_, b)| *b)
        .find(|b| !b.is_ascii_hexdigit())
        .map(|b| {
            let c = char::from(b);
            format!(
                "encoding/hex: invalid byte: U+{:04X} {}",
                u32::from(c),
                go_char(c)
            )
        })
}

/// `c` as Go's `%q` writes a rune: in single quotes.
fn go_char(c: char) -> String {
    match c {
        '\'' => "'\\''".into(),
        '\\' => "'\\\\'".into(),
        c if c.is_control() => format!("'\\x{:02x}'", u32::from(c)),
        c => format!("'{c}'"),
    }
}

/// One end of a transfer (recorded `transfer-self-id`).
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct End<'a> {
    address: &'a str,
    #[serde(rename = "ID")]
    id: &'a str,
}

/// A transfer's answer.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Transfer<'a> {
    err: Option<String>,
    from: End<'a>,
    noop: bool,
    to: End<'a>,
}

/// `PUT`/`POST /v1/operator/raft/transfer-leadership` (module docs).
///
/// # Errors
/// The recorded 400s.
pub async fn transfer_leadership(
    State(api): State<Api>,
    Query(q): Query<PeerQuery>,
) -> Result<Response, ApiError> {
    let servers = api.cluster.servers();
    let target: &RaftServer = match (q.id, q.address) {
        (None, None) => return Err(ApiError::BadRequest("must specify id or address".into())),
        (Some(_), Some(_)) => {
            return Err(ApiError::BadRequest(
                "must specify either id or address".into(),
            ));
        }
        (Some(id), None) => {
            if let Some(e) = uuid_error(&id) {
                return Err(ApiError::BadRequest(format!("id must be a uuid: {e}")));
            }
            servers.iter().find(|s| s.id == id).ok_or_else(|| {
                ApiError::BadRequest(format!(
                    "id {} was not found in the Raft configuration",
                    quote(&id)
                ))
            })?
        }
        (None, Some(address)) => {
            servers
                .iter()
                .find(|s| s.address == address)
                .ok_or_else(|| {
                    ApiError::BadRequest(format!(
                        "address {} was not found in the Raft configuration",
                        quote(&address)
                    ))
                })?
        }
    };
    let Some(leader) = servers.iter().find(|s| s.leader) else {
        return Err(ApiError::Refused(NEEDS_RAFT.into()));
    };
    if leader.id != target.id {
        return Err(ApiError::Refused(NEEDS_RAFT.into()));
    }
    Ok(Json(Transfer {
        err: None,
        from: End {
            address: &leader.address,
            id: &leader.id,
        },
        noop: true,
        to: End {
            address: &target.address,
            id: &target.id,
        },
    })
    .into_response())
}
