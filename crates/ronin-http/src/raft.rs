//! The Raft routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/raft>; recorded
//! scenario `raft.toml`; jobs HTTP API plan H16, Q102, Q103). They read the
//! cluster from [`crate::ClusterStatus::servers`].
//!
//! - `GET /v1/operator/raft/configuration`: `{Index: 0, Servers}`, no index
//!   headers; it does not block. `PUT` is a bare 405.
//! - `DELETE /v1/operator/raft/peer`: by `id` only. Removing the last voter
//!   is the recorded 500, and nothing changes; any other server is removed
//!   through [`crate::ClusterControl`] (200, empty). `GET`, `POST` and `PUT`
//!   are the 404 `Invalid method`.
//! - `PUT`/`POST /v1/operator/raft/transfer-leadership`: by `id` (a UUID,
//!   or a server's decimal Raft ID while gossip does not know it; compared
//!   exactly) or `address`; to the leader itself a `Noop`. To another voter
//!   it goes through [`crate::ClusterControl`] and waits up to 10 s for it
//!   to lead (raft operations plan Q7).
//!
//! Without a cluster control (a dev agent) every change is refused.
//!
//! [`RaftCluster`] is the cluster a server's Raft log reports.

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use ronin_server::raft::RaftLog;
use ronin_server::worker::BoxFuture;
use ronin_structs::go::quote;
use serde::{Deserialize, Serialize};

use crate::job_routes::ERR_NO_LEADER;
use crate::response::ApiError;
use crate::{Api, ClusterStatus, Membership, RaftServer, RaftStats};

/// The cluster as this server's Raft log sees it (RFT-006): the leader and
/// the servers from its membership, the numbers from its metrics. Another
/// server shows the agent UUID and name of the gossip member whose `id` tag
/// gives its Raft ID; one gossip does not know shows its decimal Raft ID
/// and its address.
#[derive(Debug)]
pub struct RaftCluster {
    log: Arc<RaftLog>,
    membership: Arc<dyn Membership>,
    id: String,
    name: String,
    since: jiff::Timestamp,
}

impl RaftCluster {
    /// The cluster of `log`, naming servers through `membership`; this
    /// server is `id` (the agent ID) and `name` (`<node name>.<region>`),
    /// running since `since` (autopilot's `StableSince`).
    #[must_use]
    pub fn new(
        log: Arc<RaftLog>,
        membership: Arc<dyn Membership>,
        id: String,
        name: String,
        since: jiff::Timestamp,
    ) -> Self {
        Self {
            log,
            membership,
            id,
            name,
            since,
        }
    }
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
        // (Raft ID, UUID, name, alive) of every member gossip knows.
        let known: Vec<(u64, String, String, bool)> = self
            .membership
            .members()
            .into_iter()
            .filter_map(|g| {
                let id = uuid::Uuid::parse_str(g.tags.get("id")?).ok()?;
                let alive = g.status == "alive";
                Some((ronin_gossip::raft_id(&id), id.to_string(), g.name, alive))
            })
            .collect();
        members
            .nodes()
            .map(|(&node, n)| {
                // One that came back under another name shows its alive name.
                let gossip = known.iter().filter(|k| k.0 == node).min_by_key(|k| !k.3);
                let (id, name) = if node == m.id {
                    (self.id.clone(), self.name.clone())
                } else if let Some((_, id, name, _)) = gossip {
                    (id.clone(), name.clone())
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

    fn raft_stats(&self) -> BoxFuture<'_, Option<RaftStats>> {
        Box::pin(async move {
            let committed = self
                .log
                .raft()
                .with_raft_state(|s| s.committed.map(|id| id.index))
                .await;
            Some(self.stats(committed.ok().flatten()))
        })
    }
}

impl RaftCluster {
    /// The numbers of [`ClusterStatus::raft_stats`], with the committed
    /// index openraft's state gave, `None` when it gave none.
    fn stats(&self, committed: Option<u64>) -> RaftStats {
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
        RaftStats {
            state: format!("{:?}", m.state),
            term: m.current_term,
            last_log_index: last_log.map_or(0, |id| id.index),
            last_log_term: last_log.map_or(0, |id| id.leader_id.term),
            // A stopped Raft has no state to ask: what it applied was
            // committed.
            commit_index: committed.unwrap_or(applied),
            applied_index: applied,
            num_peers: servers
                .iter()
                .filter(|s| s.voter)
                .filter(|s| s.id != self.id)
                .count(),
            latest_configuration: format!("[{}]", configuration.join(" ")),
        }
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

/// How long a transfer waits for the target to lead (raft operations plan
/// Q7).
const TRANSFER_WAIT: Duration = Duration::from_secs(10);

/// The refusal of a change of the configuration on a server without a
/// Raft cluster, a dev agent (provisional, plan Q103).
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
    let control = api
        .control
        .ok_or_else(|| ApiError::Refused(NEEDS_RAFT.into()))?;
    control
        .remove(raft_of(&id))
        .await
        .map_err(ApiError::Refused)?;
    Ok(StatusCode::OK.into_response())
}

/// The Raft ID of the server shown as `id`: its agent UUID's, or the
/// decimal Raft ID shown for one gossip does not know.
fn raft_of(id: &str) -> u64 {
    match uuid::Uuid::parse_str(id) {
        Ok(uuid) => ronin_gossip::raft_id(&uuid),
        Err(_) => id.parse().unwrap_or_default(),
    }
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
/// The recorded 400s, and the 500s of a transfer that fails (module docs).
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
        // A known ID first: a server gossip does not know has a decimal one.
        (Some(id), None) => servers.iter().find(|s| s.id == id).ok_or_else(|| {
            ApiError::BadRequest(uuid_error(&id).map_or_else(
                || format!("id {} was not found in the Raft configuration", quote(&id)),
                |e| format!("id must be a uuid: {e}"),
            ))
        })?,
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
    let control = api.control.as_ref();
    let Some(leader) = servers.iter().find(|s| s.leader) else {
        let why = if control.is_some() {
            ERR_NO_LEADER
        } else {
            NEEDS_RAFT
        };
        return Err(ApiError::Refused(why.into()));
    };
    let noop = leader.id == target.id;
    if !noop {
        let control = control.ok_or_else(|| ApiError::Refused(NEEDS_RAFT.into()))?;
        if !target.voter {
            return Err(ApiError::Refused(format!(
                "server {} is not a voter",
                target.id
            )));
        }
        tokio::time::timeout(TRANSFER_WAIT, control.transfer(raft_of(&target.id)))
            .await
            .map_err(|_| {
                ApiError::Refused(format!("leadership transfer to {} timed out", target.id))
            })?
            .map_err(ApiError::Refused)?;
    }
    Ok(Json(Transfer {
        err: None,
        from: End {
            address: &leader.address,
            id: &leader.id,
        },
        noop,
        to: End {
            address: &target.address,
            id: &target.id,
        },
    })
    .into_response())
}
