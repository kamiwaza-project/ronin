//! The Raft routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/operator/raft>; recorded
//! scenario `raft.toml`; jobs HTTP API plan H16, Q102, Q103). They read the
//! cluster from [`crate::ClusterStatus::servers`].
//!
//! - `GET /v1/operator/raft/configuration`: `{Index: 0, Servers}`, no index
//!   headers; it does not block. `PUT` is a bare 405.
//! - `DELETE /v1/operator/raft/peer`: by `id` only. Removing the last voter
//!   is the recorded 500, and nothing changes; any other server is removed
//!   through [`crate::ClusterControl`] (200, empty), which refuses a removal
//!   that would leave no healthy majority and waits at most 10 s for it to
//!   commit (500s; raft safety plan Q5, provisional). `GET`, `POST` and
//!   `PUT` are the 404 `Invalid method`.
//! - `PUT`/`POST /v1/operator/raft/transfer-leadership`: by `id` (a UUID,
//!   or a server's decimal Raft ID while gossip does not know it; compared
//!   exactly) or `address`; to the leader itself a `Noop`. To another voter
//!   it goes through [`crate::ClusterControl`] and waits up to 10 s for it
//!   to lead (raft operations plan Q7).
//!
//! Without a cluster control (a dev agent) every change is refused.
//!
//! [`RaftCluster`] is the cluster a server's Raft log reports.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use ronin_server::log::Log as _;
use ronin_server::raft::RaftLog;
use ronin_server::worker::BoxFuture;
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::go::quote;
use serde::{Deserialize, Serialize};

use crate::autopilot::healthy;
use crate::job_routes::ERR_NO_LEADER;
use crate::response::ApiError;
use crate::{Api, ClusterStatus, Membership, RaftServer, RaftStats};

/// How long a server may lead without an answer of a majority of the voters
/// before it counts as no leader (raft safety plan Q7, provisional).
pub const QUORUM_LOST: Duration = Duration::from_secs(2);

/// Whether a leader that a majority last `confirmed` so long ago still
/// counts as one. Just after its election none has: it counts from the first
/// answers, a moment later.
fn has_majority(confirmed: Option<Duration>) -> bool {
    confirmed.is_some_and(|ago| ago < QUORUM_LOST)
}

/// The cluster as this server's Raft log sees it (RFT-006): the leader and
/// the servers from its membership, the numbers from its metrics. While this
/// server leads without a majority there is no leader ([`QUORUM_LOST`]). Another
/// server shows the agent UUID and name of the gossip member whose `id` tag
/// gives its Raft ID; one gossip does not know shows its decimal Raft ID
/// and its address.
///
/// Each server's health is the leader's view (raft operations plan Q10,
/// Q11): its gossip status, its last contact from the log's
/// [`ronin_rpc::Contacts`], its last entry from the leader's replication,
/// judged by [`crate::autopilot::healthy`] under the stored autopilot
/// configuration. A server that does not lead knows no replication: it
/// counts a server healthy while it is alive.
#[derive(Debug)]
pub struct RaftCluster {
    log: Arc<RaftLog>,
    membership: Arc<dyn Membership>,
    id: String,
    name: String,
    since: jiff::Timestamp,
    started: Instant,
    /// Each member's health when last seen, since when, at what instant.
    stable: Mutex<BTreeMap<u64, (bool, jiff::Timestamp, Instant)>>,
}

/// One member of the configuration with its health (raft operations plan
/// Q11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    /// Its Raft ID.
    pub node: u64,
    /// How the routes report it.
    pub server: RaftServer,
    /// How long it has been unhealthy; zero while it is healthy.
    pub unhealthy_for: Duration,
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
            started: Instant::now(),
            stable: Mutex::default(),
        }
    }

    /// Every member of the configuration with its health now. A member
    /// whose health changed is stable from now; one seen first is stable
    /// since now, this server since it started.
    #[must_use]
    pub fn checks(&self) -> Vec<Check> {
        let state = self.log.reader().snapshot();
        let cfg = state
            .autopilot_config()
            .map_or_else(AutopilotConfig::default, |c| **c);
        let rows = self.rows(&cfg);
        let now = Instant::now();
        let stamp = self
            .since
            .checked_add(now.duration_since(self.started))
            .unwrap_or(self.since);
        let mut stable = self.stable.lock().unwrap_or_else(PoisonError::into_inner);
        stable.retain(|node, _| rows.iter().any(|(n, _, _)| n == node));
        rows.into_iter()
            .map(|(node, me, mut server)| {
                let first = if me { self.since } else { stamp };
                let seen = stable.entry(node).or_insert((server.healthy, first, now));
                if seen.0 != server.healthy {
                    *seen = (server.healthy, stamp, now);
                }
                server.stable_since = seen.1;
                let unhealthy_for = if server.healthy {
                    Duration::ZERO
                } else {
                    now.duration_since(seen.2)
                };
                Check {
                    node,
                    server,
                    unhealthy_for,
                }
            })
            .collect()
    }

    /// The `leader` this server `me` follows or is, unless it leads without
    /// a majority.
    fn known(&self, leader: Option<u64>, me: u64) -> Option<u64> {
        leader.filter(|l| *l != me || has_majority(self.log.confirmed()))
    }

    /// Each member's Raft ID, whether it is this server, and its row with
    /// its health under `cfg`; `stable_since` is left to [`Self::checks`].
    fn rows(&self, cfg: &AutopilotConfig) -> Vec<(u64, bool, RaftServer)> {
        let contacts = self.log.contacts();
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        let members = m.membership_config.membership();
        let voters: Vec<u64> = members.voter_ids().collect();
        let last_index = m.last_log_index.unwrap_or_default();
        let leader = self.known(m.current_leader, m.id);
        // (Raft ID, UUID, name, status) of every member gossip knows.
        let known: Vec<(u64, String, String, String)> = self
            .membership
            .members()
            .into_iter()
            .filter_map(|g| {
                let id = uuid::Uuid::parse_str(g.tags.get("id")?).ok()?;
                Some((ronin_gossip::raft_id(&id), id.to_string(), g.name, g.status))
            })
            .collect();
        members
            .nodes()
            .map(|(&node, n)| {
                // One that came back under another name shows its alive name.
                let gossip = known
                    .iter()
                    .filter(|k| k.0 == node)
                    .min_by_key(|k| k.3 != "alive");
                let me = node == m.id;
                let (id, name) = if me {
                    (self.id.clone(), self.name.clone())
                } else if let Some((_, id, name, _)) = gossip {
                    (id.clone(), name.clone())
                } else {
                    (node.to_string(), n.addr.clone())
                };
                let matched = m
                    .replication
                    .as_ref()
                    .and_then(|r| r.get(&node).copied().flatten());
                let (term, index, status, contact) = if me {
                    (m.current_term, last_index, "alive", Some(Duration::ZERO))
                } else {
                    (
                        matched.map_or(0, |l| l.leader_id.term),
                        matched.map_or(0, |l| l.index),
                        gossip.map_or("none", |k| k.3.as_str()),
                        contacts.since(&n.addr),
                    )
                };
                let mut server = RaftServer {
                    id,
                    name,
                    address: n.addr.clone(),
                    leader: leader == Some(node),
                    voter: voters.contains(&node),
                    term,
                    last_index: index,
                    serf_status: status.to_owned(),
                    last_contact: contact,
                    healthy: false,
                    stable_since: self.since,
                };
                server.healthy = if m.replication.is_some() {
                    healthy(&server, (m.current_term, last_index), cfg)
                } else {
                    server.serf_status == "alive"
                };
                (node, me, server)
            })
            .collect()
    }
}

impl ClusterStatus for RaftCluster {
    fn leader(&self) -> String {
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        self.known(m.current_leader, m.id)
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
        self.checks().into_iter().map(|c| c.server).collect()
    }

    /// Zero on the leader; on one without a majority the time since it had
    /// one ([`QUORUM_LOST`]). On another server, and a leader no majority has
    /// confirmed yet, the time since a leader's `AppendEntries` its RPC
    /// listener accepted, or since it started if none did (provisional).
    fn last_contact(&self) -> Duration {
        let metrics = self.log.raft().metrics();
        let leads = {
            let m = metrics.borrow();
            m.current_leader == Some(m.id)
        };
        let confirmed = self.log.confirmed().filter(|_| leads);
        if has_majority(confirmed) {
            return Duration::ZERO;
        }
        confirmed
            .or_else(|| self.log.heard().since())
            .unwrap_or_else(|| self.started.elapsed())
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
            commit_index: committed.map_or(applied, |c| c.max(applied)),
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
        // The refusal and the timeout texts are ronin's own (provisional,
        // plan Q7).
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

#[cfg(test)]
mod tests {
    use super::*;

    // req: RFT-002, API-003 (raft safety Q7: a leader counts as one while a
    // majority answered it less than 2 s ago)
    #[test]
    fn a_leader_counts_until_its_majority_is_2_s_ago() {
        assert_eq!(QUORUM_LOST, Duration::from_secs(2));
        assert!(!has_majority(None));
        assert!(has_majority(Some(Duration::ZERO)));
        assert!(has_majority(Some(Duration::from_millis(1999))));
        assert!(!has_majority(Some(QUORUM_LOST)));
    }
}
