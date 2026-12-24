//! The RPC listener (spec 05 §2; WIRE-004, WIRE-005, ADR-0017).
//!
//! A peer opens a connection with [`RAFT_BYTE`](ronin_rpc::RAFT_BYTE) and
//! sends one Raft request; [`serve_rpc`] answers it on the same
//! connection. One that opens with
//! [`SESSION_BYTE`](ronin_rpc::SESSION_BYTE) gets a msgpack-RPC session
//! served by a [`Router`]. Every other preamble byte is closed unanswered.
//! Each
//! connection refused, cut or failed is reported on one line,
//! `rpc: refused <peer>: <reason>`; one served, or closed before its byte,
//! is not, nor is an accept error.
//!
//! **Group (raft safety plan Q2).** After the Raft byte a peer sends the 16
//! bytes of its Raft group ID, all zero while it knows none. A server that
//! knows one closes a request of another unanswered, and reports
//! `Raft group <hex> is not ours` once per peer IP; every other request is
//! served. A server that knows none adopts the sender's
//! (`raft: joined group <hex>`) only after it accepted an `AppendEntries`,
//! and only while the leader it then follows is in its own membership
//! ([`follows_member`]): the first heartbeat of any leader succeeds.
//!
//! **Target.** A request names the server it is for. One for another ID, as
//! a leader sends that dials a server replaced at its address, is closed
//! unanswered, and `frame for another node` is reported once per peer IP: a
//! leader repeats it with every heartbeat. "Once" holds for 1024
//! refusals.
//!
//! Each `AppendEntries` and each snapshot chunk whose vote this server accepts
//! is noted in the log's [`Heard`]: the leader's last contact (raft safety
//! plan Q8, raft liveness plan Q3). openraft's own vote time does not serve,
//! since a candidate's elections touch it.

use std::collections::HashSet;
use std::fmt::Display;
use std::io::Write as _;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use kiyome_raft::network::{self, Envelope, Request, Response};
use kiyome_raft::openraft::raft::AppendEntriesResponse;
use kiyome_raft::openraft::{BasicNode, Membership, Raft, Vote};
use kiyome_rpc::{
    BodyDeadline, Closed, Conn, Handler, ListenerConfig, Reply, Report, Router, SessionConfig,
    TokioNet, serve_session,
};
use ronin_rpc::{GROUP_LEN, MAX_VALUE, Route, dispatch_table, group_hex, unknown_method};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::log::{GroupFile, RaftLog};
use super::machine::TypeConfig;

/// How long a routed peer gets for its request and the answer:
/// kiyome-rpc's `call_timeout` default.
pub const REQUEST_DEADLINE: Duration = Duration::from_secs(30);

/// How long a session may sit without a stream before it is closed.
pub const SESSION_IDLE: Duration = Duration::from_secs(90);

/// How long a session reply may take to be written, flush and FIN
/// included (provisional): a peer that stops reading must not pin reply
/// buffers for ever.
pub const REPLY_WRITE_DEADLINE: Duration = Duration::from_secs(30);

/// The bytes all sessions of a listener may buffer of the requests they
/// read and serve (provisional). A read it cannot cover ends its stream at
/// once.
pub const RPC_READ_BUDGET: usize = 256 << 20;

/// What a listener allows its peers; the default is what [`serve_rpc`]
/// uses, tests shorten it.
#[derive(Debug, Clone, Copy)]
pub struct RpcLimits {
    /// After the Raft byte, for the request and its answer; in a session,
    /// for a request's header from its first byte, and for its body after
    /// the header: a peer that stalls must not hold the read budget for ever.
    pub deadline: Duration,
    /// A session without a stream.
    pub idle: Duration,
    /// Each session reply.
    pub write: Duration,
    /// Shared by every session.
    pub read_budget: usize,
    /// Open connections in all.
    pub max_conns: NonZeroUsize,
}

impl Default for RpcLimits {
    fn default() -> Self {
        Self {
            deadline: REQUEST_DEADLINE,
            idle: SESSION_IDLE,
            write: REPLY_WRITE_DEADLINE,
            read_budget: RPC_READ_BUDGET,
            max_conns: const { NonZeroUsize::new(1024).unwrap() },
        }
    }
}

/// How kiyome-raft refuses a request for another server.
const OTHER_NODE: &str = "frame for another node";

/// A peer IP refused, and why.
type Refusal = (IpAddr, &'static str);

/// How many refusals a listener remembers; one more, and it forgets them all
/// and reports each again (provisional).
const REFUSALS: usize = 1024;

/// Where the listener's lines go.
pub type Lines = Arc<dyn Fn(String) + Send + Sync>;

/// Serves `log`'s Raft to its peers on `listener` until `stop`, one Raft
/// request per connection, as `kiyome_raft::network` sends them, within
/// [`REQUEST_DEADLINE`], and sessions with `router`; reports on stderr.
pub fn serve_rpc(
    listener: TcpListener,
    log: &RaftLog,
    router: impl Router,
    stop: CancellationToken,
) -> JoinHandle<()> {
    let stderr: Lines = Arc::new(|line| {
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    });
    serve_rpc_with(listener, (log, router), stop, RpcLimits::default(), stderr)
}

/// [`serve_rpc`] with sessions that serve no method.
pub fn serve_raft(listener: TcpListener, log: &RaftLog, stop: CancellationToken) -> JoinHandle<()> {
    serve_rpc(listener, log, Unrouted, stop)
}

/// [`serve_raft`] with `deadline` as every time limit of [`RpcLimits`]: after
/// the Raft byte, for a session request's header and body, as a session's
/// idle timeout and as the write deadline of its replies; reporting to
/// `lines` (tests shorten the one and collect the other).
pub fn serve_raft_with(
    listener: TcpListener,
    log: &RaftLog,
    stop: CancellationToken,
    deadline: Duration,
    lines: Lines,
) -> JoinHandle<()> {
    let limits = RpcLimits {
        deadline,
        idle: deadline,
        write: deadline,
        ..RpcLimits::default()
    };
    serve_rpc_with(listener, (log, Unrouted), stop, limits, lines)
}

/// A session [`Router`] that serves no method.
#[derive(Debug, Clone, Copy)]
struct Unrouted;

impl Router for Unrouted {
    fn call(
        &self,
        method: String,
        _: Vec<u8>,
        _: SocketAddr,
    ) -> impl Future<Output = Reply> + Send {
        std::future::ready(Err(unknown_method(&method)))
    }
}

/// [`serve_rpc`] within `limits`, reporting to `lines`.
pub fn serve_rpc_with(
    listener: TcpListener,
    (log, router): (&RaftLog, impl Router),
    stop: CancellationToken,
    limits: RpcLimits,
    lines: Lines,
) -> JoinHandle<()> {
    let cfg = ListenerConfig {
        max_conns: Some(limits.max_conns),
        max_conns_per_ip: NonZeroUsize::new(256),
        drain: Duration::from_secs(1),
        ..ListenerConfig::default()
    };
    let report = Arc::clone(&lines);
    tokio::spawn(kiyome_rpc::serve(
        TokioNet,
        listener,
        Arc::new(dispatch_table()),
        cfg,
        Serve {
            raft: log.raft().clone(),
            heard: log.heard().clone(),
            groups: log.groups().clone(),
            node: log.node(),
            refused: Arc::default(),
            router,
            limits,
            reads: Arc::new(Semaphore::new(limits.read_budget)),
            lines,
        },
        move |r| {
            if let Some(line) = refusal(&r) {
                report(line);
            }
        },
        stop,
    ))
}

/// The line for a connection the listener closed: `None` when it was
/// served or closed before its byte, and for an accept error, which has no
/// peer and which the listener backs off from.
#[must_use]
pub fn refusal(r: &Report<Route>) -> Option<String> {
    match r.closed.as_ref()? {
        Closed::Eof => None,
        closed => Some(line(r.peer?, closed)),
    }
}

/// `rpc: refused <peer>: <reason>`.
fn line(peer: SocketAddr, reason: impl Display) -> String {
    format!("rpc: refused {peer}: {reason}")
}

/// Hands each routed connection to its Raft or its session router.
#[derive(Clone)]
struct Serve<R> {
    raft: Raft<TypeConfig>,
    heard: Heard,
    groups: GroupFile,
    /// This server's Raft node ID.
    node: u64,
    /// The peer IPs refused for another group or [`OTHER_NODE`]: reported
    /// once each.
    refused: Arc<Mutex<HashSet<Refusal>>>,
    router: R,
    limits: RpcLimits,
    /// The read budget every session shares.
    reads: Arc<Semaphore>,
    lines: Lines,
}

impl<R: Router> Handler<Route> for Serve<R> {
    async fn handle(&self, conn: Conn<Route>) {
        match conn.route {
            Route::Session => {
                let cfg = SessionConfig {
                    max_value: MAX_VALUE,
                    budget: Some(Arc::clone(&self.reads)),
                    header_deadline: Some(self.limits.deadline),
                    body_deadline: Some(BodyDeadline {
                        after: self.limits.deadline,
                        text: format!("no request body within {:?}", self.limits.deadline),
                    }),
                    draining: Some(conn.draining),
                    idle_timeout: Some(self.limits.idle),
                    write_deadline: Some(self.limits.write),
                    ..SessionConfig::default()
                };
                let served = serve_session(conn.io, conn.peer, self.router.clone(), cfg).await;
                if let Err(e) = served {
                    (self.lines)(line(conn.peer, format!("session failed: {e}")));
                }
            }
            Route::Raft => {
                let deadline = self.limits.deadline;
                let served =
                    tokio::time::timeout(deadline, self.in_group(conn.peer, conn.io)).await;
                let reason = match served {
                    Ok(Ok(())) => return,
                    Ok(Err(e)) => {
                        let e = e.to_string();
                        if e == OTHER_NODE && !self.first(conn.peer, OTHER_NODE) {
                            return;
                        }
                        format!("raft request failed: {e}")
                    }
                    Err(_) => format!("no Raft request within {deadline:?}"),
                };
                (self.lines)(line(conn.peer, reason));
            }
        }
    }
}

impl<R> Serve<R> {
    /// Whether `peer`'s IP is refused for `why` for the first time.
    fn first(&self, peer: SocketAddr, why: &'static str) -> bool {
        let mut refused = self.refused.lock().unwrap_or_else(PoisonError::into_inner);
        note(&mut refused, (peer.ip(), why))
    }

    /// Reads `peer`'s group, then answers its Raft request on `io` unless
    /// the group is another (module docs); a refusal reports itself.
    async fn in_group(
        &self,
        peer: SocketAddr,
        mut io: impl AsyncRead + AsyncWrite + Unpin,
    ) -> std::io::Result<()> {
        let mut theirs = [0; GROUP_LEN];
        io.read_exact(&mut theirs).await?;
        let theirs = Some(theirs).filter(|id| *id != [0; GROUP_LEN]);
        let ours = self.groups.group().get();
        if let (Some(ours), Some(theirs)) = (ours, theirs)
            && ours != theirs
        {
            if self.first(peer, "group") {
                let reason = format!("Raft group {} is not ours", group_hex(&theirs));
                (self.lines)(line(peer, reason));
            }
            return Ok(());
        }
        let envelope: Envelope<TypeConfig> = network::read_frame(&mut io).await?;
        network::check_target(&envelope, &self.node)?;
        let chunk_vote = match &envelope.request {
            Request::Snapshot(chunk) => Some(chunk.vote),
            _ => None,
        };
        let response = network::respond(&self.raft, envelope.request).await;
        let accepted = match &response {
            Response::Append(Ok(a)) => !matches!(a, AppendEntriesResponse::HigherVote(_)),
            // The answer to a refused chunk carries the higher vote.
            Response::Snapshot(Ok(a)) => Some(a.vote) <= chunk_vote,
            _ => false,
        };
        if accepted {
            self.heard.touch();
        }
        let matched = matches!(
            response,
            Response::Append(Ok(
                AppendEntriesResponse::Success | AppendEntriesResponse::PartialSuccess(_)
            ))
        );
        network::write_frame(&mut io, &response).await?;
        if let (None, Some(theirs), true) = (ours, theirs, matched) {
            let me = self.node;
            let member = self.raft.with_raft_state(move |st| {
                let members = st.membership_state.effective().membership();
                follows_member(st.vote_ref(), members, me)
            });
            // A Raft that stopped follows nobody.
            if member.await.unwrap_or(false) {
                self.groups
                    .join(theirs, |line| (self.lines)(line.to_owned()));
            }
        }
        Ok(())
    }
}

/// Notes `refusal` in `refused`, forgetting all others when that is full;
/// whether it is new there.
fn note(refused: &mut HashSet<Refusal>, refusal: Refusal) -> bool {
    if refused.len() >= REFUSALS && !refused.contains(&refusal) {
        refused.clear();
    }
    refused.insert(refusal)
}

/// Whether server `me` with `vote` follows a leader other than itself that
/// `members` holds. Node IDs come from agent UUIDs, so another group's
/// leader is no member unless its log replaced ours.
fn follows_member(vote: &Vote<u64>, members: &Membership<u64, BasicNode>, me: u64) -> bool {
    let leader = vote.leader_id.node_id;
    vote.is_committed() && leader != me && members.get_node(&leader).is_some()
}

/// When a leader last contacted this server (raft safety plan Q8).
#[derive(Debug, Clone, Default)]
pub struct Heard(Arc<Mutex<Option<Instant>>>);

impl Heard {
    /// How long ago a leader last contacted this server; `None` if none
    /// did since it started.
    #[must_use]
    pub fn since(&self) -> Option<Duration> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map(|at| at.elapsed())
    }

    fn touch(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;

    // req: WIRE-005 (a listener remembers the refusals of 1024 peers: one
    // more forgets them all, so peers with ever new addresses cost no memory)
    #[test]
    fn refusals_are_remembered_for_1024_peers() {
        let mut refused = HashSet::new();
        let peer = |n: u32| (IpAddr::from((n + 1).to_be_bytes()), "group");
        for n in 0..1024 {
            assert!(note(&mut refused, peer(n)), "{n}");
        }
        // The set is full: a peer in it is still known.
        assert!(!note(&mut refused, peer(0)));
        assert_eq!(refused.len(), 1024);
        assert!(note(&mut refused, peer(1024)));
        assert_eq!(refused, HashSet::from([peer(1024)]));
        assert!(note(&mut refused, peer(0)), "reported again");
    }

    // req: RFT-002 (raft safety Q2: a group is adopted only from an
    // elected leader in this server's membership, a learner too, and never
    // from this server itself)
    #[test]
    fn only_a_leader_in_the_membership_is_followed() {
        let nodes = BTreeMap::from([1, 2, 3].map(|n| (n, BasicNode::default())));
        let members = Membership::new(vec![BTreeSet::from([1, 2])], nodes);
        for (vote, follows) in [
            (Vote::new_committed(5, 1), true),
            (Vote::new_committed(5, 3), true),
            (Vote::new(5, 1), false),
            (Vote::new_committed(5, 2), false),
            (Vote::new_committed(5, 9), false),
        ] {
            assert_eq!(follows_member(&vote, &members, 2), follows, "{vote}");
        }
    }
}
