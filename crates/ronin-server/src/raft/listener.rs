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
//! knows none adopts the first non-zero one, stored before it serves
//! (`raft: joined group <hex>`); one that cannot be stored is refused. A
//! server that knows one closes a request of another unanswered, and
//! reports `Raft group <hex> is not ours` once per peer IP.
//!
//! Each `AppendEntries` whose vote this server accepts is noted in the log's
//! [`Heard`]: the leader's last contact (raft safety plan Q8). openraft's
//! own vote time does not serve, since a candidate's elections touch it.

use std::collections::HashSet;
use std::fmt::Display;
use std::io::Write as _;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use kiyome_raft::network::{self, Request, Response};
use kiyome_raft::openraft::Raft;
use kiyome_raft::openraft::raft::AppendEntriesResponse;
use kiyome_rpc::{
    Closed, Conn, Handler, ListenerConfig, Reply, Report, Router, SessionConfig, TokioNet,
    serve_session,
};
use ronin_rpc::{GROUP_LEN, MAX_VALUE, Route, dispatch_table, group_hex, unknown_method};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpListener;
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
    serve_with(
        listener,
        (log, router),
        stop,
        (REQUEST_DEADLINE, SESSION_IDLE, REPLY_WRITE_DEADLINE),
        stderr,
    )
}

/// [`serve_rpc`] with sessions that serve no method.
pub fn serve_raft(listener: TcpListener, log: &RaftLog, stop: CancellationToken) -> JoinHandle<()> {
    serve_rpc(listener, log, Unrouted, stop)
}

/// [`serve_raft`] with `deadline` after the Raft byte and as a session's
/// idle timeout, reporting to `lines` (tests shorten the one and collect
/// the other).
pub fn serve_raft_with(
    listener: TcpListener,
    log: &RaftLog,
    stop: CancellationToken,
    deadline: Duration,
    lines: Lines,
) -> JoinHandle<()> {
    serve_rpc_with(listener, (log, Unrouted), stop, (deadline, deadline), lines)
}

/// [`serve_rpc`] with `deadline` after the Raft byte and as a session's
/// idle timeout, `write` for each session reply, reporting to `lines`.
pub fn serve_rpc_with(
    listener: TcpListener,
    (log, router): (&RaftLog, impl Router),
    stop: CancellationToken,
    (deadline, write): (Duration, Duration),
    lines: Lines,
) -> JoinHandle<()> {
    serve_with(
        listener,
        (log, router),
        stop,
        (deadline, deadline, write),
        lines,
    )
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

fn serve_with(
    listener: TcpListener,
    (log, router): (&RaftLog, impl Router),
    stop: CancellationToken,
    (deadline, idle, write): (Duration, Duration, Duration),
    lines: Lines,
) -> JoinHandle<()> {
    let cfg = ListenerConfig {
        max_conns: NonZeroUsize::new(1024),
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
            refused: Arc::default(),
            router,
            deadline,
            idle,
            write,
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
    /// The peer IPs refused for another group: reported once each.
    refused: Arc<Mutex<HashSet<IpAddr>>>,
    router: R,
    deadline: Duration,
    idle: Duration,
    write: Duration,
    lines: Lines,
}

impl<R: Router> Handler<Route> for Serve<R> {
    async fn handle(&self, conn: Conn<Route>) {
        match conn.route {
            Route::Session => {
                let cfg = SessionConfig {
                    // max_session_bytes keeps its default, 64 MiB.
                    max_value: MAX_VALUE,
                    draining: Some(conn.draining),
                    idle_timeout: Some(self.idle),
                    write_deadline: Some(self.write),
                    ..SessionConfig::default()
                };
                let served = serve_session(conn.io, conn.peer, self.router.clone(), cfg).await;
                if let Err(e) = served {
                    (self.lines)(line(conn.peer, format!("session failed: {e}")));
                }
            }
            Route::Raft => {
                let served =
                    tokio::time::timeout(self.deadline, self.in_group(conn.peer, conn.io)).await;
                let reason = match served {
                    Ok(Ok(())) => return,
                    Ok(Err(e)) => format!("raft request failed: {e}"),
                    Err(_) => format!("no Raft request within {:?}", self.deadline),
                };
                (self.lines)(line(conn.peer, reason));
            }
        }
    }
}

impl<R> Serve<R> {
    /// Reads `peer`'s group, then answers its Raft request on `io` unless
    /// the group is another (module docs); a refusal reports itself.
    async fn in_group(
        &self,
        peer: SocketAddr,
        mut io: impl AsyncRead + AsyncWrite + Unpin,
    ) -> std::io::Result<()> {
        let mut theirs = [0; GROUP_LEN];
        io.read_exact(&mut theirs).await?;
        if theirs != [0; GROUP_LEN] {
            match self.groups.join(theirs) {
                Ok(true) => (self.lines)(format!("raft: joined group {}", group_hex(&theirs))),
                Ok(false) if self.groups.group().get() != Some(theirs) => {
                    let first = self
                        .refused
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(peer.ip());
                    if first {
                        let reason = format!("Raft group {} is not ours", group_hex(&theirs));
                        (self.lines)(line(peer, reason));
                    }
                    return Ok(());
                }
                Ok(false) => {}
                Err(e) => {
                    (self.lines)(line(peer, format!("cannot store the Raft group: {e}")));
                    return Ok(());
                }
            }
        }
        answer_raft(&self.raft, &self.heard, io).await
    }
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

/// Answers one Raft request on `io` as `kiyome_raft::network::serve` does,
/// noting in `heard` an `AppendEntries` whose vote `raft` accepted.
async fn answer_raft(
    raft: &Raft<TypeConfig>,
    heard: &Heard,
    mut io: impl AsyncRead + AsyncWrite + Unpin,
) -> std::io::Result<()> {
    let response: Response<TypeConfig> = match network::read_frame(&mut io).await? {
        Request::Append(rpc) => {
            let answer = raft.append_entries(rpc).await;
            if answer
                .as_ref()
                .is_ok_and(|a| !matches!(a, AppendEntriesResponse::HigherVote(_)))
            {
                heard.touch();
            }
            Response::Append(answer)
        }
        Request::Vote(rpc) => Response::Vote(raft.vote(rpc).await),
        Request::Snapshot(rpc) => Response::Snapshot(raft.install_snapshot(rpc).await),
    };
    network::write_frame(&mut io, &response).await
}
