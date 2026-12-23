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

use std::fmt::Display;
use std::io::Write as _;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use kiyome_raft::network;
use kiyome_raft::openraft::Raft;
use kiyome_rpc::{
    Closed, Conn, Handler, ListenerConfig, Reply, Report, Router, SessionConfig, TokioNet,
    serve_session,
};
use ronin_rpc::{MAX_VALUE, Route, dispatch_table, unknown_method};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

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

/// Serves `raft` to its peers on `listener` until `stop`, one Raft request
/// per connection, as `kiyome_raft::network` sends them, within
/// [`REQUEST_DEADLINE`], and sessions with `router`; reports on stderr.
pub fn serve_rpc(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    router: impl Router,
    stop: CancellationToken,
) -> JoinHandle<()> {
    let stderr: Lines = Arc::new(|line| {
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    });
    serve_with(
        listener,
        (raft, router),
        stop,
        (REQUEST_DEADLINE, SESSION_IDLE, REPLY_WRITE_DEADLINE),
        stderr,
    )
}

/// [`serve_rpc`] with sessions that serve no method.
pub fn serve_raft(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    stop: CancellationToken,
) -> JoinHandle<()> {
    serve_rpc(listener, raft, Unrouted, stop)
}

/// [`serve_raft`] with `deadline` after the Raft byte and as a session's
/// idle timeout, reporting to `lines` (tests shorten the one and collect
/// the other).
pub fn serve_raft_with(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    stop: CancellationToken,
    deadline: Duration,
    lines: Lines,
) -> JoinHandle<()> {
    serve_rpc_with(
        listener,
        (raft, Unrouted),
        stop,
        (deadline, deadline),
        lines,
    )
}

/// [`serve_rpc`] with `deadline` after the Raft byte and as a session's
/// idle timeout, `write` for each session reply, reporting to `lines`.
pub fn serve_rpc_with(
    listener: TcpListener,
    (raft, router): (Raft<TypeConfig>, impl Router),
    stop: CancellationToken,
    (deadline, write): (Duration, Duration),
    lines: Lines,
) -> JoinHandle<()> {
    serve_with(
        listener,
        (raft, router),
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
    (raft, router): (Raft<TypeConfig>, impl Router),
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
            raft,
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
                    tokio::time::timeout(self.deadline, network::serve(&self.raft, conn.io)).await;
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
