//! The RPC listener's Raft route (spec 05 §2; WIRE-005, ADR-0017).
//!
//! A peer opens a connection with [`RAFT_BYTE`](ronin_rpc::RAFT_BYTE) and
//! sends one Raft request; [`serve_raft`] answers it on the same
//! connection. Every other preamble byte is closed unanswered. Each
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
use kiyome_rpc::{Closed, Conn, Handler, ListenerConfig, Report, TokioNet};
use ronin_rpc::{Route, dispatch_table};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::machine::TypeConfig;

/// How long a routed peer gets for its request and the answer:
/// kiyome-rpc's `call_timeout` default.
pub const REQUEST_DEADLINE: Duration = Duration::from_secs(30);

/// Where the listener's lines go.
pub type Lines = Arc<dyn Fn(String) + Send + Sync>;

/// Serves `raft` to its peers on `listener` until `stop`, one Raft request
/// per connection, as `kiyome_raft::network` sends them, within
/// [`REQUEST_DEADLINE`]; reports on stderr.
pub fn serve_raft(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    stop: CancellationToken,
) -> JoinHandle<()> {
    let stderr: Lines = Arc::new(|line| {
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    });
    serve_raft_with(listener, raft, stop, REQUEST_DEADLINE, stderr)
}

/// [`serve_raft`] with the deadline after the Raft byte, reporting to
/// `lines` (tests shorten the one and collect the other).
pub fn serve_raft_with(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    stop: CancellationToken,
    deadline: Duration,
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
            deadline,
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

/// Hands each routed connection to its Raft.
#[derive(Clone)]
struct Serve {
    raft: Raft<TypeConfig>,
    deadline: Duration,
    lines: Lines,
}

impl Handler<Route> for Serve {
    async fn handle(&self, conn: Conn<Route>) {
        match conn.route {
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
