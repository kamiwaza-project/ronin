//! The RPC listener's Raft route (spec 05 §2; WIRE-005, ADR-0017).
//!
//! A peer opens a connection with [`RAFT_BYTE`](ronin_rpc::RAFT_BYTE) and
//! sends one Raft request; [`serve_raft`] answers it on the same
//! connection. Every other preamble byte is closed unanswered.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use kiyome_raft::network;
use kiyome_raft::openraft::Raft;
use kiyome_rpc::{Conn, Handler, ListenerConfig, TokioNet};
use ronin_rpc::{Route, dispatch_table};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::machine::TypeConfig;

/// Serves `raft` to its peers on `listener` until `stop`, one Raft request
/// per connection, as `kiyome_raft::network` sends them.
pub fn serve_raft(
    listener: TcpListener,
    raft: Raft<TypeConfig>,
    stop: CancellationToken,
) -> JoinHandle<()> {
    let cfg = ListenerConfig {
        max_conns: NonZeroUsize::new(1024),
        max_conns_per_ip: NonZeroUsize::new(256),
        drain: Duration::from_secs(1),
        ..ListenerConfig::default()
    };
    tokio::spawn(kiyome_rpc::serve(
        TokioNet,
        listener,
        Arc::new(dispatch_table()),
        cfg,
        Serve(raft),
        |_| {},
        stop,
    ))
}

/// Hands each routed connection to its Raft.
#[derive(Clone)]
struct Serve(Raft<TypeConfig>);

impl Handler<Route> for Serve {
    async fn handle(&self, conn: Conn<Route>) {
        match conn.route {
            // An I/O error is the peer's to see: it retries the request.
            Route::Raft => {
                let _ = network::serve(&self.0, conn.io).await;
            }
        }
    }
}
