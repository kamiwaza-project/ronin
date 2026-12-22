//! RPC transport: the server RPC port's preamble bytes, on `kiyome-rpc`
//! (`docs/protocol/rpc.md` §1; spec 04 §4).
//!
//! ronin routes one byte of its own, [`RAFT_BYTE`]; every other byte is
//! refused. The `0x06` multiplexed session comes with leader forwarding.

use std::io;
use std::time::Duration;

use kiyome_raft::network::Connector;
use kiyome_rpc::{Action, BoxIo, DispatchTable, Preamble, TokioNet, dial};

/// The preamble byte of a Raft connection between ronin servers. It is
/// ronin-internal (WIRE-005, ADR-0017): Nomad servers do not speak it.
pub const RAFT_BYTE: u8 = 0x52;

/// What a connection on the RPC port is served as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// One Raft request and its response (`kiyome_raft::network::serve`).
    Raft,
}

/// The RPC port's table: [`RAFT_BYTE`] is [`Route::Raft`], every other
/// byte is unknown and closed.
#[must_use]
pub fn dispatch_table() -> DispatchTable<Route> {
    DispatchTable::new().byte(RAFT_BYTE, Action::Serve(Route::Raft))
}

/// Dials a peer's RPC port for one Raft request, behind [`RAFT_BYTE`].
#[derive(Clone, Debug)]
pub struct RpcConnector {
    /// For the connect and the preamble together.
    timeout: Duration,
}

impl Default for RpcConnector {
    /// A 5 s dial timeout.
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
        }
    }
}

impl Connector for RpcConnector {
    type Stream = BoxIo;

    async fn connect(&self, addr: &str) -> io::Result<BoxIo> {
        let preamble = Preamble {
            tls: None,
            byte: RAFT_BYTE,
        };
        dial(&TokioNet, addr, &preamble, self.timeout).await
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn the_dial_timeout_is_five_seconds() {
        assert_eq!(RpcConnector::default().timeout, Duration::from_secs(5));
    }

    // req: WIRE-005 (a Raft dial opens with ronin's own byte)
    #[tokio::test]
    async fn a_raft_dial_writes_the_raft_byte_first() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut stream = RpcConnector::default().connect(&addr).await.unwrap();
        stream.write_all(b"frame").await.unwrap();
        drop(stream);
        let (mut peer, _) = listener.accept().await.unwrap();
        let mut got = Vec::new();
        peer.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"\x52frame");
    }
}
