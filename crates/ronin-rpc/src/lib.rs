//! RPC transport: the server RPC port's preamble bytes, on `kiyome-rpc`
//! (`docs/protocol/rpc.md` §1; spec 04 §4).
//!
//! ronin routes [`RAFT_BYTE`], its own, and [`SESSION_BYTE`], the observed
//! multiplexed session, on which it serves ronin-internal methods
//! ([`METHOD_HTTP`], [`METHOD_ELECT`]; WIRE-004, ADR-0017); every other byte
//! is refused.

use std::io;
use std::time::Duration;

use kiyome_raft::network::Connector;
use kiyome_rpc::{
    Action, BoxIo, CallError, DispatchTable, ErrorReply, Preamble, ReadError, TokioNet, dial,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// The preamble byte of a Raft connection between ronin servers. It is
/// ronin-internal (WIRE-005, ADR-0017): Nomad servers do not speak it.
pub const RAFT_BYTE: u8 = 0x52;

/// The preamble byte of a multiplexed msgpack-RPC session (`rpc.md` §1).
// shortcut: no per-stream type byte, add it when kiyome-rpc supports Nomad's 0x01 (Phase 2
// clients)
pub const SESSION_BYTE: u8 = 0x06;

/// The largest msgpack value a session reads: a forwarded request or its
/// answer, whole.
pub const MAX_VALUE: usize = 16 << 20;

/// Forwards an HTTP request to the leader: [`HttpRequest`] →
/// [`HttpResponse`] (ronin-internal).
pub const METHOD_HTTP: &str = "Ronin.Http";

/// Asks a server to start an election: `()` → `()` (ronin-internal).
pub const METHOD_ELECT: &str = "Ronin.Elect";

/// A forwarded request or its answer over [`MAX_VALUE`] (provisional).
pub const ERR_TOO_LARGE: &str = "forwarded request exceeds 16 MiB";
/// No answer from the leader in time (provisional).
pub const ERR_TIMED_OUT: &str = "forwarding to the leader timed out";

/// Why a forwarded call failed, as its 500 says it.
#[must_use]
pub fn forward_error(e: CallError) -> String {
    match e {
        CallError::Timeout => ERR_TIMED_OUT.to_owned(),
        CallError::Read(ReadError::TooLarge { .. }) => ERR_TOO_LARGE.to_owned(),
        e => e.to_string(),
    }
}

/// What a connection on the RPC port is served as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// One Raft request and its response (`kiyome_raft::network::serve`).
    Raft,
    /// A msgpack-RPC session (`kiyome_rpc::serve_session`).
    Session,
}

/// The RPC port's table: [`RAFT_BYTE`] is [`Route::Raft`],
/// [`SESSION_BYTE`] is [`Route::Session`], every other byte is unknown and
/// closed.
#[must_use]
pub fn dispatch_table() -> DispatchTable<Route> {
    DispatchTable::new()
        .byte(RAFT_BYTE, Action::Serve(Route::Raft))
        .byte(SESSION_BYTE, Action::Serve(Route::Session))
}

/// The answer to a method a session does not serve.
#[must_use]
pub fn unknown_method(name: &str) -> ErrorReply {
    format!("unknown method {name}").into()
}

/// An HTTP request a server forwards to its leader ([`METHOD_HTTP`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpRequest {
    /// `GET`, `PUT`, ….
    pub method: String,
    /// The path and the query, as the client sent them.
    pub path_and_query: String,
    /// The headers, in order; a repeated header repeats.
    pub headers: Vec<(String, String)>,
    /// The body.
    #[serde(with = "raw")]
    pub body: Vec<u8>,
}

/// The leader's answer to an [`HttpRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpResponse {
    /// The status code.
    pub status: u16,
    /// The headers, in order.
    pub headers: Vec<(String, String)>,
    /// The body.
    #[serde(with = "raw")]
    pub body: Vec<u8>,
}

/// Bytes as one msgpack raw value, not an array of integers.
mod raw {
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct Raw;
        impl serde::de::Visitor<'_> for Raw {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, v: &[u8]) -> Result<Vec<u8>, E> {
                Ok(v.to_vec())
            }
        }
        d.deserialize_byte_buf(Raw)
    }
}

/// The most msgpack elements a session body decodes: far more than an HTTP
/// request's headers, far fewer than a 16 MiB value could announce.
const MAX_ELEMENTS: u64 = 1 << 16;

/// `value` as a session body (msgpack).
///
/// # Errors
/// Why it has no msgpack form.
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    kiyome_codec::to_vec(value).map_err(|e| e.to_string())
}

/// A session body (msgpack) as `T`, within a bound on its elements.
///
/// # Errors
/// Why it is malformed, not a `T`, or has too many elements.
pub fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, String> {
    let mut opts = kiyome_codec::Options::default();
    opts.max_elements = Some(MAX_ELEMENTS);
    kiyome_codec::from_slice_with(body, opts).map_err(|e| e.to_string())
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

    // req: WIRE-004 (a forwarded request and its answer cross a session as
    // msgpack, bodies as one raw value)
    #[test]
    fn forwarded_requests_and_answers_round_trip() {
        let req = HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/jobs?pretty".into(),
            headers: vec![("a".into(), "1".into()), ("a".into(), "2".into())],
            body: b"{}".to_vec(),
        };
        let bytes = encode(&req).unwrap();
        assert_eq!(&bytes[1..9], b"\xa4body\xa2{}", "{bytes:x?}");
        assert_eq!(decode::<HttpRequest>(&bytes).unwrap(), req);
        let resp = HttpResponse {
            status: 500,
            headers: vec![("b".into(), "c".into())],
            body: vec![0xff; 300],
        };
        assert_eq!(
            decode::<HttpResponse>(&encode(&resp).unwrap()).unwrap(),
            resp
        );
        assert!(decode::<HttpResponse>(&encode(&req).unwrap()).is_err());
        let not_bytes = encode(&std::collections::BTreeMap::from([("body", 1_u8)])).unwrap();
        let err = decode::<HttpResponse>(&not_bytes).unwrap_err();
        assert!(err.contains("expected bytes"), "{err}");
        assert_eq!(
            encode(&u128::MAX).unwrap_err(),
            "u128 does not fit in msgpack"
        );
    }

    // req: WIRE-004 (a session body decodes within a bound on its elements)
    #[test]
    fn a_body_with_too_many_elements_is_refused() {
        let pair = ("a".to_owned(), String::new());
        let at_most = |n: usize| HttpRequest {
            headers: vec![pair.clone(); n],
            ..HttpRequest::default()
        };
        // Each header is an element and an array of two: four units.
        assert!(decode::<HttpRequest>(&encode(&at_most(16_000)).unwrap()).is_ok());
        let err = decode::<HttpRequest>(&encode(&at_most(16_400)).unwrap()).unwrap_err();
        assert_eq!(err, "input exceeds the decode budget of 65536 units");
    }

    // req: WIRE-004 (a forward that times out or whose answer is too large
    // says so; any other failure as the call says it)
    #[test]
    fn failed_forwards_say_why() {
        assert_eq!(forward_error(CallError::Timeout), ERR_TIMED_OUT);
        let large = CallError::Read(ReadError::TooLarge { limit: MAX_VALUE });
        assert_eq!(forward_error(large), ERR_TOO_LARGE);
        assert_eq!(forward_error(CallError::Remote("no".into())), "no");
    }

    // req: WIRE-004 (a method a session does not serve is named)
    #[test]
    fn an_unknown_method_is_named() {
        assert_eq!(unknown_method("A.B").text, "unknown method A.B");
        assert!(!unknown_method("A.B").end_stream);
    }
}
