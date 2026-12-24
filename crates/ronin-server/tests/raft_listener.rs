//! The RPC listener that serves Raft, and the group identity it checks
//! (RFT-002, WIRE-005).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_raft::openraft::network::{RPCOption, RaftNetwork};
use kiyome_raft::openraft::raft::{AppendEntriesRequest, AppendEntriesResponse};
use kiyome_raft::openraft::{BasicNode, Entry as RaftEntry, LogId, ServerState, Vote};
use kiyome_rpc::{CallError, Pool, PoolConfig, Preamble, Reply, Router, TokioNet};
use ronin_rpc::{GROUP_LEN, MAX_VALUE, METHOD_HTTP, RAFT_BYTE, SESSION_BYTE, group_hex};
use ronin_server::log::{Log, LogError};
use ronin_server::raft::{
    Entry, GROUP_KIND, RpcLimits, TypeConfig, serve_raft, serve_raft_with, serve_rpc_with,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

mod support;

use support::{
    Server, Serving, WAIT, ask, assert_identical, default_policy, dialler, dirs, eval_write,
    first_entry, group, group_file, leader, log_id, settle, single, stored, vote_as,
};

/// Sends node 2 at `addr` the append of leader 9 in `term` as a member of
/// `group`: `entries` after `prev`.
async fn append_as(
    addr: &str,
    group: Option<[u8; GROUP_LEN]>,
    term: u64,
    (prev_log_id, entries): (Option<LogId<u64>>, Vec<RaftEntry<TypeConfig>>),
) -> Result<AppendEntriesResponse<u64>, String> {
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(term, 9),
        prev_log_id,
        entries,
        leader_commit: None,
    };
    let mut client = dialler((addr, 2), group).await;
    let answered = client.append_entries(request, RPCOption::new(WAIT)).await;
    answered.map_err(|e| e.to_string())
}

/// Waits until `s` knows its group; the ID.
async fn grouped(s: &Server) -> [u8; GROUP_LEN] {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(id) = s.log.group().get() {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the server adopts a group")
}

/// Node 2 in `dir` leading alone without a group ID, as R2b left it.
async fn old_leader(dir: &Path) -> Server {
    let s = Server::start(2, dir, default_policy()).await;
    let members = BTreeMap::from([(2, BasicNode::new(&s.addr))]);
    s.raft().initialize(members).await.unwrap();
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "it leads")
        .await
        .unwrap();
    s
}

/// Sends the preamble `byte` alone to `addr`; what comes back before the
/// listener closes.
async fn send_byte(addr: &str, byte: u8) -> io::Result<Vec<u8>> {
    let mut conn = TcpStream::connect(addr).await?;
    conn.write_all(&[byte]).await?;
    let mut reply = Vec::new();
    conn.read_to_end(&mut reply).await.map(|_| reply)
}

/// The listener closed the connection without a reply. Closing with the
/// frame unread may reset the connection instead of ending it.
fn assert_unanswered(asked: io::Result<Vec<u8>>) {
    match asked {
        Ok(reply) => assert!(reply.is_empty(), "{reply:?}"),
        Err(e) => assert!(
            matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ),
            "{e}"
        ),
    }
}

// req: WIRE-005 (the RPC listener serves Raft only behind ronin's own
// preamble byte: a byte it does not route is closed unanswered)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_preamble_byte_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    ask(&s.addr).await.expect("ronin's byte gets a vote reply");
    assert_unanswered(send_byte(&s.addr, 0x01).await);
}

// req: WIRE-004 (behind the session byte the listener serves msgpack-RPC;
// a Raft listener without a router refuses every method by name)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raft_listener_session_refuses_every_method() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let called = sessions()
        .call(&s.addr, METHOD_HTTP, &[0xc0])
        .await
        .unwrap_err();
    assert_eq!(called.to_string(), "unknown method Ronin.Http");
}

// req: WIRE-005 (one address holds at most 256 open RPC connections; a
// slot frees when its connection closes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_address_holds_at_most_256_connections() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let mut held = Vec::new();
    for _ in 0..256 {
        held.push(TcpStream::connect(&s.addr).await.unwrap());
    }
    assert!(ask(&s.addr).await.is_err(), "the 257th is closed");
    drop(held);
    tokio::time::timeout(WAIT, async {
        while ask(&s.addr).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

// req: WIRE-004 (a session without streams is closed after its idle
// timeout)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_session_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (addr, _lines, _serving) = reporting(&s, Duration::from_millis(200)).await;
    let mut session = TcpStream::connect(&addr).await.unwrap();
    session.write_all(&[SESSION_BYTE]).await.unwrap();
    let mut rest = Vec::new();
    tokio::time::timeout(WAIT, session.read_to_end(&mut rest))
        .await
        .expect("closed when idle")
        .unwrap();
}

/// Serves `s`'s Raft and sessions with `router` within `limits` on a
/// second listener: its address, the token that stops it and its task.
async fn limited(
    s: &Server,
    router: impl Router,
    limits: RpcLimits,
) -> (String, CancellationToken, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = CancellationToken::new();
    let task = serve_rpc_with(
        listener,
        (&s.log, router),
        stop.clone(),
        limits,
        Arc::new(|_| {}),
    );
    (addr, stop, task)
}

/// The session byte, then a yamux data frame (SYN, stream 1) holding the
/// header `{Seq: 0, ServiceMethod: "A.B"}` and `body`.
fn opening(body: &[u8]) -> Vec<u8> {
    let request = [
        &[0x82, 0xa3][..],
        b"Seq",
        &[0x00, 0xad],
        b"ServiceMethod",
        &[0xa3],
        b"A.B",
        body,
    ]
    .concat();
    [vec![SESSION_BYTE], data_frame(1, &request)].concat()
}

/// A yamux data frame with `flags` (1 SYN) holding `data` for stream 1.
fn data_frame(flags: u8, data: &[u8]) -> Vec<u8> {
    let mut frame = vec![0, 0, 0, flags, 0, 0, 0, 1];
    frame.extend(u32::try_from(data.len()).unwrap().to_be_bytes());
    frame.extend(data);
    frame
}

/// The stream data a raw session client gets until a yamux frame carries
/// `flag` (4 FIN, 8 RST).
async fn until_flag(client: &mut TcpStream, flag: u16) -> Vec<u8> {
    let read = async {
        let mut got = Vec::new();
        loop {
            let mut head = [0u8; 12];
            client.read_exact(&mut head).await.unwrap();
            let length = u32::from_be_bytes(head[8..].try_into().unwrap()) as usize;
            if head[1] == 0 {
                let mut data = vec![0; length];
                client.read_exact(&mut data).await.unwrap();
                got.extend(data);
            }
            if u16::from_be_bytes([head[2], head[3]]) & flag != 0 {
                return got;
            }
        }
    };
    tokio::time::timeout(WAIT, read)
        .await
        .expect("a frame with the flag")
}

/// A pool of sessions with the default limits.
fn sessions() -> Pool<TokioNet> {
    Pool::new(
        TokioNet,
        PoolConfig::new(Preamble {
            tls: None,
            byte: SESSION_BYTE,
        }),
    )
}

/// A msgpack bin 32 value of `len` bytes in all.
fn bin32(len: usize) -> Vec<u8> {
    let mut v = vec![0xc6];
    v.extend(u32::try_from(len - 5).unwrap().to_be_bytes());
    v.resize(len, 0);
    v
}

/// A session router whose `Hold` keeps its request until `open`; every
/// other call is answered `nil` at once.
#[derive(Clone, Default)]
struct Holding {
    held: Arc<Notify>,
    open: Arc<Notify>,
}

impl Router for Holding {
    async fn call(&self, method: String, _: Vec<u8>, _: std::net::SocketAddr) -> Reply {
        if method == "Hold" {
            self.held.notify_one();
            self.open.notified().await;
        }
        Ok(vec![0xc0])
    }
}

// req: WIRE-004 (raft safety Q9: the sessions of a listener share one read
// budget: while one session's request holds most of it, a large request of
// another fails, and small ones and the first session go on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_share_one_read_budget() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let router = Holding::default();
    // A read needs up to twice its value, a request being served once.
    let limits = RpcLimits {
        read_budget: 2 << 20,
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, router.clone(), limits).await;
    let (first, second) = (Arc::new(sessions()), sessions());
    let large = bin32(900 << 10);
    second.call(&addr, "Any", &large).await.expect("it fits");
    let hold = {
        let (first, addr, large) = (Arc::clone(&first), addr.clone(), large.clone());
        tokio::spawn(async move { first.call(&addr, "Hold", &large).await })
    };
    tokio::time::timeout(WAIT, router.held.notified())
        .await
        .expect("the first session's request is served");
    let over = second.call(&addr, "Any", &large).await;
    assert!(matches!(over, Err(CallError::Io(_))), "{over:?}");
    first.call(&addr, "Any", &[0xc0]).await.unwrap();
    second.call(&addr, "Any", &[0xc0]).await.unwrap();
    router.open.notify_one();
    assert_eq!(hold.await.unwrap().unwrap(), [0xc0]);
    second.call(&addr, "Any", &large).await.expect("it is free");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (a request whose body stalls is refused at the deadline
// instead of holding the shared read budget for ever)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_body_that_stalls_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let limits = RpcLimits {
        deadline: Duration::from_millis(200),
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Holding::default(), limits).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    // The body announces 100 bytes and ends after one.
    client.write_all(&opening(&[0xc4, 100, 0])).await.unwrap();
    let got = until_flag(&mut client, 4).await;
    let text: &[u8] = b"no request body within 200ms";
    assert!(got.windows(text.len()).any(|w| w == text), "{got:?}");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (raft liveness Q2: a request header that stalls ends its
// stream at the deadline, without a reply; a stream idle for longer than that
// is not ended)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_header_ends_its_stream() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let deadline = Duration::from_millis(200);
    let limits = RpcLimits {
        deadline,
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Holding::default(), limits).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&opening(&[0xc0])).await.unwrap();
    // Answered, the stream is idle.
    tokio::time::sleep(3 * deadline).await;
    let stalled = std::time::Instant::now();
    let half = data_frame(0, &[0x82, 0xa3, b'S']);
    client.write_all(&half).await.unwrap();
    let got = until_flag(&mut client, 4).await;
    assert!(stalled.elapsed() >= deadline, "the idle stream was ended");
    let replies = got.windows(13).filter(|w| w == b"ServiceMethod").count();
    assert_eq!(replies, 1, "{got:?}");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (a session reads values up to 16 MiB and none above)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_over_16_mib_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let pool = sessions();
    let most = pool.call(&s.addr, "A.B", &bin32(MAX_VALUE)).await;
    assert_eq!(most.unwrap_err().to_string(), "unknown method A.B");
    // Ended unanswered as soon as the body announces its size.
    let mut client = TcpStream::connect(&s.addr).await.unwrap();
    let head = &bin32(MAX_VALUE + 1)[..5];
    client.write_all(&opening(head)).await.unwrap();
    assert_eq!(until_flag(&mut client, 4).await, b"");
}

// req: WIRE-005 (a connection over the listener's limit is closed; a slot
// frees when one closes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_over_the_limit_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let limits = RpcLimits {
        max_conns: 2.try_into().unwrap(),
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Big, limits).await;
    let held = [
        TcpStream::connect(&addr).await.unwrap(),
        TcpStream::connect(&addr).await.unwrap(),
    ];
    assert!(ask(&addr).await.is_err(), "the third is closed");
    drop(held);
    tokio::time::timeout(WAIT, async {
        while ask(&addr).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a slot is free again");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (a stopping listener lets a call in progress finish for up
// to 1 s, then cuts it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_listener_drains_calls_for_a_second() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    for finishes in [true, false] {
        let router = Holding::default();
        let (addr, stop, task) = limited(&s, router.clone(), RpcLimits::default()).await;
        let call = tokio::spawn(async move { sessions().call(&addr, "Hold", &[0xc0]).await });
        tokio::time::timeout(WAIT, router.held.notified())
            .await
            .expect("the call is served");
        let stopped = std::time::Instant::now();
        stop.cancel();
        if finishes {
            tokio::time::sleep(Duration::from_millis(100)).await;
            router.open.notify_one();
        }
        task.await.unwrap();
        assert_eq!(call.await.unwrap().is_ok(), finishes);
        let took = stopped.elapsed().as_secs_f32();
        assert!(finishes || (1.0..3.0).contains(&took), "{took}");
    }
}

/// A session router that answers every call with a reply far over a yamux
/// stream window (256 KiB).
#[derive(Clone)]
struct Big;

impl Router for Big {
    fn call(
        &self,
        _: String,
        _: Vec<u8>,
        _: std::net::SocketAddr,
    ) -> impl Future<Output = Reply> + Send {
        std::future::ready(Ok(vec![0; 1 << 20]))
    }
}

// req: WIRE-004 (a session reply a peer does not read is cut at the write
// deadline instead of being held for ever)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reply_the_peer_does_not_read_is_cut_at_the_write_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let limits = RpcLimits {
        write: Duration::from_millis(300),
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Big, limits).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&opening(&[0xc0])).await.unwrap();
    // The client reads only now, after the reply stalled on the window:
    // the stream must end in a reset (flag 8) rather than hang.
    tokio::time::sleep(Duration::from_millis(600)).await;
    until_flag(&mut client, 8).await;
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (a stopping listener closes an idle session at once
// instead of cutting it after its drain time of 1 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_listener_closes_idle_sessions_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let task = serve_raft(listener, &s.log, stop.clone());
    let mut session = TcpStream::connect(addr).await.unwrap();
    session.write_all(&[SESSION_BYTE]).await.unwrap();
    // Routed before the stop.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stopped = std::time::Instant::now();
    stop.cancel();
    let mut rest = Vec::new();
    let _ = session.read_to_end(&mut rest).await;
    task.await.unwrap();
    assert!(
        stopped.elapsed() < Duration::from_millis(500),
        "{:?}",
        stopped.elapsed()
    );
}

/// A second RPC listener on `s`'s Raft, cutting a routed connection after
/// `deadline`; its address and the lines it reports.
async fn reporting(s: &Server, deadline: Duration) -> (String, Arc<Mutex<Vec<String>>>, Serving) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let stop = CancellationToken::new();
    let sink = Arc::clone(&lines);
    let task = serve_raft_with(
        listener,
        &s.log,
        stop.clone(),
        deadline,
        Arc::new(move |line| sink.lock().unwrap().push(line)),
    );
    (addr, lines, Mutex::new(Some((stop, task))))
}

/// Waits until one of `lines` ends with `reason`; returns it.
async fn reported(lines: &Mutex<Vec<String>>, reason: &str) -> String {
    tokio::time::timeout(WAIT, async {
        loop {
            let found = lines
                .lock()
                .unwrap()
                .iter()
                .find(|l| l.ends_with(reason))
                .cloned();
            if let Some(line) = found {
                return line;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no line ending {reason:?}: {lines:?}"))
}

// req: WIRE-005 (a refused or failed RPC connection prints one line naming
// the peer and why; a served one and one closed before its byte print
// nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_connections_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (addr, lines, _serving) = reporting(&s, Duration::from_millis(200)).await;
    ask(&addr).await.expect("a served request");
    drop(TcpStream::connect(&addr).await.unwrap());
    assert_unanswered(send_byte(&addr, 0x01).await);
    let line = reported(&lines, ": unrecognized RPC byte 0x01").await;
    assert!(line.starts_with("rpc: refused 127.0.0.1:"), "{line}");
    // A peer that sends the Raft byte and then nothing is cut at the
    // deadline.
    let mut silent = TcpStream::connect(&addr).await.unwrap();
    silent.write_all(&[RAFT_BYTE]).await.unwrap();
    let mut rest = Vec::new();
    tokio::time::timeout(WAIT, silent.read_to_end(&mut rest))
        .await
        .expect("cut at the deadline")
        .unwrap();
    reported(&lines, ": no Raft request within 200ms").await;
    // One that ends its request early, after its group.
    let mut early = TcpStream::connect(&addr).await.unwrap();
    let cut = [&[RAFT_BYTE][..], &[0; GROUP_LEN], &[0]].concat();
    early.write_all(&cut).await.unwrap();
    early.shutdown().await.unwrap();
    let _ = early.read_to_end(&mut rest).await;
    let line = reported(&lines, "unexpected end of file").await;
    assert!(line.contains(": raft request failed: "), "{line}");
    // A session that is no yamux.
    let mut garbled = TcpStream::connect(&addr).await.unwrap();
    garbled.write_all(&[SESSION_BYTE; 13]).await.unwrap();
    let _ = garbled.read_to_end(&mut rest).await;
    tokio::time::timeout(WAIT, async {
        while lines.lock().unwrap().len() < 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let line = lines.lock().unwrap()[3].clone();
    assert!(line.contains(": session failed: yamux: "), "{line}");
    assert_eq!(lines.lock().unwrap().len(), 4, "{lines:?}");
}

// --- Group identity (raft safety plan Q1, Q2) ---

/// What `s`'s Raft shows of its log and vote, once it applied its log.
async fn log_state(s: &Server) -> impl PartialEq + std::fmt::Debug {
    let m = s
        .raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.last_applied.map(|id| id.index) == m.last_log_index,
            "the log is applied",
        )
        .await
        .unwrap();
    (
        m.vote,
        m.last_log_index,
        m.last_applied,
        m.membership_config,
    )
}

// req: RFT-002, WIRE-005 (a Raft request of another group is closed
// unanswered and changes nothing; the refusal prints one line per peer IP;
// our own group and an unknown one are served)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_group_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let ours = s
        .log
        .group()
        .get()
        .expect("the bootstrapper founds the group");
    let (addr, lines, _serving) = reporting(&s, WAIT).await;
    let before = log_state(&s).await;
    let theirs = [0x5a; GROUP_LEN];
    for _ in 0..3 {
        // Served, the higher term would take the vote.
        let refused = vote_as((&addr, 1), Some(theirs), Vote::new(99, 9)).await;
        assert!(refused.is_err(), "{refused:?}");
    }
    let reason = format!(": Raft group {} is not ours", group_hex(&theirs));
    let line = reported(&lines, &reason).await;
    assert!(line.starts_with("rpc: refused 127.0.0.1:"), "{line}");
    let answered = vote_as((&addr, 1), Some(ours), Vote::new(0, 9)).await;
    answered.expect("our group is served");
    ask(&addr).await.expect("no group is served");
    assert_eq!(log_state(&s).await, before);
    assert_eq!(s.log.group().get(), Some(ours));
    assert_eq!(*lines.lock().unwrap(), [line]);
}

// req: RFT-002 (a Raft request names the server it is for: one for another
// ID, as a leader sends to a server replaced at its address, is closed
// unanswered and changes nothing; it prints one line per peer IP)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_for_another_node_id_is_not_answered() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let ours = s.log.group().get();
    let (addr, lines, _serving) = reporting(&s, WAIT).await;
    let before = log_state(&s).await;
    for _ in 0..3 {
        // Served, the higher term would take the vote.
        let refused = vote_as((&addr, 2), ours, Vote::new(99, 9)).await;
        assert!(refused.is_err(), "{refused:?}");
    }
    let line = reported(&lines, ": raft request failed: frame for another node").await;
    vote_as((&addr, 1), ours, Vote::new(0, 9)).await.unwrap();
    assert_eq!(log_state(&s).await, before);
    assert_eq!(*lines.lock().unwrap(), [line]);
}

// req: RFT-002 (Q2: only a leader in this server's own membership binds it
// to a group: a bare prefix, a vote and the heartbeat of a foreign leader
// are served as before, but adopt nothing, on a fresh server and on a
// leader without an ID)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stranger_binds_no_server_to_its_group() {
    let (df, dl) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let fresh = Server::start(2, df.path(), default_policy()).await;
    let leads = old_leader(dl.path()).await;
    let foreign = [0x11; GROUP_LEN];
    for (s, dir) in [(&fresh, &df), (&leads, &dl)] {
        let mut bare = TcpStream::connect(&s.addr).await.unwrap();
        let prefix = [&[RAFT_BYTE][..], &foreign].concat();
        bare.write_all(&prefix).await.unwrap();
        bare.shutdown().await.unwrap();
        let _ = bare.read_to_end(&mut Vec::new()).await;
        let voted = vote_as((&s.addr, 2), Some(foreign), Vote::new(0, 9)).await;
        voted.expect("a vote is served");
        // A new leader's first heartbeat always succeeds.
        let beat = append_as(&s.addr, Some(foreign), 99, (None, vec![])).await;
        assert!(
            matches!(beat, Ok(AppendEntriesResponse::Success)),
            "{beat:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(s.log.group().get(), None);
        assert!(!group_file(dir.path()).exists());
    }
}

// req: RFT-002 (Q2: a fresh server adopts and stores the ID once the log
// its leader sent holds the membership; not from a conflicting append)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_adopts_the_group_of_its_leader() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let (addr, lines, _serving) = reporting(&s, WAIT).await;
    let ours = [0x11; GROUP_LEN];
    let sent = append_as(&addr, None, 1, (None, vec![first_entry()])).await;
    assert!(
        matches!(sent, Ok(AppendEntriesResponse::Success)),
        "{sent:?}"
    );
    let ahead = Some(log_id(7));
    let conflict = append_as(&addr, Some(ours), 1, (ahead, vec![])).await;
    assert!(
        matches!(conflict, Ok(AppendEntriesResponse::Conflict)),
        "{conflict:?}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(s.log.group().get(), None);
    let last = Some(first_entry().log_id);
    append_as(&addr, Some(ours), 1, (last, vec![]))
        .await
        .unwrap();
    assert_eq!(grouped(&s).await, ours);
    let hex = group_hex(&ours);
    reported(&lines, &format!("raft: joined group {hex}")).await;
    stored(dir.path(), &ours).await;
    let other = Some([0x22; GROUP_LEN]);
    let refused = vote_as((&addr, 2), other, Vote::new(0, 9)).await;
    assert!(refused.is_err(), "{refused:?}");
    reported(&lines, " is not ours").await;

    // Added by a real leader.
    let (dx, dy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let x = single(dx.path()).await;
    let y = Server::start(2, dy.path(), default_policy()).await;
    x.raft()
        .add_learner(2, BasicNode::new(&y.addr), true)
        .await
        .unwrap();
    let group = grouped(&y).await;
    assert_eq!(Some(group), x.log.group().get());
    stored(dy.path(), &group).await;
}

// req: RFT-002 (Q2: connections with different IDs at once leave one ID,
// the same in memory and in the file)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_groups_leave_one() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let sent = append_as(&s.addr, None, 1, (None, vec![first_entry()])).await;
    sent.unwrap();
    let last = Some(first_entry().log_id);
    let beat = |n: u8| append_as(&s.addr, Some([n; GROUP_LEN]), 1, (last, vec![]));
    // The one that comes second may be refused.
    let _ = tokio::join!(beat(1), beat(2), beat(3), beat(4));
    let id = grouped(&s).await;
    assert!((1..=4).any(|n| id == [n; GROUP_LEN]), "{id:?}");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(s.log.group().get(), Some(id));
    stored(dir.path(), &id).await;
}

// req: RFT-002 (every server of a group stores its ID, and a restarted
// server keeps it and still serves its group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_group_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    let ours = s.log.group().get().unwrap();
    s.reopen().await;
    assert_eq!(s.log.group().get(), Some(ours));
    s.stop().await;

    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    let ours = servers[0].log.group().hex().unwrap();
    for d in &dirs {
        stored(d.path(), &servers[0].log.group().get().unwrap()).await;
    }
    let l = leader(&servers, &[0, 1, 2]).await;
    let f = (l + 1) % 3;
    servers[f].reopen().await;
    assert_eq!(servers[f].log.group().hex(), Some(ours));
    let l = leader(&servers, &[0, 1, 2]).await;
    servers[l].log.write(eval_write("after")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
}

// req: RFT-002, WIRE-005 (a leader dialling an address now served by
// another group's server leaves that server's log untouched)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_leader_is_refused() {
    let (dx, dy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let x = single(dx.path()).await;
    let y = single(dy.path()).await;
    assert_ne!(x.log.group().get(), y.log.group().get());
    let before = log_state(&y).await;
    x.raft()
        .add_learner(2, BasicNode::new(&y.addr), false)
        .await
        .unwrap();
    // Many heartbeats.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(log_state(&y).await, before);
    assert!(y.raft().metrics().borrow().state.is_leader());
    let reached = x.raft().metrics().borrow().replication.clone().unwrap();
    assert_eq!(reached.get(&2), Some(&None), "{reached:?}");
}

// req: RFT-002 (Q1: an initialized group without an ID gets one through
// the log: its leader proposes it, every server takes the first applied
// one, a later one is ignored, and a log nobody initialized proposes
// nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_takes_its_group_from_the_log() {
    let fresh = tempfile::tempdir().unwrap();
    let alone = Server::start(2, fresh.path(), default_policy()).await;
    alone.log.propose_group().await.unwrap();
    assert_eq!(alone.log.group().get(), None);
    // A server that knows none joins the first group it is given.
    assert!(alone.log.join_group([5; GROUP_LEN]));
    assert!(!alone.log.join_group([6; GROUP_LEN]));
    assert_eq!(alone.log.group().get(), Some([5; GROUP_LEN]));
    assert_eq!(alone.log.found_group().unwrap(), [5; GROUP_LEN]);
    stored(fresh.path(), &[5; GROUP_LEN]).await;

    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    // As R2b left them: no group file anywhere.
    for s in &servers {
        s.stop().await;
    }
    for (s, d) in servers.iter_mut().zip(&dirs) {
        std::fs::remove_file(group_file(d.path())).unwrap();
        s.reopen().await;
        assert_eq!(s.log.group().get(), None);
    }
    let l = leader(&servers, &[0, 1, 2]).await;
    let refused = servers[(l + 1) % 3].log.propose_group().await;
    assert!(
        matches!(refused, Err(LogError::NotLeader(_))),
        "{refused:?}"
    );
    servers[l].log.propose_group().await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let ours = servers[l].log.group().get().expect("the leader applied it");
    let last = servers[l].raft().metrics().borrow().last_log_index;
    // Known now: no second proposal.
    servers[l].log.propose_group().await.unwrap();
    assert_eq!(servers[l].raft().metrics().borrow().last_log_index, last);
    let later = Entry {
        kind: GROUP_KIND,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload: vec![0x77; GROUP_LEN],
    };
    servers[l].raft().client_write(later).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    for (s, d) in servers.iter().zip(&dirs) {
        assert_eq!(s.log.group().get(), Some(ours), "node {}", s.node);
        let stored = std::fs::read_to_string(group_file(d.path())).unwrap();
        assert_eq!(stored, format!("{}\n", group_hex(&ours)));
    }
}

// req: RFT-002 (Q1: a group entry whose ID cannot be stored still sets
// it, so the leader proposes no other; one that holds no ID is passed by)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_applied_group_that_cannot_be_stored_still_counts() {
    let dir = tempfile::tempdir().unwrap();
    let s = old_leader(dir.path()).await;
    let group = |payload| Entry {
        kind: GROUP_KIND,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload,
    };
    s.raft().client_write(group(vec![1, 2, 3])).await.unwrap();
    assert_eq!(s.log.group().get(), None);
    std::fs::create_dir(group_file(dir.path())).unwrap();
    s.log.propose_group().await.unwrap();
    let id = s.log.group().get().expect("set though not stored");
    assert!(group_file(dir.path()).is_dir());
    let last = s.raft().metrics().borrow().last_log_index;
    s.log.propose_group().await.unwrap();
    assert_eq!(s.raft().metrics().borrow().last_log_index, last);
    // Stored as soon as it can be, and then left alone.
    s.log.keep_group();
    assert!(group_file(dir.path()).is_dir());
    std::fs::remove_dir(group_file(dir.path())).unwrap();
    s.log.keep_group();
    stored(dir.path(), &id).await;
    std::fs::remove_file(group_file(dir.path())).unwrap();
    s.log.keep_group();
    assert!(!group_file(dir.path()).exists());
    assert_eq!(s.log.group().get(), Some(id));
    s.stop().await;
}

// req: RFT-002 (Q1: a bootstrapper that cannot store its ID founds no
// group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_that_cannot_be_stored_is_not_founded() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    std::fs::create_dir(group_file(dir.path())).unwrap();
    s.log.found_group().unwrap_err();
    assert_eq!(s.log.group().get(), None);
    std::fs::remove_dir(group_file(dir.path())).unwrap();
    let id = s.log.found_group().unwrap();
    assert_eq!(s.log.group().get(), Some(id));
    stored(dir.path(), &id).await;
}
