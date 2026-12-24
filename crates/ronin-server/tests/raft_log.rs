//! The Raft log: writes committed through openraft on redb and applied by
//! the replicated state machine, on one server and on three over the RPC
//! listener on loopback (spec 05 §1, §2; RFT-002, RFT-003, WIRE-005, FSM-2,
//! STS-3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_core::Env;
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::{StreamNetwork, StreamNetworkFactory};
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use kiyome_raft::openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, VoteRequest, VoteResponse,
};
use kiyome_raft::openraft::storage::{RaftLogStorage, SnapshotMeta};
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry as RaftEntry, EntryPayload, LogId, Membership, Raft,
    ServerState, StoredMembership, Vote,
};
use kiyome_rpc::{CallError, Pool, PoolConfig, Preamble, Reply, Router, TokioNet};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_fsm::Limits;
use ronin_rpc::{
    GROUP_LEN, Group, MAX_VALUE, METHOD_HTTP, RAFT_BYTE, RpcConnector, SESSION_BYTE, group_hex,
};
use ronin_server::commit::{CommitError, VarOp, Write};
use ronin_server::deployments::DeploymentWrites;
use ronin_server::events::{BUFFER_FRAMES, EventBroker};
use ronin_server::log::{Log, LogError};
use ronin_server::raft::{
    Entry, GROUP_KIND, LogDeps, OpenError, RaftLog, RaftLogConfig, RpcLimits, TypeConfig, encode,
    serve_raft, serve_raft_with, serve_rpc_with,
};
use ronin_server::snapshot::RestoreError;
use ronin_server::{Leader, LeaderConfig, LeaderHandle, Leadership};
use ronin_state::StateExt;
use ronin_structs::Evaluation;
use ronin_structs::variable::Items;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// How long a test waits for the group to get somewhere.
const WAIT: Duration = Duration::from_secs(20);

/// The RPC listener serving a server's Raft and the token that stops it;
/// `None` while the server is down.
type Serving = Mutex<Option<(CancellationToken, JoinHandle<()>)>>;

/// One server: its log, data directory, address and own clock.
struct Server {
    node: u64,
    dir: PathBuf,
    addr: String,
    serving: Serving,
    policy: (u64, u64),
    /// The limits it reads snapshot archives within.
    limits: Limits,
    log: Arc<RaftLog>,
    leadership: watch::Receiver<Leadership>,
    handle: LeaderHandle,
    clock: Arc<FakeClock>,
}

/// Serves `log`'s Raft on `listener` through the RPC listener.
fn serve(listener: TcpListener, log: &RaftLog) -> Serving {
    let stop = CancellationToken::new();
    let task = serve_raft(listener, log, stop.clone());
    Mutex::new(Some((stop, task)))
}

impl Server {
    /// Server `node` over `dir`, snapshotting by `policy` (threshold,
    /// trailing logs), with a clock of its own time; node 1 bootstraps.
    async fn start(node: u64, dir: &Path, policy: (u64, u64)) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let clock = Arc::new(FakeClock::new(
            jiff::Timestamp::from_second(1_800_000_000 + i64::try_from(node).unwrap() * 1000)
                .unwrap(),
        ));
        let limits = Limits::DEFAULT;
        let (log, leadership, handle) = open_log(node, dir, &addr, policy, limits, &clock).await;
        Self {
            node,
            dir: dir.to_path_buf(),
            addr,
            serving: serve(listener, &log),
            policy,
            limits,
            log,
            leadership,
            handle,
            clock,
        }
    }

    /// Shuts the server down, its listener first.
    async fn stop(&self) {
        let serving = self.serving.lock().unwrap().take();
        if let Some((stop, task)) = serving {
            stop.cancel();
            task.await.unwrap();
        }
        self.log.shutdown().await;
    }

    /// Stops the server and opens it again over the same directory.
    async fn reopen(&mut self) {
        self.stop().await;
        // The stopped listener freed the port; tokio binds with SO_REUSEADDR.
        let listener = TcpListener::bind(&self.addr).await.unwrap();
        let (log, leadership, handle) = open_log(
            self.node,
            &self.dir,
            &self.addr,
            self.policy,
            self.limits,
            &self.clock,
        )
        .await;
        self.serving = serve(listener, &log);
        self.log = log;
        self.leadership = leadership;
        self.handle = handle;
    }

    /// Stops the server; why it does not open again over its directory.
    async fn refused(&self) -> OpenError {
        self.stop().await;
        once_closed(|| async {
            let (dir, addr) = (&self.dir, &self.addr);
            match try_open_log(self.node, dir, addr, self.policy, self.limits, &self.clock).await {
                Ok(_) => panic!("it opens"),
                // Its files are still open: tried again.
                Err(e) if e.to_string().contains("Database already open") => Err(e),
                Err(e) => Ok(e),
            }
        })
        .await
    }

    fn raft(&self) -> &Raft<TypeConfig> {
        self.log.raft()
    }

    fn index(&self) -> u64 {
        self.log.reader().snapshot().index()
    }

    fn bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.log
            .reader()
            .snapshot()
            .write_snapshot(&mut out)
            .unwrap();
        out
    }

    fn now(&self) -> i64 {
        i64::try_from(kiyome_core::Clock::now(&*self.clock).as_nanosecond()).unwrap()
    }
}

/// An open log with its leadership watch and leader handle.
type Opened = (Arc<RaftLog>, watch::Receiver<Leadership>, LeaderHandle);

async fn open_log(
    node: u64,
    dir: &Path,
    addr: &str,
    policy: (u64, u64),
    limits: Limits,
    clock: &Arc<FakeClock>,
) -> Opened {
    once_closed(|| try_open_log(node, dir, addr, policy, limits, clock)).await
}

async fn try_open_log(
    node: u64,
    dir: &Path,
    addr: &str,
    (snapshot_threshold, trailing_logs): (u64, u64),
    limits: Limits,
    clock: &Arc<FakeClock>,
) -> Result<Opened, OpenError> {
    let (deps, handle) = deps(node, limits, clock);
    let cfg = RaftLogConfig {
        data_dir: dir.to_path_buf(),
        node,
        addr: addr.to_owned(),
        bootstrap: node == 1,
        snapshot_threshold,
        trailing_logs,
        // Slow enough that a loaded machine does not start elections.
        heartbeat_ms: 100,
        election_timeout_ms: (1000, 2000),
        ..RaftLogConfig::default()
    };
    let (log, leadership) = RaftLog::open(cfg, deps).await?;
    Ok((log, leadership, handle))
}

/// What `open` gives on a data directory this process had open before.
/// openraft's shutdown does not wait for its replication tasks: while a peer
/// is unreachable, one keeps the log's redb file open a little longer. So it
/// tries again for up to 10 s, only while redb says so; any other error
/// fails at once.
async fn once_closed<T, E: Display, F>(mut open: impl FnMut() -> F) -> T
where
    F: Future<Output = Result<T, E>>,
{
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let why = match open().await {
            Ok(opened) => return opened,
            Err(e) => format!("{e:#}"),
        };
        let locked = why.contains("Database already open");
        assert!(locked && tokio::time::Instant::now() < until, "{why}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// What server `node`'s log reports to, with its leader handle.
fn deps(node: u64, limits: Limits, clock: &Arc<FakeClock>) -> (LogDeps, LeaderHandle) {
    let env = Env::new(
        clock.clone(),
        Arc::new(SeededRng::new(node)),
        Arc::new(SeqIdGen::default()),
    );
    let handle = LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock.clone());
    let deps = LogDeps {
        leader: handle.clone(),
        clock: clock.clone(),
        ids: Arc::new(SeqIdGen::default()),
        events: Arc::new(EventBroker::new(BUFFER_FRAMES)),
        limits,
    };
    (deps, handle)
}

fn default_policy() -> (u64, u64) {
    let d = RaftLogConfig::default();
    (d.snapshot_threshold, d.trailing_logs)
}

/// A single server that leads.
async fn single(dir: &Path) -> Server {
    let server = Server::start(1, dir, default_policy()).await;
    server
        .raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "the single server leads")
        .await
        .unwrap();
    server
}

/// Three voters, nodes 1–3, in `dirs`; node 1 bootstraps the group.
async fn group(dirs: &[tempfile::TempDir; 3], policy: (u64, u64)) -> Vec<Server> {
    let mut servers = Vec::new();
    for (node, dir) in (1..).zip(dirs) {
        servers.push(Server::start(node, dir.path(), policy).await);
    }
    let first = servers[0].raft();
    first
        .wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    for s in &servers[1..] {
        first
            .add_learner(s.node, BasicNode::new(&s.addr), true)
            .await
            .unwrap();
    }
    first.change_membership([1, 2, 3], false).await.unwrap();
    servers
}

/// The position in `servers` of the leader among the running ones.
async fn leader(servers: &[Server], running: &[usize]) -> usize {
    let nodes: Vec<u64> = running.iter().map(|&i| servers[i].node).collect();
    tokio::time::timeout(WAIT, async {
        loop {
            // Whom the first running server follows, then whether that one
            // leads, or has stopped thinking it does.
            let seen = servers[running[0]]
                .raft()
                .wait(Some(WAIT))
                .metrics(
                    |m| m.current_leader.is_some_and(|l| nodes.contains(&l)),
                    "a running leader",
                )
                .await
                .unwrap();
            let id = seen.current_leader.unwrap();
            let i = running
                .iter()
                .copied()
                .find(|&i| servers[i].node == id)
                .unwrap();
            let m = servers[i]
                .raft()
                .wait(Some(WAIT))
                .metrics(
                    |m| m.state == ServerState::Leader || m.current_leader != Some(id),
                    "it leads",
                )
                .await
                .unwrap();
            if m.state == ServerState::Leader {
                return i;
            }
        }
    })
    .await
    .expect("a leader")
}

/// Waits until every running server applied the leader's last entry.
async fn settle(servers: &[Server], running: &[usize]) {
    let l = leader(servers, running).await;
    let last = servers[l].raft().metrics().borrow().last_log_index.unwrap();
    for &i in running {
        servers[i]
            .raft()
            .wait(Some(WAIT))
            .applied_index_at_least(Some(last), "the server catches up")
            .await
            .unwrap();
    }
}

fn assert_identical(servers: &[Server], running: &[usize]) {
    let first = &servers[running[0]];
    for &i in &running[1..] {
        assert_eq!(
            servers[i].index(),
            first.index(),
            "node {}",
            servers[i].node
        );
        assert!(
            servers[i].bytes() == first.bytes(),
            "node {}",
            servers[i].node
        );
    }
}

fn dirs() -> [tempfile::TempDir; 3] {
    [(); 3].map(|()| tempfile::tempdir().unwrap())
}

fn eval(id: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: format!("job-{id}"),
        r#type: "service".into(),
        status: "pending".into(),
        ..Default::default()
    }
}

/// A write that stamps its evaluation with the write's time.
fn eval_write(id: &str) -> Write {
    Write::Deployments(DeploymentWrites {
        evals: vec![Arc::new(eval(id))],
        ..Default::default()
    })
}

fn refused_variable() -> Write {
    Write::SetVariable {
        namespace: "default".into(),
        path: "p".into(),
        items: Items::default(),
        cas: Some(7),
        op: VarOp::Set { lock: None },
    }
}

fn register() -> Write {
    Write::Register {
        job: Box::new(ronin_structs::Job {
            id: "web".into(),
            name: "web".into(),
            namespace: "default".into(),
            r#type: "service".into(),
            ..Default::default()
        }),
        eval_id: Some("ev1".into()),
        submission: ronin_server::commit::Submission::Carried,
    }
}

/// The 2.0.7 capture snapshot.
fn captured() -> Vec<u8> {
    std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
    ))
    .unwrap()
}

// req: RFT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_server_commits_and_answers() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (index, applied) = s.log.write(register()).await.unwrap();
    let state = s.log.reader().snapshot();
    assert_eq!(state.index(), index);
    assert_eq!(state.job("default", "web").unwrap().modify_index, index);
    assert_eq!(applied.evals[0].id, "ev1");
    assert!(s.log.events().is_some());
    assert!(format!("{:?}", s.log).contains("RaftLog"));
    let config = s.raft().config();
    assert_eq!(
        (
            config.heartbeat_interval,
            config.election_timeout_min,
            config.election_timeout_max,
            config.max_in_snapshot_log_to_keep,
        ),
        (100, 1000, 2000, 10240)
    );

    // The outbox loop commits the leader's writes until it is stopped.
    let stop = CancellationToken::new();
    let looped = tokio::spawn(Arc::clone(&s.log).run_outbox(stop.clone()));
    let mut sub = s.log.events().unwrap().subscribe(0);
    s.handle.with(|l| {
        l.requeue_deployment_writes(DeploymentWrites {
            evals: vec![Arc::new(eval("o1"))],
            ..Default::default()
        });
    });
    // The outbox write's events come after the register's.
    tokio::time::timeout(WAIT, async {
        while sub.next().await.unwrap().index <= index {}
    })
    .await
    .unwrap();
    assert!(s.log.reader().snapshot().eval("o1").is_some());
    stop.cancel();
    assert_eq!(looped.await.unwrap(), Ok(()));
}

// req: RFT-002 (a follower's RPC listener notes each AppendEntries of its
// leader: its last contact is never older than a few heartbeats)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_notes_its_leaders_contact() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let f = (l + 1) % 3;
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let since = servers[f].log.heard().since().unwrap();
        assert!(since < Duration::from_millis(250), "{since:?}");
    }
}

// req: RFT-002 (neither a Vote nor an AppendEntries of an older vote is a
// leader's contact)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_an_accepted_append_is_a_leaders_contact() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    ask(&s.addr).await.expect("a vote reply");
    let mut client = StreamNetworkFactory::<TypeConfig, _>::new(RpcConnector::default())
        .new_client(1, &BasicNode::new(&s.addr))
        .await;
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(0, 9),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    };
    let answered = client.append_entries(request, RPCOption::new(WAIT)).await;
    assert!(
        matches!(answered, Ok(AppendEntriesResponse::HigherVote(_))),
        "{answered:?}"
    );
    assert_eq!(s.log.heard().since(), None);
}

// req: RFT-002, RFT-003 (every server applies the same writes over the RPC
// listener; a follower sends the writer to the leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_servers_apply_the_same_writes() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    for i in 0..20 {
        servers[l]
            .log
            .write(eval_write(&format!("e{i}")))
            .await
            .unwrap();
    }
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(servers[0].log.reader().snapshot().eval("e19").is_some());

    let follower = (l + 1) % 3;
    let refused = servers[follower].log.write(eval_write("f")).await;
    assert_eq!(refused, Err(LogError::NotLeader(servers[l].addr.clone())));

    // An outbox write a follower is refused does not halt its log.
    let looped =
        tokio::spawn(Arc::clone(&servers[follower].log).run_outbox(CancellationToken::new()));
    servers[follower].handle.with(|l| {
        l.requeue_deployment_writes(DeploymentWrites {
            evals: vec![Arc::new(eval("f"))],
            ..Default::default()
        });
    });
    // Once the loop took the write, it is refused at once: a halt would
    // end the loop.
    tokio::time::timeout(WAIT, async {
        while servers[follower].handle.with(|l| {
            let writes = l.take_deployment_writes();
            let waiting = !writes.is_empty();
            l.requeue_deployment_writes(writes);
            waiting
        }) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let ended = tokio::time::timeout(Duration::from_millis(300), looped).await;
    assert!(ended.is_err(), "the loop goes on: {ended:?}");
    let refused = servers[follower].log.write(eval_write("f")).await;
    assert!(
        matches!(refused, Err(LogError::NotLeader(_))),
        "{refused:?}"
    );
}

/// Asks node `target` at `addr` for `vote` through kiyome-raft's client
/// on ronin's connector, as a member of `group` (`None`: no group); the
/// answer, or why there is none.
async fn vote_as(
    (addr, target): (&str, u64),
    group: Option<[u8; GROUP_LEN]>,
    vote: Vote<u64>,
) -> Result<VoteResponse<u64>, String> {
    let mut client = dialler((addr, target), group).await;
    let request = VoteRequest::new(vote, None);
    let answered = client.vote(request, RPCOption::new(WAIT)).await;
    answered.map_err(|e| e.to_string())
}

/// kiyome-raft's client on ronin's connector for node `target` at `addr`,
/// as a member of `group` (`None`: no group).
async fn dialler(
    (addr, target): (&str, u64),
    group: Option<[u8; GROUP_LEN]>,
) -> StreamNetwork<TypeConfig, RpcConnector> {
    let known = Group::default();
    if let Some(id) = group {
        assert!(known.set(id));
    }
    let connector = RpcConnector::default().with_group(known);
    StreamNetworkFactory::new(connector)
        .new_client(target, &BasicNode::new(addr))
        .await
}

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

/// Leader 9's first entry: the membership of voter 9 and learner 2.
fn first_entry() -> RaftEntry<TypeConfig> {
    let nodes = BTreeMap::from([
        (9, BasicNode::new("127.0.0.1:1")),
        (2, BasicNode::new("127.0.0.1:2")),
    ]);
    RaftEntry {
        log_id: log_id(0),
        payload: EntryPayload::Membership(Membership::new(vec![BTreeSet::from([9])], nodes)),
    }
}

/// The ID of the entry of leader 9 at `index`.
fn log_id(index: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(1, 9), index)
}

/// Sends node 2 `s` `entry` of leader 9 at `index`, after `before`, and
/// commits them; it applies them.
async fn commit_as(s: &Server, before: Vec<RaftEntry<TypeConfig>>, index: u64, entry: Entry) {
    let mut entries = before;
    let prev = index - u64::try_from(entries.len()).unwrap();
    entries.push(RaftEntry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(entry),
    });
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(1, 9),
        prev_log_id: prev.checked_sub(1).map(log_id),
        entries,
        leader_commit: Some(log_id(index)),
    };
    let mut client = dialler((&s.addr, 2), None).await;
    let sent = client.append_entries(request, RPCOption::new(WAIT)).await;
    assert!(
        matches!(sent, Ok(AppendEntriesResponse::Success)),
        "{sent:?}"
    );
    s.raft()
        .wait(Some(WAIT))
        .applied_index(Some(index), "the entry is applied")
        .await
        .unwrap();
}

/// Sends node 2 at `addr` `archive` as leader 9's snapshot up to entry 10.
async fn install_as(addr: &str, archive: Vec<u8>) -> Result<(), String> {
    let EntryPayload::Membership(members) = first_entry().payload else {
        unreachable!("the first entry is a membership");
    };
    let request = InstallSnapshotRequest {
        vote: Vote::new_committed(1, 9),
        meta: SnapshotMeta {
            last_log_id: Some(log_id(10)),
            last_membership: StoredMembership::new(Some(log_id(0)), members),
            snapshot_id: "100-9-1".into(),
        },
        offset: 0,
        data: archive,
        done: true,
    };
    let mut client = dialler((addr, 2), None).await;
    let sent = client.install_snapshot(request, RPCOption::new(WAIT)).await;
    sent.map(drop).map_err(|e| e.to_string())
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

/// Asks node 1 at `addr`, without a group, for a vote that changes
/// nothing.
async fn ask(addr: &str) -> Result<VoteResponse<u64>, String> {
    vote_as((addr, 1), None, Vote::new(0, 9)).await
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
    let mut frame = vec![SESSION_BYTE, 0, 0, 0, 1, 0, 0, 0, 1];
    frame.extend(u32::try_from(request.len()).unwrap().to_be_bytes());
    frame.extend(request);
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

/// The group file in `dir`.
fn group_file(dir: &Path) -> PathBuf {
    dir.join("server").join("raft-group")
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

/// Waits until the group file in `dir` holds `id`.
async fn stored(dir: &Path, id: &[u8; GROUP_LEN]) {
    let want = format!("{}\n", group_hex(id));
    tokio::time::timeout(WAIT, async {
        while std::fs::read_to_string(group_file(dir)).ok().as_ref() != Some(&want) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the group file holds the ID");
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

// req: RFT-003 (a log that cannot open says why)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_that_cannot_open_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let _running = single(dir.path()).await;
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let open = |data_dir: PathBuf| {
        let cfg = RaftLogConfig {
            data_dir,
            ..RaftLogConfig::default()
        };
        RaftLog::open(cfg, deps(1, Limits::DEFAULT, &clock).0)
    };
    // The directory of a running log.
    let twice = open(dir.path().to_path_buf()).await.map(drop);
    assert!(matches!(twice, Err(OpenError::Store(_))), "{twice:?}");
    // A file where the directory should be.
    let file = dir.path().join("file");
    std::fs::write(&file, b"x").unwrap();
    let file = open(file).await.map(drop);
    assert!(matches!(file, Err(OpenError::Io(_))), "{file:?}");
    // req: RFT-002 (a group file that holds no ID, or cannot be read)
    let other = tempfile::tempdir().unwrap();
    let s = single(other.path()).await;
    for bad in ["x\n", "abc\n", "00000000000000000000000000000000\n"] {
        std::fs::write(group_file(other.path()), bad).unwrap();
        let OpenError::Io(e) = s.refused().await else {
            panic!("{bad:?}");
        };
        assert!(
            e.to_string().ends_with("raft-group holds no Raft group ID"),
            "{e}"
        );
    }
    std::fs::remove_file(group_file(other.path())).unwrap();
    std::fs::create_dir(group_file(other.path())).unwrap();
    let unread = s.refused().await;
    assert!(matches!(unread, OpenError::Io(_)), "{unread:?}");
}

// req: RFT-002, FSM-1 (a refused write answers its writer and changes no
// server)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_write_leaves_every_server_identical() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let (index, _) = servers[l].log.write(eval_write("e1")).await.unwrap();
    let refused = servers[l].log.write(refused_variable()).await;
    assert!(
        matches!(refused, Err(LogError::Commit(CommitError::Variable(_)))),
        "{refused:?}"
    );
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert_eq!(servers[0].index(), index);
}

// req: FSM-1 (followers store the leader's time, not their own)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_store_the_leaders_time() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    servers[l].log.write(eval_write("e1")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let now = servers[l].now();
    for s in &servers {
        let stored = s.log.reader().snapshot().eval("e1").unwrap().clone();
        assert_eq!(stored.create_time, now, "node {}", s.node);
    }
}

// req: RFT-003, STS-3 (a server behind a purged log catches up by snapshot,
// at the leader's index)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_server_installs_a_snapshot() {
    let dirs = dirs();
    let mut servers = group(&dirs, (4, 0)).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let lag = (l + 1) % 3;
    let running = [l, (l + 2) % 3];
    servers[lag].stop().await;
    let behind = servers[lag].raft().metrics().borrow().last_log_index;
    for i in 0..20 {
        servers[l]
            .log
            .write(eval_write(&format!("e{i}")))
            .await
            .unwrap();
    }
    servers[l]
        .raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.purged.map(|p| p.index) > behind,
            "the leader purges what the stopped server lacks",
        )
        .await
        .unwrap();
    settle(&servers, &running).await;

    servers[lag].reopen().await;
    servers[l].log.write(eval_write("last")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let installed = servers[lag].raft().metrics().borrow().snapshot;
    assert!(installed.map(|s| s.index) > behind, "{installed:?}");
    assert_identical(&servers, &[0, 1, 2]);
    assert!(servers[lag].log.reader().snapshot().eval("last").is_some());
}

// req: SNAP-001 (a follower reads a leader's snapshot within its own
// limits: over them, the install fails and halts that follower, and the
// other two keep committing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_snapshot_over_the_limits_is_refused() {
    let dirs = dirs();
    let mut servers = group(&dirs, (4, 0)).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let lag = (l + 1) % 3;
    let running = [l, (l + 2) % 3];
    servers[lag].stop().await;
    let behind = servers[lag].raft().metrics().borrow().last_log_index;
    for i in 0..20 {
        servers[l]
            .log
            .write(eval_write(&format!("e{i}")))
            .await
            .unwrap();
    }
    servers[l]
        .raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.purged.map(|p| p.index) > behind,
            "the leader purges what the stopped server lacks",
        )
        .await
        .unwrap();
    settle(&servers, &running).await;

    servers[lag].limits = Limits {
        state_bin: 1024,
        ..Limits::DEFAULT
    };
    servers[lag].reopen().await;
    let halted = tokio::time::timeout(WAIT, servers[lag].log.halted())
        .await
        .unwrap();
    assert!(
        halted.contains("state.bin is larger than the limit of 1024 bytes"),
        "{halted}"
    );
    assert!(servers[lag].log.reader().snapshot().eval("e19").is_none());

    let l = leader(&servers, &running).await;
    servers[l].log.write(eval_write("after")).await.unwrap();
    settle(&servers, &running).await;
    assert_identical(&servers, &running);
    assert!(
        servers[running[1]]
            .log
            .reader()
            .snapshot()
            .eval("after")
            .is_some()
    );
}

/// Node 2 applies `entry` of leader 9, then gets a snapshot it cannot read
/// and stops. It opens again over the same directory, takes a good one, and
/// goes on with the entry after it.
async fn a_failed_install_leaves_what_opens(entry: Entry) {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    commit_as(&s, vec![first_entry()], 1, entry).await;
    let failed = install_as(&s.addr, b"x".to_vec()).await;
    assert!(failed.is_err(), "{failed:?}");

    s.reopen().await;
    install_as(&s.addr, captured()).await.unwrap();
    let after = encode(&eval_write("after"), 0, None).unwrap();
    commit_as(&s, vec![], 11, after).await;
    let state = s.log.reader().snapshot();
    assert!(state.eval("after").is_some());
    assert_eq!(state.index(), 111, "the snapshot's base counts");
}

// req: RFT-003 (raft safety Q11: the log is purged only once the snapshot
// that covers it is stored)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_install_leaves_a_directory_that_opens() {
    let write = encode(&eval_write("e1"), 0, None).unwrap();
    a_failed_install_leaves_what_opens(write).await;
}

// req: RFT-003, FSM-2 (raft safety Q11: an entry that cannot be applied
// halts the machine; the failed install after it purges nothing either)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_apply_failing_before_an_install_leaves_a_directory_that_opens() {
    let unknown = Entry {
        kind: 250,
        ignore_unknown: false,
        now: 0,
        proposer: None,
        payload: Vec::new(),
    };
    a_failed_install_leaves_what_opens(unknown).await;
}

// req: RFT-003 (a purged log whose snapshots are gone says so)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purged_log_without_its_snapshot_is_refused_clearly() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    install_as(&s.addr, captured()).await.unwrap();
    s.stop().await;
    std::fs::remove_dir_all(dir.path().join("server/snapshots")).unwrap();
    let why = s.refused().await.to_string();
    assert_eq!(
        why,
        "raft log: the log is purged beyond the state machine (log purged up to index 10, \
         state machine at index none): the entries between them are gone. \
         Put the lost snapshot back, or delete the whole server directory to start as a new \
         server"
    );
}

/// Asserts that `s`, stopped, does not open again for want of its log, nor
/// the time after, and that it says first how to keep the snapshots, if
/// `snapshots` are left.
async fn assert_lost(s: &Server, snapshots: bool) {
    let db = s.dir.join("server/raft.db");
    let keep = format!(
        " If this was the only server of its group, first copy {} elsewhere: ",
        s.dir.join("server/snapshots").display()
    );
    let back = "Put the lost file back, or delete the whole server directory";
    for _ in 0..2 {
        let why = s.refused().await;
        assert!(
            matches!(&why, OpenError::LostLog(p, _) if *p == db),
            "{why:?}"
        );
        let why = why.to_string();
        let missing = format!("{} is missing or empty", db.display());
        assert!(why.starts_with(&missing), "{why}");
        let (kept, lost) = (why.find(&keep), why.find(back));
        assert_eq!(kept.is_some(), snapshots, "{why}");
        assert!(lost > kept, "{why}");
        assert_eq!(why.contains("snapshot"), snapshots, "{why}");
    }
}

// req: RFT-002 (a server whose raft.db is gone forgot its vote: it does not
// start from its snapshot, which may name it the only voter; one that has a
// vote only crashed before its first purge, and starts)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_without_its_log_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await
        .unwrap();
    let bytes = s.bytes();
    s.stop().await;
    let db = dir.path().join("server/raft.db");
    std::fs::remove_file(&db).unwrap();
    assert_lost(&s, true).await;
    // The snapshot alone tells it too, also beside an empty raft.db.
    let group = std::fs::read(group_file(dir.path())).unwrap();
    std::fs::remove_file(group_file(dir.path())).unwrap();
    assert_lost(&s, true).await;
    std::fs::write(group_file(dir.path()), &group).unwrap();
    assert_lost(&s, true).await;
    assert_eq!(std::fs::read(group_file(dir.path())).unwrap(), group);
    // What the error names holds the state: a new server takes it.
    let files = std::fs::read_dir(dir.path().join("server/snapshots")).unwrap();
    let mut files: Vec<_> = files.map(|e| e.unwrap().path()).collect();
    files.retain(|f| f.extension().is_some_and(|e| e == "snap"));
    let copy = std::fs::File::open(files.iter().max().unwrap()).unwrap();
    let fresh = tempfile::tempdir().unwrap();
    let new = single(fresh.path()).await;
    new.log.restore(Box::new(copy)).await.unwrap();
    assert!(new.bytes() == bytes, "the state is back");

    let mut store = RedbLogStore::<TypeConfig>::open(&db).unwrap();
    store.save_vote(&Vote::new(1, 1)).await.unwrap();
    drop(store);
    s.reopen().await;
    assert!(s.index() > 0, "it starts from its snapshot");
}

// req: RFT-002 (raft safety Q1: raft.db is there before raft-group is, so
// without it the server lost its vote and the entries it confirmed, also
// before its first snapshot)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_file_without_raft_db_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    s.log.write(eval_write("e1")).await.unwrap();
    s.stop().await;
    std::fs::remove_file(dir.path().join("server/raft.db")).unwrap();
    assert_lost(&s, false).await;
}

// req: RFT-002 (raft safety Q1: beside a raft.db without a vote or a log the
// group file is a crashed bootstrap's: a bootstrapper founds another group;
// any other server knows none, and still knows none once it voted)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_file_without_its_log_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    let old = s.log.group().get().unwrap();
    s.stop().await;
    let db = dir.path().join("server/raft.db");
    std::fs::remove_file(&db).unwrap();
    drop(RedbLogStore::<TypeConfig>::open(&db).unwrap());
    s.reopen().await;
    let new = s.log.group().get().unwrap();
    assert_ne!(new, old);
    stored(dir.path(), &new).await;

    let dir = tempfile::tempdir().unwrap();
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    s.log.found_group().unwrap();
    s.reopen().await;
    assert_eq!(s.log.group().get(), None);
    let voted = vote_as((&s.addr, 2), None, Vote::new(1, 9)).await.unwrap();
    assert!(voted.vote_granted, "{voted:?}");
    s.reopen().await;
    assert_eq!(s.log.group().get(), None, "a stored vote revives no ID");
    assert!(!group_file(dir.path()).exists());

    // One that cannot be deleted stops the start: it would count later.
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    std::fs::create_dir(group_file(dir.path())).unwrap();
    let stays = s.refused().await;
    assert!(matches!(stays, OpenError::Io(_)), "{stays:?}");
}

// req: RFT-003, FSM-2 (raft safety Q11: a snapshot that reads but cannot be
// stored, as on a full disk, replaces the state in memory and halts the
// server; it starts again from its old state)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_that_cannot_be_stored_leaves_the_old_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    let write = encode(&eval_write("e1"), 0, None).unwrap();
    commit_as(&s, vec![first_entry()], 1, write).await;
    let old = s.bytes();
    let snapshots = dir.path().join("server/snapshots");
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"x").unwrap();
    install_as(&s.addr, captured()).await.unwrap_err();
    assert!(s.log.reader().snapshot().eval("e1").is_none(), "replaced");
    let halted = tokio::time::timeout(WAIT, s.log.halted()).await.unwrap();
    assert!(halted.contains("snapshot"), "{halted}");

    s.stop().await;
    std::fs::remove_file(&snapshots).unwrap();
    s.reopen().await;
    assert!(s.bytes() == old, "the old state");
    install_as(&s.addr, captured()).await.unwrap();
}

// req: RFT-003 (the state and its index survive a restart)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_server_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log.write(eval_write("e1")).await.unwrap();
    let (index, _) = s.log.write(eval_write("e2")).await.unwrap();
    let bytes = s.bytes();
    s.reopen().await;
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "it leads again")
        .await
        .unwrap();
    assert_eq!((s.index(), s.bytes() == bytes), (index, true));
    let (next, _) = s.log.write(eval_write("e3")).await.unwrap();
    assert!(next > index);
}

// req: SNAP-001, RFT-003 (a restore and its index survive a restart; what
// the snapshot lacks is written after it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_state_survives_a_restart() {
    use ronin_state::Table;
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log.write(eval_write("before")).await.unwrap();
    let index = s
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await
        .unwrap();
    assert_eq!(index, 47);
    let state = s.log.reader().snapshot();
    assert!(
        state.eval("before").is_none(),
        "the state is the snapshot's"
    );
    assert_eq!(state.table_index(Table::Jobs), 44);
    assert!(state.autopilot_config().unwrap().create_index > index);
    let (bytes, restored) = (s.bytes(), s.index());

    s.reopen().await;
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "it leads again")
        .await
        .unwrap();
    assert_eq!((s.index(), s.bytes() == bytes), (restored, true));
    assert_eq!(s.log.reader().snapshot().table_index(Table::Jobs), 44);
    let (next, _) = s.log.write(eval_write("after")).await.unwrap();
    assert!(next > restored);
}

// req: SNAP-001 (a restore whose snapshot cannot be kept says so)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_that_cannot_be_kept_fails() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let snapshots = dir.path().join("server/snapshots");
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"x").unwrap();
    let failed = s
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await;
    assert!(
        matches!(&failed, Err(RestoreError::Log(LogError::Commit(CommitError::Failed(r))))
            if r.starts_with("keeping the restored state")),
        "{failed:?}"
    );
}

// req: SNAP-001 (Q5: a restore needs this server alone for now, a learner
// counts)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_is_refused_with_another_member() {
    let dirs = dirs();
    let first = single(dirs[0].path()).await;
    let learner = Server::start(2, dirs[1].path(), default_policy()).await;
    first
        .raft()
        .add_learner(2, BasicNode::new(&learner.addr), true)
        .await
        .unwrap();
    let index = first.index();
    let refused = first
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await;
    assert!(
        matches!(
            &refused,
            Err(RestoreError::Log(LogError::Commit(CommitError::Refused(
                "restoring a snapshot in a multi-server cluster comes later"
            ))))
        ),
        "{refused:?}"
    );
    assert_eq!(first.index(), index);
}

// req: FSM-2 (a server task that ends while the server is not stopping
// halts the log; closing the events ends the streams, as in `LocalLog`)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_task_that_ends_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let broker = s.log.events().unwrap();
    let mut sub = broker.subscribe(0);
    s.log.close_events();
    let next = tokio::time::timeout(WAIT, sub.next()).await;
    assert!(matches!(next, Ok(None)), "{next:?}");
    s.log.write(eval_write("e1")).await.unwrap();

    // A task that ends on stop halts nothing.
    let stop = CancellationToken::new();
    stop.cancel();
    Arc::clone(&s.log)
        .halt_when_done("the outbox loop", tokio::spawn(async {}), stop)
        .await;
    s.log.write(eval_write("e2")).await.unwrap();

    let stop = CancellationToken::new();
    Arc::clone(&s.log)
        .halt_when_done("the outbox loop", tokio::spawn(async {}), stop)
        .await;
    s.log.halt("a later reason");
    let halted = tokio::time::timeout(WAIT, s.log.halted()).await.unwrap();
    assert_eq!(halted, "the outbox loop ended");
    let refused = s.log.write(eval_write("e3")).await;
    assert_eq!(refused, Err(LogError::Halted(halted)));
}

// req: RFT-003 (a writer waiting on a server that shuts down is answered)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_resolve_when_the_raft_shuts_down() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    for i in [(l + 1) % 3, (l + 2) % 3] {
        servers[i].stop().await;
    }
    let proposed = servers[l].raft().metrics().borrow().last_log_index;
    let log = Arc::clone(&servers[l].log);
    let pending = tokio::spawn(async move { log.write(eval_write("never")).await });
    servers[l]
        .raft()
        .wait(Some(WAIT))
        .metrics(|m| m.last_log_index > proposed, "the write is proposed")
        .await
        .unwrap();
    servers[l].stop().await;
    let answered = tokio::time::timeout(WAIT, pending).await.unwrap().unwrap();
    assert!(answered.is_err(), "{answered:?}");
    assert!(servers[l].log.write(eval_write("later")).await.is_err());
}

// req: RFT-003 (03 §3: the leadership watch follows Raft)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_follows_raft() {
    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let term = *tokio::time::timeout(WAIT, servers[l].leadership.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap();
    let term = term.unwrap();
    for i in [(l + 1) % 3, (l + 2) % 3] {
        assert_eq!(*servers[i].leadership.borrow_and_update(), None);
    }
    // A write moves the metrics, not leadership: no watch changes.
    servers[l].leadership.borrow_and_update();
    servers[l].log.write(eval_write("e1")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    for s in &servers {
        assert!(!s.leadership.has_changed().unwrap(), "node {}", s.node);
    }
    servers[l].stop().await;
    tokio::time::timeout(WAIT, servers[l].leadership.wait_for(Option::is_none))
        .await
        .unwrap()
        .unwrap();
    let rest = [(l + 1) % 3, (l + 2) % 3];
    let next = leader(&servers, &rest).await;
    let later = *tokio::time::timeout(
        WAIT,
        servers[next]
            .leadership
            .wait_for(|t| t.is_some_and(|t| t > term)),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(later > Some(term));
}

// req: FSM-2 (Q31: an outbox write that fails halts the log)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outbox_failure_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    // An entry of a kind no server knows halts the machine; the leader's
    // next write fails with the halt.
    s.raft()
        .client_write(Entry {
            kind: 250,
            ignore_unknown: false,
            now: 0,
            proposer: None,
            payload: Vec::new(),
        })
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let looped = tokio::spawn(Arc::clone(&s.log).run_outbox(stop));
    s.handle.with(|l| {
        l.requeue_deployment_writes(DeploymentWrites {
            evals: vec![Arc::new(eval("e1"))],
            ..Default::default()
        });
    });
    let ended = tokio::time::timeout(WAIT, looped).await.unwrap().unwrap();
    let Err(failed @ LogError::Halted(_)) = ended else {
        panic!("{ended:?}");
    };
    // The log halts with the failed write's error, as `LocalLog` does.
    let reason = failed.to_string();
    assert!(reason.contains("unknown log entry kind 250"), "{reason}");
    let refused = s.log.write(eval_write("e2")).await;
    assert_eq!(refused, Err(LogError::Halted(reason.clone())));
    let restore = s
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await;
    assert!(
        matches!(restore, Err(RestoreError::Log(LogError::Halted(ref r))) if *r == reason),
        "{restore:?}"
    );
}

// req: RFT-003 (03 §3: a server leads only once it applied the entries
// before its term, so the leader starts from every committed write)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_waits_for_the_committed_entries() {
    use kiyome_raft::log_store::RedbLogStore;
    use kiyome_raft::openraft::storage::RaftLogStorage;
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    // Enough entries that applying them takes a while.
    for i in 0..100 {
        s.log.write(eval_write(&format!("e{i}"))).await.unwrap();
    }
    let (index, _) = s.log.write(register()).await.unwrap();
    s.stop().await;
    // Without a stored commit, the reopened server applies its log only
    // once it commits the first entry of its new term.
    let path = dir.path().join("server/raft.db");
    let open = || std::future::ready(RedbLogStore::<TypeConfig>::open(&path));
    let mut store = once_closed(open).await;
    store.save_committed(None).await.unwrap();
    drop(store);
    s.reopen().await;
    let reader = s.log.reader();
    tokio::time::timeout(WAIT, s.leadership.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap();
    let state = reader.snapshot();
    assert_eq!(state.index(), index);
    assert!(state.job("default", "web").is_some());
}

// req: FSM-2 (a halted machine halts the log, and refuses a write before
// it is proposed)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_halted_machine_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    // Waiting already: the halt wakes it.
    let mut waiting = Box::pin(s.log.halted());
    let early = tokio::time::timeout(Duration::from_millis(50), &mut waiting).await;
    assert!(early.is_err(), "not halted yet");
    s.raft()
        .client_write(Entry {
            kind: 250,
            ignore_unknown: false,
            now: 0,
            proposer: None,
            payload: Vec::new(),
        })
        .await
        .unwrap();
    let reason = tokio::time::timeout(WAIT, waiting).await.unwrap();
    assert!(reason.contains("unknown log entry kind 250"), "{reason}");
    let proposed = s.raft().metrics().borrow().last_log_index;
    let refused = s.log.write(eval_write("e1")).await;
    assert_eq!(refused, Err(LogError::Halted(reason)));
    assert_eq!(s.raft().metrics().borrow().last_log_index, proposed);
}

// req: FSM-2 (a Raft that stops on a storage error halts the log with
// that error, so the agent's exit names the cause)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_storage_error_halts_the_log_with_its_cause() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(1, dir.path(), (2, 2)).await;
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "the single server leads")
        .await
        .unwrap();
    // The next snapshot cannot be kept: openraft stops.
    let snapshots = dir.path().join("server/snapshots");
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"x").unwrap();
    let mut halted = Box::pin(s.log.halted());
    let mut early = None;
    for i in 0..20 {
        if let Ok(reason) = tokio::time::timeout(Duration::from_millis(1), &mut halted).await {
            early = Some(reason);
            break;
        }
        if s.log.write(eval_write(&format!("e{i}"))).await.is_err() {
            break;
        }
    }
    let reason = match early {
        Some(reason) => reason,
        None => tokio::time::timeout(WAIT, halted).await.unwrap(),
    };
    assert!(
        reason.starts_with("raft: ") && reason.contains("snapshot"),
        "{reason}"
    );
}
