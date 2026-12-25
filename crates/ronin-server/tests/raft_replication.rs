//! The Raft log on three servers over the RPC listener on loopback: what
//! they replicate, and snapshots (spec 05 §1, §2; RFT-002, RFT-003).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kiyome_raft::durable;
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::{
    self, Envelope, MAX_FRAME, Request, StreamNetworkFactory, frame_len, read_frame, write_frame,
};
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use kiyome_raft::openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, VoteRequest,
};
use kiyome_raft::openraft::storage::{RaftStateMachine, Snapshot, SnapshotMeta};
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry as RaftEntry, EntryPayload, LogId, OptionalSend, Raft,
    ServerState, StorageError, StoredMembership, Vote,
};
use kiyome_testkit::FakeClock;
use ronin_fsm::archive::ArchiveError;
use ronin_fsm::{ArchiveStateError, Limits};
use ronin_rpc::{GROUP_LEN, RpcConnector};
use ronin_server::commit::{Applied, CommitError, VarOp, Write};
use ronin_server::deployments::DeploymentWrites;
use ronin_server::log::{Log, LogError};
use ronin_server::raft::log::{LEADER_WAIT, MAX_ENTRY, QUORUM_LOST};
use ronin_server::raft::{
    ArchiveBuf, Entry, Machine, RaftLog, RaftLogConfig, TypeConfig, Waiters, encode,
};
use ronin_server::snapshot::RestoreError;
use ronin_state::{StateReader, StateStore};
use ronin_structs::variable::Items;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

mod support;

use support::{
    Server, Serving, WAIT, ask, assert_identical, bind_again, captured, default_policy, deps,
    dialler, dirs, eval, eval_write, first_entry, group, id_of, install_as, leader, log_id,
    name_of, once_closed, put_archive, restore_entry, restores, serve, settle, single, write_of,
};

fn refused_variable() -> Write {
    Write::SetVariable {
        namespace: "default".into(),
        path: "p".into(),
        items: Items::default(),
        cas: Some(7),
        op: VarOp::Set { lock: None },
    }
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

// req: RFT-002 (neither a Vote nor an AppendEntries or a snapshot chunk of an
// older vote is a leader's contact)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_an_accepted_request_is_a_leaders_contact() {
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
    let vote = Vote::new_committed(0, 9);
    let chunk = InstallSnapshotRequest {
        vote,
        meta: SnapshotMeta::default(),
        offset: 0,
        data: Vec::new(),
        done: false,
    };
    let answered = client.install_snapshot(chunk, RPCOption::new(WAIT)).await;
    assert!(answered.unwrap().vote > vote);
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

// req: SNAP-001 (a restore whose archive cannot be kept says so)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_that_cannot_be_kept_fails() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let restores = dir.path().join("server/restores");
    std::fs::remove_dir_all(&restores).unwrap();
    std::fs::write(&restores, b"x").unwrap();
    let index = s.index();
    let failed = s
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await;
    assert!(
        matches!(
            &failed,
            Err(RestoreError::Archive(ArchiveStateError::Archive(
                ArchiveError::Io(_)
            )))
        ),
        "{failed:?}"
    );
    assert_eq!(s.index(), index);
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

// --- Servers that lack a restore's archive (raft restore plan Q5) ---

/// Has `first`, which leads, add `joiner` as a learner, and waits until that
/// one has applied its log.
async fn join(first: &Server, joiner: &Server) {
    let node = BasicNode::new(&joiner.addr);
    let raft = first.raft();
    raft.add_learner(joiner.node, node, true).await.unwrap();
    let last = raft.metrics().borrow().last_log_index;
    let applied = joiner.raft().wait(Some(WAIT));
    applied
        .applied_index_at_least(last, "the learner caught up")
        .await
        .unwrap();
}

// req: SNAP-001, RFT-003 (raft restore Q5, Review Focus: a server that joins
// after a restore has the restored state and what followed, whether the
// restore's entry is still in the log or purged; also after it restarted)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_joining_after_a_restore_has_its_state() {
    for purged in [false, true] {
        let dirs = dirs();
        let policy = (1000, if purged { 0 } else { 1000 });
        let first = Server::start(1, dirs[0].path(), policy).await;
        first
            .raft()
            .wait(Some(WAIT))
            .state(ServerState::Leader, "node 1 leads")
            .await
            .unwrap();
        first.serve_archives().await;
        let archive = captured();
        first
            .log
            .restore(Box::new(std::io::Cursor::new(archive.clone())))
            .await
            .unwrap();
        let (last, _) = first.log.write(eval_write("after")).await.unwrap();
        assert_eq!(first.log.named_archives(), [id_of(&archive)]);
        if purged {
            first.raft().trigger().snapshot().await.unwrap();
            first
                .raft()
                .wait(Some(WAIT))
                .metrics(|m| m.purged == m.last_applied, "purged")
                .await
                .unwrap();
            assert_eq!(first.log.named_archives(), []);
        }

        let mut servers = [first, Server::start(2, dirs[1].path(), policy).await];
        join(&servers[0], &servers[1]).await;
        assert_eq!(servers[0].index(), last);
        assert_identical(&servers, &[0, 1]);
        let pulled = restores(dirs[1].path());
        assert_eq!(pulled.is_empty(), purged, "{pulled:?}");
        let named = servers[1].log.named_archives();
        assert_eq!(named, servers[0].log.named_archives());

        servers[1].reopen().await;
        servers[0].log.write(eval_write("again")).await.unwrap();
        let last = servers[0].raft().metrics().borrow().last_log_index;
        servers[1]
            .raft()
            .wait(Some(WAIT))
            .applied_index_at_least(last, "it goes on")
            .await
            .unwrap();
        assert_identical(&servers, &[0, 1]);
        assert_eq!(servers[1].log.named_archives(), named);
    }
}

// req: SNAP-001, RFT-003 (raft restore Q5, Review Focus: a server that can
// never take the archive does not stop the leader's purge, and the snapshot
// then brings it the restored state)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_never_gets_the_archive_is_caught_up_by_snapshot() {
    let dirs = dirs();
    let servers = group(&dirs, (10, 0)).await;
    settle(&servers, &[0, 1, 2]).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let without = (l + 1) % 3;
    let archive = captured();
    for i in (0..3).filter(|i| *i != without) {
        put_archive(dirs[i].path(), &archive);
    }
    let raft = servers[l].raft();
    let term = |s: &Server| s.raft().metrics().borrow().current_term;
    let before: Vec<_> = servers.iter().map(term).collect();
    let entry = restore_entry(&archive);
    let id = raft.client_write(entry).await.unwrap().log_id;
    for i in 0..60 {
        let write = eval_write(&format!("e{i}"));
        servers[l].log.write(write).await.unwrap();
    }
    raft.wait(Some(WAIT))
        .metrics(|m| m.purged > Some(id), "the restore is purged")
        .await
        .unwrap();
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert_eq!(servers.iter().map(term).collect::<Vec<_>>(), before);
    assert_eq!(restores(dirs[without].path()), [""; 0]);
}

// req: SNAP-001, RFT-002 (raft restore Q5: the leader that restored is gone
// with its disk; the one elected, which must hold the archive, hands it on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_serves_the_archive() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    settle(&servers, &[0, 1, 2]).await;
    let old = leader(&servers, &[0, 1, 2]).await;
    let [with, without] = [(old + 1) % 3, (old + 2) % 3];
    let archive = captured();
    put_archive(dirs[old].path(), &archive);
    put_archive(dirs[with].path(), &archive);
    let raft = servers[old].raft();
    let entry = restore_entry(&archive);
    let id = raft.client_write(entry).await.unwrap().log_id;
    servers[old].stop().await;
    std::fs::remove_dir_all(dirs[old].path()).unwrap();

    assert_eq!(leader(&servers, &[with, without]).await, with);
    let applied = servers[without].raft().metrics().borrow().last_applied;
    assert!(applied.unwrap() < id, "{applied:?}");
    servers[with].serve_archives().await;
    settle(&servers, &[with, without]).await;
    assert_identical(&servers, &[with, without]);
    let applied = servers[without].raft().metrics().borrow().last_applied;
    assert!(applied.unwrap() >= id, "{applied:?}");
    assert_eq!(restores(dirs[without].path()), [name_of(&archive)]);
}

// --- Long transfers and installs (raft liveness plan Q1, Q3) ---

/// A server with the default timers, small snapshot chunks and no log
/// behind its snapshots. Only [`Small::write_and_purge`] takes one: a newer
/// one during a transfer would need a second transfer.
struct Small {
    log: Arc<RaftLog>,
    addr: String,
    serving: Serving,
}

impl Small {
    /// Server `node` over `dir` on `addr`; node 1 bootstraps.
    async fn start(node: u64, dir: &Path, addr: &str) -> Self {
        let listener = bind_again(addr).await;
        let addr = listener.local_addr().unwrap().to_string();
        let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
        let (log, _) = once_closed(|| {
            let cfg = RaftLogConfig {
                data_dir: dir.to_path_buf(),
                node,
                addr: addr.clone(),
                bootstrap: node == 1,
                trailing_logs: 0,
                snapshot_chunk: 120,
                ..RaftLogConfig::default()
            };
            RaftLog::open(cfg, deps(node, Limits::DEFAULT, &clock).0)
        })
        .await;
        let serving = serve(listener, &log);
        Self { log, addr, serving }
    }

    async fn stop(self) {
        let (stop, task) = self.serving.lock().unwrap().take().unwrap();
        stop.cancel();
        task.await.unwrap();
        self.log.shutdown().await;
    }

    fn raft(&self) -> &Raft<TypeConfig> {
        self.log.raft()
    }

    /// Writes as the leader, `name` in the evaluations' IDs, then takes a
    /// snapshot, which purges the log up to the last entry; its index.
    async fn write_and_purge(&self, name: &str) -> u64 {
        let mut last = 0;
        for i in 0..20 {
            let write = eval_write(&format!("{name}{i}"));
            (last, _) = self.log.write(write).await.unwrap();
        }
        self.raft().trigger().snapshot().await.unwrap();
        self.raft()
            .wait(Some(WAIT))
            .metrics(
                |m| m.purged.is_some_and(|p| p.index == last) && m.last_log_index == Some(last),
                "purged",
            )
            .await
            .unwrap();
        last
    }
}

/// Servers 1, the leader, and 2, the only voters, with a purged log.
async fn two_voters(dirs: &[tempfile::TempDir; 3]) -> [Small; 2] {
    let one = Small::start(1, dirs[0].path(), "127.0.0.1:0").await;
    let two = Small::start(2, dirs[1].path(), "127.0.0.1:0").await;
    let raft = one.raft();
    raft.wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    raft.add_learner(2, BasicNode::new(&two.addr), true)
        .await
        .unwrap();
    raft.change_membership([1, 2], false).await.unwrap();
    one.write_and_purge("a").await;
    [one, two]
}

/// The longest wait of a follower before it calls an election: the leader's
/// lease, then its own timeout.
fn longest_wait(raft: &Raft<TypeConfig>) -> Duration {
    Duration::from_millis(2 * raft.config().election_timeout_max)
}

/// The term and the leader each of `rafts` sees.
fn seen(rafts: &[&Raft<TypeConfig>]) -> Vec<(u64, Option<u64>)> {
    let of = |r: &&Raft<TypeConfig>| {
        let m = r.metrics().borrow().clone();
        (m.current_term, m.current_leader)
    };
    rafts.iter().map(of).collect()
}

/// The offsets of the snapshot chunks a [`link`] carried.
type Chunks = Arc<Mutex<Vec<u64>>>;

/// An address that hands Raft requests on to `to`, each snapshot chunk
/// `delay` late; while nobody listens there it closes them.
async fn link(to: String, delay: Duration) -> (String, Chunks) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let chunks = Chunks::default();
    let carried = Arc::clone(&chunks);
    tokio::spawn(async move {
        loop {
            let (mut from, _) = listener.accept().await.unwrap();
            let (to, carried) = (to.clone(), Arc::clone(&carried));
            tokio::spawn(async move {
                let mut server = TcpStream::connect(to).await?;
                let mut prefix = [0; 1 + GROUP_LEN];
                from.read_exact(&mut prefix).await?;
                let envelope: Envelope<TypeConfig> = read_frame(&mut from).await?;
                if let Request::Snapshot(chunk) = &envelope.request {
                    carried.lock().unwrap().push(chunk.offset);
                    tokio::time::sleep(delay).await;
                }
                server.write_all(&prefix).await?;
                write_frame(&mut server, &envelope).await?;
                tokio::io::copy(&mut server, &mut from).await
            });
        }
    });
    (addr, chunks)
}

/// Asserts that `chunks` are those of one transfer, at least 8, and forgets
/// them.
fn assert_one_transfer(chunks: &Chunks) {
    let sent = std::mem::take(&mut *chunks.lock().unwrap());
    assert!(sent.len() >= 8, "{sent:?}");
    assert!(sent.is_sorted_by(|a, b| a < b), "sent again: {sent:?}");
}

// req: RFT-002, RFT-003 (raft liveness Q1: a snapshot whose transfer takes
// longer than any wait before an election reaches a learner and a voter in
// one transfer, without other writes, and costs no election)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_snapshot_costs_no_election() {
    let dirs = dirs();
    let [one, two] = two_voters(&dirs).await;
    let longest = longest_wait(one.raft());
    let mut three = Small::start(3, dirs[2].path(), "127.0.0.1:0").await;
    // Far below the shortest wait, 3/4 of the longest: a stall costs nothing.
    let (addr, chunks) = link(three.addr.clone(), longest / 4).await;
    let before = seen(&[one.raft()])[0];

    // Server 3 needs the learner's entry too, not only the snapshot: then the
    // leader has the snapshot's answer. A membership change before that drops
    // the answer, and the snapshot is sent again.
    let learner = one.raft().add_learner(3, BasicNode::new(&addr), false);
    let mut last = learner.await.unwrap().log_id.index;
    for voter in [false, true] {
        if voter {
            let voters = one.raft().change_membership([1, 2, 3], false);
            voters.await.unwrap();
            let addr = three.addr.clone();
            three.stop().await;
            last = one.write_and_purge("b").await;
            three = Small::start(3, dirs[2].path(), &addr).await;
        }
        let started = Instant::now();
        three
            .raft()
            .wait(Some(WAIT))
            .metrics(
                |m| m.last_applied.map(|id| id.index) >= Some(last) || m.current_term > before.0,
                "the snapshot or an election",
            )
            .await
            .unwrap();
        let all = [one.raft(), two.raft(), three.raft()];
        assert_eq!(seen(&all), [before; 3], "voter: {voter}");
        assert!(started.elapsed() > longest, "{:?}", started.elapsed());
        assert_one_transfer(&chunks);
    }
    assert!(three.log.reader().snapshot().eval("b0").is_some());
}

// req: RFT-002 (raft liveness Q3: each accepted snapshot chunk is a leader's
// contact)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_chunk_counts_as_contact() {
    let dirs = dirs();
    let [one, _two] = two_voters(&dirs).await;
    let delay = longest_wait(one.raft()) / 2;
    let three = Small::start(3, dirs[2].path(), "127.0.0.1:0").await;
    let (addr, chunks) = link(three.addr.clone(), delay).await;
    let node = BasicNode::new(&addr);
    one.raft().add_learner(3, node, false).await.unwrap();
    let mut contacts = Vec::new();
    let sampled = tokio::time::timeout(WAIT, async {
        while three.raft().metrics().borrow().last_applied.is_none() {
            contacts.extend(three.log.heard().since());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    sampled.await.expect("the snapshot is installed");
    let oldest = contacts.iter().max().expect("a contact before the install");
    assert!(*oldest < 2 * delay, "{oldest:?}");
    assert_one_transfer(&chunks);
}

/// A machine that waits this long before it installs a snapshot.
struct SlowInstall(Machine, Duration);

impl RaftStateMachine<TypeConfig> for SlowInstall {
    type SnapshotBuilder = Machine;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        self.0.applied_state().await
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<()>, StorageError<u64>>
    where
        I: IntoIterator<Item = RaftEntry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.0.apply(entries).await
    }

    fn get_snapshot_builder(&mut self) -> impl Future<Output = Machine> {
        std::future::ready(self.0.clone())
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<ArchiveBuf>, StorageError<u64>> {
        self.0.begin_receiving_snapshot().await
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<ArchiveBuf>,
    ) -> Result<(), StorageError<u64>> {
        tokio::time::sleep(self.1).await;
        self.0.install_snapshot(meta, snapshot).await
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        self.0.get_current_snapshot().await
    }
}

/// Server 3 again over `dir` on `addr`, as [`RaftLog`] opens it with the
/// configuration of `like`, but with installs that take `install`.
async fn slow_installer(
    dir: &Path,
    addr: &str,
    like: &Raft<TypeConfig>,
    install: Duration,
) -> (Raft<TypeConfig>, StateReader) {
    let dir = dir.join("server");
    let log = once_closed(|| std::future::ready(RedbLogStore::open(dir.join("raft.db")))).await;
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let deps = deps(3, Limits::DEFAULT, &clock).0;
    let mut state = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut state);
    let machine = Machine::open(
        dir.join("snapshots"),
        3,
        state,
        Waiters::default(),
        deps.leader,
        watch::channel(None).1,
        deps.events,
    )
    .unwrap();
    let reader = machine.reader();
    let (log, machine) = durable::pair(log, SlowInstall(machine, install))
        .await
        .unwrap();
    let network = StreamNetworkFactory::new(RpcConnector::default());
    let config = Arc::clone(like.config());
    let raft = Raft::new(3, config, network, log, machine).await.unwrap();
    let listener = bind_again(addr).await;
    let served = raft.clone();
    tokio::spawn(async move {
        loop {
            let (mut conn, _) = listener.accept().await.unwrap();
            let raft = served.clone();
            tokio::spawn(async move {
                conn.read_exact(&mut [0; 1 + GROUP_LEN]).await?;
                network::serve(&raft, conn).await
            });
        }
    });
    (raft, reader)
}

// req: RFT-002, RFT-003 (raft liveness Q1: a voter whose install takes longer
// than any wait before an election calls none, with and without entries after
// the snapshot, and the snapshot is sent once)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_install_costs_no_election() {
    tokio::join!(long_install(0), long_install(3));
}

/// Lets a voter that lags behind the purged log install the snapshot for
/// longer than any wait before an election, with `later` entries written
/// after the snapshot; asserts that the term and the leader stay.
async fn long_install(later: usize) {
    let dirs = dirs();
    let [one, two] = two_voters(&dirs).await;
    let three = Small::start(3, dirs[2].path(), "127.0.0.1:0").await;
    let behind = three.addr.clone();
    let (addr, chunks) = link(behind.clone(), Duration::ZERO).await;
    let node = BasicNode::new(&addr);
    one.raft().add_learner(3, node, true).await.unwrap();
    let voters = one.raft().change_membership([1, 2, 3], false);
    voters.await.unwrap();
    let last = one.raft().metrics().borrow().last_log_index;
    three
        .raft()
        .wait(Some(WAIT))
        .applied_index_at_least(last, "node 3 has the log")
        .await
        .unwrap();
    three.stop().await;
    let mut last = one.write_and_purge("b").await;
    for i in 0..later {
        let write = eval_write(&format!("later{i}"));
        (last, _) = one.log.write(write).await.unwrap();
    }
    chunks.lock().unwrap().clear();
    let before = seen(&[one.raft()])[0];

    let install = longest_wait(one.raft()) + Duration::from_secs(1);
    let (three, state) = slow_installer(dirs[2].path(), &behind, one.raft(), install).await;
    three
        .wait(Some(WAIT))
        .applied_index_at_least(Some(last), "the snapshot is installed")
        .await
        .unwrap();
    // Longer than any wait before an election.
    tokio::time::sleep(install).await;
    let all = [one.raft(), two.raft(), &three];
    assert_eq!(seen(&all), [before; 3], "{later} later entries");
    assert!(state.snapshot().eval("b0").is_some());
    assert_one_transfer(&chunks);
}

// --- A write whose leader lost its majority or its lead (raft liveness plan Q4) ---

/// What `write` gives, or `None` once `log`'s server lost its majority: the
/// race of the HTTP API.
async fn raced(log: &RaftLog, write: Write) -> Option<Result<(u64, Applied), LogError>> {
    tokio::select! {
        biased;
        answer = log.write(write) => Some(answer),
        () = log.majority_lost() => None,
    }
}

/// Waits until `raft` has an entry after `last`.
async fn proposed(raft: &Raft<TypeConfig>, last: Option<u64>) {
    raft.wait(Some(WAIT))
        .metrics(|m| m.last_log_index > last, "the write is proposed")
        .await
        .unwrap();
}

// req: RFT-002 (raft liveness Q4: a write of a leader with its majority is
// waited for, however long it takes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_write_with_a_majority_is_waited_for() {
    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let leads = servers[l].leadership.wait_for(Option::is_some);
    tokio::time::timeout(WAIT, leads).await.unwrap().unwrap();
    // The machine reports the write to the leader's handle, held meanwhile.
    let handle = servers[l].handle.clone();
    let (ready, taken) = tokio::sync::oneshot::channel();
    let hold = std::thread::spawn(move || {
        handle.with(|_| {
            ready.send(()).unwrap();
            std::thread::sleep(QUORUM_LOST + Duration::from_secs(1));
        });
    });
    taken.await.unwrap();
    let started = Instant::now();
    let answer = raced(&servers[l].log, eval_write("slow")).await;
    assert!(matches!(answer, Some(Ok(_))), "{answer:?}");
    assert!(started.elapsed() > QUORUM_LOST, "{:?}", started.elapsed());
    hold.join().unwrap();
}

// req: RFT-002 (raft liveness Q4: a write whose leader steps down and is
// elected again is waited for, and commits)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_survives_a_reelection() {
    let dirs = dirs();
    let [one, two] = two_voters(&dirs).await;
    // A leader refuses votes just after its election.
    tokio::time::sleep(longest_wait(one.raft())).await;
    let before = one.raft().metrics().borrow().clone();
    let (stop, task) = two.serving.lock().unwrap().take().unwrap();
    stop.cancel();
    task.await.unwrap();
    let log = Arc::clone(&one.log);
    let answer = tokio::spawn(async move { raced(&log, eval_write("waiting")).await });
    proposed(one.raft(), before.last_log_index).await;
    let last = LogId::new(CommittedLeaderId::new(8, 9), 1000);
    let asked = VoteRequest::new(Vote::new(9, 9), Some(last));
    let mut client = dialler((&one.addr, 1), None).await;
    let voted = client.vote(asked, RPCOption::new(WAIT)).await.unwrap();
    assert!(voted.vote_granted, "{voted:?}");
    // The other server, reachable again, elects the one with the entry.
    let _serving = serve(bind_again(&two.addr).await, &two.log);
    let answer = tokio::time::timeout(WAIT, answer).await.unwrap().unwrap();
    assert!(matches!(answer, Some(Ok(_))), "{answer:?}");
    let now = one.raft().metrics().borrow().clone();
    assert!(now.current_term > 9, "{now:?}");
    assert!(one.log.reader().snapshot().eval("waiting").is_some());
}

// req: RFT-002 (raft liveness Q4: a server that knows another leader has no
// majority to lose, however long that lasts)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_loses_no_majority() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let follower = &servers[(l + 1) % 3];
    let known = follower.raft().wait(Some(WAIT));
    known
        .current_leader(servers[l].node, "it follows")
        .await
        .unwrap();
    let longer = LEADER_WAIT + Duration::from_secs(1);
    let lost = tokio::time::timeout(longer, follower.log.majority_lost()).await;
    assert!(lost.is_err());
}

// req: RFT-002 (raft liveness Q4: while another leader is known a write is
// waited for without a bound; it is answered since that leader's log replaces
// its entry)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_replaced_by_a_new_leader_is_answered() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    servers[l].log.write(eval_write("before")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let rest = [(l + 1) % 3, (l + 2) % 3];
    for i in rest {
        servers[i].stop().await;
    }
    let old = &servers[l];
    let before = old.raft().metrics().borrow().clone();
    let log = Arc::clone(&old.log);
    let answer = tokio::spawn(async move { log.write(eval_write("replaced")).await });
    proposed(old.raft(), before.last_log_index).await;
    // What the new leader sends: its own entry in place of the write's.
    let new = &servers[rest[0]];
    let index = before.last_log_index.unwrap() + 1;
    let log_id = LogId::new(CommittedLeaderId::new(9, new.node), index);
    let entry = encode(&eval_write("other"), 0, None).unwrap();
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(9, new.node),
        prev_log_id: before.last_applied,
        entries: vec![RaftEntry {
            log_id,
            payload: EntryPayload::Normal(entry),
        }],
        leader_commit: Some(log_id),
    };
    let mut client = dialler((&old.addr, old.node), None).await;
    let sent = client.append_entries(request, RPCOption::new(WAIT)).await;
    assert!(
        matches!(sent, Ok(AppendEntriesResponse::Success)),
        "{sent:?}"
    );
    let answer = tokio::time::timeout(Duration::from_secs(1), answer).await;
    let answer = answer.expect("the write is answered").unwrap();
    assert_eq!(answer, Err(LogError::NotLeader(new.addr.clone())));
    let applied = old.raft().wait(Some(WAIT));
    applied
        .applied_index(Some(index), "the other entry")
        .await
        .unwrap();
    let state = old.log.reader().snapshot();
    assert!(state.eval("other").is_some());
    assert!(state.eval("replaced").is_none());
}

// --- Large entries (raft liveness plan Q5) ---

/// The lengths of the requests a [`slow_link`] carried.
type Lengths = Arc<Mutex<Vec<usize>>>;

/// An address that hands Raft requests on to `to` as a link does that needs
/// 250 ms for [`MAX_ENTRY`] bytes.
async fn slow_link(to: String) -> (String, Lengths) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let lengths = Lengths::default();
    let carried = Arc::clone(&lengths);
    tokio::spawn(async move {
        loop {
            let (mut from, _) = listener.accept().await.unwrap();
            let (to, carried) = (to.clone(), Arc::clone(&carried));
            tokio::spawn(async move {
                let mut server = TcpStream::connect(to).await?;
                let mut head = [0; 1 + GROUP_LEN + 4];
                from.read_exact(&mut head).await?;
                let len = u32::from_be_bytes(*head.last_chunk().unwrap());
                carried.lock().unwrap().push(len as usize);
                server.write_all(&head).await?;
                let started = tokio::time::Instant::now();
                let (mut left, mut sent) = (len as usize, 0);
                let mut part = vec![0; 1 << 18];
                while left > 0 {
                    let n = from.read(&mut part[..left.min(1 << 18)]).await?;
                    if n == 0 {
                        break;
                    }
                    (left, sent) = (left - n, sent + n);
                    let [done, all] = [sent, MAX_ENTRY].map(|n| u32::try_from(n).unwrap());
                    let due = Duration::from_millis(250) * done / all;
                    tokio::time::sleep_until(started + due).await;
                    server.write_all(&part[..n]).await?;
                }
                tokio::io::copy(&mut server, &mut from).await
            });
        }
    });
    (addr, lengths)
}

/// Servers 1, the leader, and 2, the only voters: requests to 2 cross a
/// [`slow_link`], which carried these lengths.
async fn slow_voters(dirs: &[tempfile::TempDir; 3]) -> ([Small; 2], Lengths) {
    let one = Small::start(1, dirs[0].path(), "127.0.0.1:0").await;
    let two = Small::start(2, dirs[1].path(), "127.0.0.1:0").await;
    let (addr, lengths) = slow_link(two.addr.clone()).await;
    let raft = one.raft();
    raft.wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    let node = BasicNode::new(&addr);
    raft.add_learner(2, node, true).await.unwrap();
    raft.change_membership([1, 2], false).await.unwrap();
    ([one, two], lengths)
}

// req: RFT-002 (raft liveness Q5: the largest entry crosses a link that needs
// 250 ms for it: it commits after a few tries at most, and costs no election)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_entry_is_replicated() {
    let dirs = dirs();
    let ([one, two], lengths) = slow_voters(&dirs).await;
    let before = seen(&[one.raft()])[0];
    let write = one.log.write(write_of(MAX_ENTRY, 0));
    let written = tokio::time::timeout(WAIT, write).await;
    written.expect("it commits").unwrap();
    let mut sent = std::mem::take(&mut *lengths.lock().unwrap());
    sent.retain(|len| *len > MAX_ENTRY);
    // Two here; a slow machine may need more.
    assert!((1..=4).contains(&sent.len()), "{sent:?}");
    assert_eq!(seen(&[one.raft(), two.raft()]), [before; 2]);
}

// req: RFT-002 (raft liveness Q5: large entries that wait together are sent
// one by one: two in one request would never cross in time)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_large_entries_go_one_by_one() {
    let dirs = dirs();
    let ([one, _two], lengths) = slow_voters(&dirs).await;
    let write = || one.log.write(write_of(MAX_ENTRY, 0));
    let all = async { tokio::try_join!(write(), write(), write()) };
    let written = tokio::time::timeout(WAIT, all).await;
    written.expect("they commit").unwrap();
    let longest = lengths.lock().unwrap().iter().max().copied();
    assert!(longest < Some(MAX_ENTRY + 1024), "{longest:?}");
}

// req: RFT-002 (an entry over the limit, which a log from before it can hold,
// reaches a server that joins and commits in the group; so does what follows)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_larger_entry_is_replicated() {
    let dirs = dirs();
    let one = Small::start(1, dirs[0].path(), "127.0.0.1:0").await;
    let raft = one.raft();
    raft.wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    // Not with `log.write`, which refuses it.
    let large = || encode(&write_of(MAX_ENTRY + (1 << 20), 0), 0, None).unwrap();
    raft.client_write(large()).await.unwrap();
    let two = Small::start(2, dirs[1].path(), "127.0.0.1:0").await;
    let written = tokio::time::timeout(WAIT, async {
        raft.add_learner(2, BasicNode::new(&two.addr), true)
            .await
            .unwrap();
        raft.change_membership([1, 2], false).await.unwrap();
        raft.client_write(large()).await.unwrap();
        one.log.write(eval_write("after")).await.unwrap()
    });
    let (index, _) = written.await.expect("they commit");
    let applied = two.raft().wait(Some(WAIT));
    applied
        .applied_index_at_least(Some(index), "the follower has them")
        .await
        .unwrap();
    assert!(two.log.reader().snapshot().eval("large").is_some());
}

// req: RFT-002 (the RPC listener takes the largest frame kiyome-raft sends)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_listener_takes_the_largest_frame() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let request = |len| AppendEntriesRequest::<TypeConfig> {
        vote: Vote::new_committed(1, 9),
        prev_log_id: Some(log_id(0)),
        entries: vec![RaftEntry {
            log_id: log_id(1),
            payload: EntryPayload::Normal(Entry {
                kind: 250,
                ignore_unknown: true,
                now: 0,
                proposer: None,
                payload: vec![0; len],
            }),
        }],
        leader_commit: Some(log_id(1)),
    };
    let max = usize::try_from(MAX_FRAME).unwrap();
    let framed = |len| {
        let request = Request::Append(request(len));
        frame_len(&Envelope { target: 2, request }).unwrap()
    };
    let around = framed(max / 2) - max / 2;
    assert_eq!(framed(max - around), max);
    let first = AppendEntriesRequest {
        prev_log_id: None,
        entries: vec![first_entry()],
        ..request(0)
    };
    let mut client = dialler((&s.addr, 2), None).await;
    for rpc in [first, request(max - around)] {
        let sent = client.append_entries(rpc, RPCOption::new(WAIT)).await;
        assert!(
            matches!(sent, Ok(AppendEntriesResponse::Success)),
            "{sent:?}"
        );
    }
    let applied = s.raft().wait(Some(WAIT));
    applied
        .applied_index(Some(1), "the entry is applied")
        .await
        .unwrap();
}

// req: RFT-002 (raft liveness Q5: a leader without writes sends a heartbeat
// every 90 ms, not only with openraft's tick of 450 ms; a follower sends
// nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_leader_sends_its_heartbeats() {
    let dirs = dirs();
    let ([one, two], lengths) = slow_voters(&dirs).await;
    lengths.lock().unwrap().clear();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let sent = lengths.lock().unwrap().len();
    assert!(sent >= 15, "{sent}");
    assert_eq!(two.log.contacts().since(&one.addr), None);
}
