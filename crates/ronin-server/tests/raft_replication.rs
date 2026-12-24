//! The Raft log on three servers over the RPC listener on loopback: what
//! they replicate, and snapshots (spec 05 §1, §2; RFT-002, RFT-003).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use kiyome_raft::network::StreamNetworkFactory;
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use kiyome_raft::openraft::raft::{AppendEntriesRequest, AppendEntriesResponse};
use kiyome_raft::openraft::{BasicNode, Entry as RaftEntry, EntryPayload, ServerState, Vote};
use ronin_fsm::Limits;
use ronin_rpc::RpcConnector;
use ronin_server::commit::{CommitError, VarOp, Write};
use ronin_server::deployments::DeploymentWrites;
use ronin_server::log::{Log, LogError};
use ronin_server::raft::{Entry, TypeConfig, encode};
use ronin_server::snapshot::RestoreError;
use ronin_structs::variable::Items;
use tokio_util::sync::CancellationToken;

mod support;

use support::{
    Server, WAIT, ask, assert_identical, captured, default_policy, dialler, dirs, eval, eval_write,
    first_entry, group, install_as, leader, log_id, settle, single,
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
