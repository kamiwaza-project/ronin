//! The Raft log: writes committed through openraft on redb and applied by
//! the replicated state machine (spec 05 §1, §2; RFT-002, RFT-003, WIRE-005,
//! FSM-2, STS-3). Here: opening it, its data directory and its halt.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::openraft::storage::RaftLogStorage;
use kiyome_raft::openraft::{ServerState, Vote};
use kiyome_testkit::FakeClock;
use ronin_fsm::Limits;
use ronin_server::commit::{CommitError, Write};
use ronin_server::deployments::DeploymentWrites;
use ronin_server::log::{Log, LogError};
use ronin_server::raft::log::{LEADER_WAIT, MAX_ENTRY};
use ronin_server::raft::{Entry, OpenError, RaftLog, RaftLogConfig, TypeConfig};
use ronin_server::snapshot::RestoreError;
use tokio_util::sync::CancellationToken;

mod support;

use support::{
    Server, WAIT, captured, default_policy, deps, dirs, eval, eval_write, group, group_file,
    install_as, leader, once_closed, settle, single, stored, vote_as, write_of,
};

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
        (300, 1000, 2000, 10240)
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

// req: RFT-002 (raft liveness Q4: the only voter is its own majority, and
// does not count as one without a leader. The paused time does not age an
// answer of a majority, so this does not tell `Confirmed::Alone` from a fresh
// one: `a_majority_is_counted_from_its_answer` does)
#[tokio::test]
async fn a_lone_server_never_loses_its_majority() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    tokio::time::pause();
    let lost = tokio::time::timeout(2 * LEADER_WAIT, s.log.majority_lost()).await;
    assert!(lost.is_err());
}

// req: RFT-002 (raft liveness Q5: an entry over the limit is refused before
// it is proposed, one of exactly the limit is written)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_over_the_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let last = || s.raft().metrics().borrow().last_log_index;
    let before = last();
    let refused = s.log.write(write_of(MAX_ENTRY + 1, s.now())).await;
    let why = "the write is too large for the Raft log (16777217 bytes, at most 16777216)";
    assert_eq!(
        refused.map(drop),
        Err(LogError::Commit(CommitError::Failed(why.into())))
    );
    assert_eq!(last(), before);
    s.log
        .write(write_of(MAX_ENTRY, s.now()))
        .await
        .expect("an entry of the limit");
    s.log.write(eval_write("next")).await.unwrap();
    assert!(s.log.reader().snapshot().eval("next").is_some());
}

// req: RFT-002 (raft liveness Q5: the task that sends the heartbeats does not
// keep a leading log alive: one dropped without a shutdown closes its files)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_log_closes() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    for _ in 0..2 {
        let (log, _) = once_closed(|| {
            let cfg = RaftLogConfig {
                data_dir: dir.path().to_path_buf(),
                bootstrap: true,
                ..RaftLogConfig::default()
            };
            RaftLog::open(cfg, deps(0, Limits::DEFAULT, &clock).0)
        })
        .await;
        log.raft()
            .wait(Some(WAIT))
            .state(ServerState::Leader, "it leads")
            .await
            .unwrap();
    }
}

// req: RFT-002 (raft liveness Q1, Q5: the timers and the snapshot chunk a server
// runs with)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_timers_are_those_of_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let cfg = RaftLogConfig {
        data_dir: dir.path().to_path_buf(),
        ..RaftLogConfig::default()
    };
    assert_eq!(cfg.heartbeat_ms, 90);
    let opened = RaftLog::open(cfg, deps(1, Limits::DEFAULT, &clock).0).await;
    let (log, _) = opened.unwrap();
    let config = log.raft().config();
    assert_eq!(config.heartbeat_interval, 300);
    assert_eq!(config.election_timeout_min, 500);
    assert_eq!(config.election_timeout_max, 1000);
    assert_eq!(config.install_snapshot_timeout, 30_000);
    assert_eq!(config.snapshot_max_chunk_size, 512 << 10);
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

// req: RFT-003 (a purged log whose snapshots are gone says so, and how one
// that did not read is used again)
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
    for ext in ["snap", "json.unreadable"] {
        let file = format!("server/snapshots/{:020}.{ext}", 1);
        std::fs::write(dir.path().join(file), b"x").unwrap();
    }
    let why = s.refused().await.to_string();
    let rename = "A snapshot that did not read has its `<n>.json` renamed to \
                  `<n>.json.unreadable`: rename it back once its `<n>.snap` is put back, or for a \
                  ronin version that reads it. Put the lost snapshot back, or ";
    assert!(why.contains(rename), "{why}");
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
