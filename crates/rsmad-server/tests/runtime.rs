//! Running the leader: leadership transitions, blocking dequeue, broker
//! timers, the outbox (spec 03 §3, spec 05 §3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use rsmad_core::{Clock, Supervisor};
use rsmad_server::{BrokerConfig, Leader, LeaderHandle, run};
use rsmad_state::StateStore;
use rsmad_structs::Evaluation;
use rsmad_testkit::{FakeClock, SeqIdGen};
use tokio::sync::watch;

const ALL: &[&str] = &["service"];

fn handle(config: BrokerConfig) -> (LeaderHandle, FakeClock) {
    let clock = FakeClock::default();
    let clock_dyn: Arc<dyn Clock> = Arc::new(clock.clone());
    let leader = Leader::new(
        config,
        Arc::clone(&clock_dyn),
        Arc::new(SeqIdGen::default()),
    );
    (LeaderHandle::new(leader, clock_dyn), clock)
}

fn pending(id: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        r#type: "service".into(),
        namespace: "default".into(),
        job_id: id.into(),
        priority: 50,
        status: "pending".into(),
        ..Default::default()
    }
}

/// Lets every spawned task run until it waits.
async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

fn ready(h: &LeaderHandle) -> usize {
    h.read(|l| l.broker().stats().total_ready)
}

// req: spec 03 §3 (one test per leadership transition)
#[tokio::test]
async fn follows_leadership_transitions() {
    let (h, clock) = handle(BrokerConfig::default());
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_eval(pending("p1"));
    txn.commit();

    let (tx, rx) = watch::channel(false);
    let sup = Supervisor::new("leader");
    let task = sup.spawn({
        let (h, reader, sup) = (h.clone(), store.reader(), sup.clone());
        move |_| run(h, reader, rx, sup)
    });
    settle().await;
    // Follower: nothing.
    assert!(!h.read(Leader::is_leader));

    // Follower → leader: established from the latest state.
    tx.send(true).unwrap();
    settle().await;
    assert!(h.read(Leader::is_leader));
    assert_eq!(ready(&h), 1);
    // The broker's timers run while leading.
    assert_eq!(clock.pending_sleepers(), 0);

    // Leader → follower: revoked.
    tx.send(false).unwrap();
    settle().await;
    assert!(!h.read(Leader::is_leader));
    assert_eq!(ready(&h), 0);

    // Follower → leader again, with a newer state.
    let mut txn = store.txn(2).unwrap();
    txn.upsert_eval(pending("p2"));
    txn.commit();
    tx.send(true).unwrap();
    settle().await;
    assert_eq!(ready(&h), 2);

    // Shutdown while leading: revoked, and the loop ends.
    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
    task.await.unwrap();
    assert!(!h.read(Leader::is_leader));
}

// req: spec 03 §3 (leadership signal gone)
#[tokio::test]
async fn ends_when_the_leadership_signal_is_gone() {
    let (h, _) = handle(BrokerConfig::default());
    let store = StateStore::new();
    let (tx, rx) = watch::channel(true);
    let sup = Supervisor::new("leader");
    let task = tokio::spawn(run(h.clone(), store.reader(), rx, sup));
    settle().await;
    assert!(h.read(Leader::is_leader));
    drop(tx);
    task.await.unwrap();
    assert!(!h.read(Leader::is_leader));
}

// req: spec 05 §3 (workers wait for evaluations)
#[tokio::test]
async fn dequeue_waits_for_an_evaluation() {
    let (h, _) = handle(BrokerConfig::default());
    h.with(|l| l.establish(&StateStore::new().snapshot()));
    let worker = tokio::spawn({
        let h = h.clone();
        async move { h.dequeue(ALL, Duration::from_secs(10)).await }
    });
    settle().await;
    assert!(!worker.is_finished());

    h.with(|l| l.eval_committed(pending("p")));
    let d = worker.await.unwrap().unwrap();
    assert_eq!(d.eval.id, "p");
    assert!(h.with(|l| l.broker_mut().ack("p", &d.token)).is_ok());
}

// req: spec 05 §3 (workers wait for evaluations)
#[tokio::test]
async fn dequeue_times_out() {
    // A worker that wakes itself on a miss spins here and never returns.
    let (h, clock) = handle(BrokerConfig::default());
    h.with(|l| l.establish(&StateStore::new().snapshot()));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let h = h.clone();
            tokio::spawn(async move { h.dequeue(ALL, Duration::from_secs(5)).await })
        })
        .collect();
    settle().await;
    // Two idle workers wait on the clock, not on each other.
    assert_eq!(clock.pending_sleepers(), 2);
    clock.advance(Duration::from_secs(5));
    for w in workers {
        assert!(w.await.unwrap().is_none());
    }
    // A zero timeout returns at once.
    assert!(h.dequeue(ALL, Duration::ZERO).await.is_none());
}

// req: spec 05 §3 (delayed evals, nack timeouts on a fake clock)
#[tokio::test]
async fn timers_run_while_leading_and_failures_reach_the_outbox() {
    let (h, clock) = handle(BrokerConfig {
        delivery_limit: 1,
        nack_timeout: Duration::from_secs(10),
        ..BrokerConfig::default()
    });
    let store = StateStore::new();
    let (_tx, rx) = watch::channel(true);
    let sup = Supervisor::new("leader");
    sup.spawn({
        let (h, reader, sup) = (h.clone(), store.reader(), sup.clone());
        move |_| run(h, reader, rx, sup)
    });
    settle().await;

    // A delayed evaluation becomes ready without anyone asking.
    h.with(|l| {
        l.eval_committed(Evaluation {
            wait: 5_000_000_000,
            ..pending("delayed")
        });
    });
    settle().await;
    assert_eq!(h.read(|l| l.broker().stats().total_waiting), 1);
    clock.advance(Duration::from_secs(5));
    settle().await;
    assert_eq!(ready(&h), 1);

    // A delivery never acked fails at the delivery limit.
    let outbox = tokio::spawn({
        let h = h.clone();
        async move { h.next_outbox().await }
    });
    let d = h.dequeue(ALL, Duration::ZERO).await.unwrap();
    assert_eq!(d.eval.id, "delayed");
    settle().await;
    assert!(!outbox.is_finished());
    clock.advance(Duration::from_secs(10));
    let out = outbox.await.unwrap();
    assert_eq!(out.failed.len(), 1);
    assert_eq!(out.failed[0].id, "delayed");
    assert_eq!(out.cancel, Vec::<Arc<Evaluation>>::new());

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}
