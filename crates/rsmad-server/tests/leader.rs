//! The leader's evaluation pipeline: establish and revoke, routing committed
//! evaluations and nodes, the outbox (spec 05 §3, spec 03 §3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use rsmad_core::{Clock, Env};
use rsmad_server::{BrokerConfig, Leader, LeaderConfig, Outbox};
use rsmad_state::{Snapshot, StateStore};
use rsmad_structs::{Evaluation, Node};
use rsmad_testkit::{FakeClock, SeededRng, SeqIdGen};

const ALL: &[&str] = &["service", "batch"];

fn env(clock: Arc<dyn Clock>) -> Env {
    Env::new(
        clock,
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    )
}

fn leader() -> (Leader, FakeClock) {
    let clock = FakeClock::default();
    let l = Leader::new(LeaderConfig::default(), &env(Arc::new(clock.clone())));
    (l, clock)
}

fn eval(id: &str, job: &str, status: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        r#type: "service".into(),
        namespace: "default".into(),
        job_id: job.into(),
        priority: 50,
        status: status.into(),
        ..Default::default()
    }
}

fn blocked(id: &str, job: &str, snapshot: u64, class: &str) -> Evaluation {
    Evaluation {
        snapshot_index: snapshot,
        class_eligibility: Some(IndexMap::from([(class.to_owned(), true)])),
        ..eval(id, job, "blocked")
    }
}

fn node(class: &str, status: &str, eligibility: &str) -> Node {
    Node {
        id: "n1".into(),
        computed_class: class.into(),
        status: status.into(),
        scheduling_eligibility: eligibility.into(),
        ..Default::default()
    }
}

fn state(evals: Vec<Evaluation>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    for e in evals {
        txn.upsert_eval(e);
    }
    txn.commit()
}

fn drain(l: &mut Leader) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(d) = l.broker_mut().dequeue(ALL) {
        out.push(d.eval.id.clone());
        l.ack(&d.eval.id, &d.token).unwrap();
    }
    out
}

// req: spec 03 §3 (leadership-scoped subsystems)
#[test]
fn a_follower_ignores_commits() {
    let (mut l, _) = leader();
    assert!(!l.is_leader());
    l.eval_committed(eval("p", "web", "pending"), 11);
    l.eval_committed(blocked("b", "api", 1, "a"), 11);
    assert_eq!(l.node_committed(&node("a", "ready", "eligible"), 5), 0);
    assert_eq!(l.broker().stats().total_ready, 0);
    assert_eq!(l.blocked().stats().total_blocked, 0);
}

// req: spec 03 §3 (leadership-scoped subsystems: establish)
#[test]
fn establishing_restores_pending_and_blocked_evaluations() {
    let (mut l, _) = leader();
    let s = state(vec![
        Evaluation {
            create_index: 7,
            ..eval("late", "j1", "pending")
        },
        Evaluation {
            create_index: 3,
            ..eval("early-b", "j2", "pending")
        },
        Evaluation {
            create_index: 3,
            ..eval("early-a", "j3", "pending")
        },
        blocked("waiting", "j4", 9, "a"),
        eval("done", "j5", "complete"),
        eval("gone", "j6", "canceled"),
    ]);
    l.establish(&s);
    assert!(l.is_leader());
    assert_eq!(l.blocked().get("default", "j4").unwrap().id, "waiting");
    // Same priority: oldest first.
    assert_eq!(drain(&mut l), ["early-a", "early-b", "late"]);

    // Establishing again starts over from the state.
    l.establish(&s);
    assert_eq!(l.broker().stats().total_ready, 3);
    assert_eq!(l.blocked().stats().total_blocked, 1);
}

// req: spec 03 §3 (leadership-scoped subsystems: revoke)
#[test]
fn revoking_drops_everything() {
    let (mut l, _) = leader();
    l.establish(&state(vec![
        eval("p", "web", "pending"),
        blocked("b1", "api", 1, "a"),
    ]));
    l.eval_committed(blocked("b2", "api", 2, "a"), 11);
    l.revoke();
    assert!(!l.is_leader());
    assert_eq!(l.broker().stats().total_ready, 0);
    assert_eq!(l.blocked().stats().total_blocked, 0);
    assert_eq!(l.take_outbox(), Outbox::default());
}

// req: spec 05 §3 (blocked evals)
#[test]
fn committed_evaluations_are_routed_by_status() {
    let (mut l, _) = leader();
    l.establish(&state(vec![]));
    l.eval_committed(eval("p", "web", "pending"), 11);
    l.eval_committed(blocked("b", "api", 1, "a"), 11);
    assert_eq!(l.broker().stats().total_ready, 1);
    assert_eq!(l.blocked().get("default", "api").unwrap().id, "b");

    // Another evaluation of the job ending does not untrack it.
    l.eval_committed(eval("other", "api", "complete"), 11);
    assert!(l.blocked().get("default", "api").is_some());
    // The blocked one ending does.
    l.eval_committed(eval("b", "api", "canceled"), 11);
    assert!(l.blocked().get("default", "api").is_none());

    // A blocked evaluation that missed a change goes straight to the broker.
    l.unblock("a", 5);
    l.eval_committed(blocked("late", "db", 4, "a"), 11);
    assert!(l.blocked().get("default", "db").is_none());
    assert_eq!(drain(&mut l), ["p", "late"]);
}

// req: spec 05 §3 (unblock on node update)
#[test]
fn a_ready_eligible_node_releases_its_class() {
    let (mut l, _) = leader();
    l.establish(&state(vec![
        blocked("b1", "j1", 1, "a"),
        // Saw class a and found it ineligible.
        Evaluation {
            class_eligibility: Some(IndexMap::from([
                ("a".to_owned(), false),
                ("b".to_owned(), true),
            ])),
            ..blocked("b2", "j2", 1, "b")
        },
    ]));
    assert_eq!(l.node_committed(&node("a", "down", "eligible"), 5), 0);
    assert_eq!(l.node_committed(&node("a", "ready", "ineligible"), 6), 0);
    assert_eq!(l.node_committed(&node("a", "ready", "eligible"), 7), 1);
    assert_eq!(drain(&mut l), ["b1"]);
    assert_eq!(l.blocked().get("default", "j2").unwrap().id, "b2");

    l.job_removed("default", "j2", u64::MAX);
    assert_eq!(l.blocked().stats().total_blocked, 0);
}

// req: spec 05 §3 (dedupe per job, delivery limit)
#[test]
fn the_outbox_collects_cancels_and_failures() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![blocked("old", "j1", 1, "a")]));
    l.eval_committed(blocked("new", "j1", 2, "a"), 11);
    l.eval_committed(eval("p", "web", "pending"), 11);
    for _ in 0..BrokerConfig::default().delivery_limit {
        let d = l.broker_mut().dequeue(ALL).unwrap();
        l.nack(&d.eval.id, &d.token).unwrap();
        clock.advance(Duration::from_secs(60));
    }
    let out = l.take_outbox();
    assert!(!out.is_empty());
    assert_eq!(
        out.cancel.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["old"]
    );
    assert_eq!(
        out.failed.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["p"]
    );
    assert!(l.take_outbox().is_empty());
}

// req: spec 05 §3 (no lost unblock); review: release while unacked
#[test]
fn a_release_while_a_worker_holds_the_evaluation_runs_after_the_ack() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![blocked("x", "web", 1, "a")]));
    assert_eq!(l.unblock("a", 11), 1);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    // The worker re-blocks it before acking; then capacity appears.
    l.eval_committed(blocked("x", "web", 12, "a"), 12);
    assert_eq!(l.unblock("a", 13), 1);
    assert!(l.broker_mut().dequeue(ALL).is_none());
    l.ack("x", &d.token).unwrap();
    // Not lost: it runs again.
    assert_eq!(drain(&mut l), ["x"]);

    // A nack redelivers with the latest state: no extra run.
    l.eval_committed(blocked("x", "web", 14, "a"), 14);
    l.unblock("a", 15);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_committed(blocked("x", "web", 15, "a"), 16);
    l.unblock("a", 17);
    l.nack("x", &d.token).unwrap();
    assert!(l.nack("x", &d.token).is_err());
    assert!(l.ack("x", &d.token).is_err());
    assert_eq!(l.broker().stats().total_waiting, 1);
    clock.advance(Duration::from_secs(1));
    // Redelivered once, and only once.
    assert_eq!(drain(&mut l), ["x"]);

    // Ending it drops a deferred release too.
    let (mut l, _) = leader();
    l.establish(&state(vec![blocked("y", "web", 1, "a")]));
    l.unblock("a", 11);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_committed(blocked("y", "web", 12, "a"), 12);
    l.unblock("a", 13);
    l.eval_committed(eval("y", "web", "complete"), 14);
    l.ack("y", &d.token).unwrap();
    assert_eq!(drain(&mut l), Vec::<String>::new());
}

// req: spec 05 §3 (delivery limit); review: release while unacked
#[test]
fn a_failed_evaluation_drops_its_deferred_release() {
    let clock = FakeClock::default();
    let mut l = Leader::new(
        LeaderConfig {
            broker: BrokerConfig {
                delivery_limit: 1,
                ..BrokerConfig::default()
            },
            ..LeaderConfig::default()
        },
        &env(Arc::new(clock.clone())),
    );
    l.establish(&state(vec![blocked("x", "web", 1, "a")]));
    l.unblock("a", 11);
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.eval_committed(blocked("x", "web", 12, "a"), 12);
    l.unblock("a", 13);
    // Never acked: the nack timeout fails it.
    clock.advance(Duration::from_secs(60));
    l.broker_mut().tick();
    assert!(l.ack("x", &d.token).is_err());
    let out = l.take_outbox();
    assert_eq!(out.failed.len(), 1);
    assert!(l.broker_mut().dequeue(ALL).is_none());
    // Run again later under the same id: the dropped release does not
    // come back after the ack.
    l.eval_committed(eval("x", "web", "pending"), 14);
    assert_eq!(drain(&mut l), ["x"]);
}

// req: spec 03 §3 (establish); review: late report
#[test]
fn reports_already_in_the_established_state_are_ignored() {
    let (mut l, _) = leader();
    l.establish(&state(vec![eval("p", "web", "pending")]));
    let d = l.broker_mut().dequeue(ALL).unwrap();
    l.ack("p", &d.token).unwrap();
    // The hook reports the commit the state already had: not run again.
    l.eval_committed(eval("p", "web", "pending"), 10);
    assert!(l.broker_mut().dequeue(ALL).is_none());
    l.eval_committed(eval("q", "web", "pending"), 11);
    assert_eq!(drain(&mut l), ["q"]);
}
