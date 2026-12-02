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
use rsmad_server::{BrokerConfig, Leader, Outbox};
use rsmad_state::{Snapshot, StateStore};
use rsmad_structs::{Evaluation, Node};
use rsmad_testkit::{FakeClock, SeqIdGen};

const ALL: &[&str] = &["service", "batch"];

fn leader() -> (Leader, FakeClock) {
    let clock = FakeClock::default();
    let l = Leader::new(
        BrokerConfig::default(),
        Arc::new(clock.clone()),
        Arc::new(SeqIdGen::default()),
    );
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
        l.broker_mut().ack(&d.eval.id, &d.token).unwrap();
    }
    out
}

// req: spec 03 §3 (leadership-scoped subsystems)
#[test]
fn a_follower_ignores_commits() {
    let (mut l, _) = leader();
    assert!(!l.is_leader());
    l.eval_committed(eval("p", "web", "pending"));
    l.eval_committed(blocked("b", "api", 1, "a"));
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
    l.eval_committed(blocked("b2", "api", 2, "a"));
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
    l.eval_committed(eval("p", "web", "pending"));
    l.eval_committed(blocked("b", "api", 1, "a"));
    assert_eq!(l.broker().stats().total_ready, 1);
    assert_eq!(l.blocked().get("default", "api").unwrap().id, "b");

    // Another evaluation of the job ending does not untrack it.
    l.eval_committed(eval("other", "api", "complete"));
    assert!(l.blocked().get("default", "api").is_some());
    // The blocked one ending does.
    l.eval_committed(eval("b", "api", "canceled"));
    assert!(l.blocked().get("default", "api").is_none());

    // A blocked evaluation that missed a change goes straight to the broker.
    l.unblock("a", 5);
    l.eval_committed(blocked("late", "db", 4, "a"));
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

    l.job_removed("default", "j2");
    assert_eq!(l.blocked().stats().total_blocked, 0);
}

// req: spec 05 §3 (dedupe per job, delivery limit)
#[test]
fn the_outbox_collects_cancels_and_failures() {
    let (mut l, clock) = leader();
    l.establish(&state(vec![blocked("old", "j1", 1, "a")]));
    l.eval_committed(blocked("new", "j1", 2, "a"));
    l.eval_committed(eval("p", "web", "pending"));
    for _ in 0..BrokerConfig::default().delivery_limit {
        let d = l.broker_mut().dequeue(ALL).unwrap();
        l.broker_mut().nack(&d.eval.id, &d.token).unwrap();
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
