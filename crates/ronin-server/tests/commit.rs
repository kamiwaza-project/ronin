//! The commit layer: what a write does to the state (spec 05 §2, STS-4;
//! jobs HTTP API plan Q23, Task 18).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_core::Env;
use ronin_server::applier::PlanResult;
use ronin_server::commit::{
    Applied, DESC_DEPLOYMENT_CANCELLED, EVAL_CANCELED, EVAL_FAILED, Write, apply, report, writes_of,
};
use ronin_server::eval_writes::EvalWrites;
use ronin_server::plan_request::PlanRequest;
use ronin_server::{Leader, LeaderConfig, Outbox};
use ronin_state::StateStore;
use ronin_structs::{Allocation, Deployment, DesiredTransition, Evaluation, Job};
use ronin_testkit::{FakeClock, SeededRng, SeqIdGen};

const NOW: i64 = 1_767_225_600_000_000_000;

fn job() -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority: 50,
        ..Default::default()
    }
}

fn alloc(id: &str, create: u64) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        node_id: "n1".into(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: "pending".into(),
        job: Some(Box::new(job())),
        create_index: create,
        modify_index: create,
        alloc_modify_index: create,
        ..Default::default()
    }
}

fn eval(id: &str, status: &str, create: u64) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        r#type: "service".into(),
        priority: 50,
        status: status.into(),
        create_index: create,
        modify_index: create,
        ..Default::default()
    }
}

/// A store at index 3 with the job, a running allocation `a0`, an
/// evaluation `e1` and a deployment `d0`.
fn store() -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(3).unwrap();
    txn.upsert_job(job());
    txn.upsert_alloc(Allocation {
        client_status: "running".into(),
        ..alloc("a0", 3)
    });
    txn.upsert_eval(eval("e1", "pending", 3));
    txn.upsert_deployment(Deployment {
        id: "d0".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: "running".into(),
        create_index: 3,
        modify_index: 3,
        ..Default::default()
    });
    txn.commit();
    store
}

fn by_node(list: Vec<Allocation>) -> IndexMap<String, Vec<Allocation>> {
    IndexMap::from([("n1".to_string(), list)])
}

fn commit(store: &mut StateStore, write: Write) -> Applied {
    let mut txn = store.txn(10).unwrap();
    let applied = apply(&mut txn, write, NOW).unwrap();
    txn.commit();
    applied
}

fn ticket() -> ronin_server::applier::Ticket {
    let mut queue = ronin_server::applier::PlanQueue::default();
    queue.ticket()
}

// req: STS-4 (a committed plan places, stops and writes its deployment and
// evaluations, each stamped with the write's index)
#[test]
fn a_plan_places_and_stops() {
    let mut store = store();
    let stopped = Allocation {
        desired_status: "stop".into(),
        desired_description: "alloc not needed".into(),
        ..alloc("a0", 3)
    };
    let in_place = Allocation {
        id: "a2".into(),
        ..alloc("a2", 0)
    };
    let mut txn = store.txn(5).unwrap();
    txn.upsert_alloc(alloc("a2", 5));
    txn.commit();
    let result = PlanResult {
        committed: PlanRequest {
            upsert: by_node(vec![
                alloc("a1", 0),
                Allocation {
                    create_index: 5,
                    ..in_place
                },
            ]),
            stop: by_node(vec![stopped]),
            deployment: Some(Deployment {
                id: "d1".into(),
                namespace: "default".into(),
                job_id: "web".into(),
                status: "running".into(),
                ..Default::default()
            }),
            cancel_deployment: Some("d0".into()),
            evals: vec![eval("f1", "pending", 0)],
            ..Default::default()
        },
        ..Default::default()
    };
    let t = ticket();
    let applied = commit(&mut store, Write::Plan(t, result));
    let s = store.reader().snapshot();
    let a1 = s.alloc("a1").unwrap();
    assert_eq!(
        (a1.create_index, a1.modify_index, a1.alloc_modify_index),
        (10, 10, 10)
    );
    let a0 = s.alloc("a0").unwrap();
    assert_eq!(a0.desired_status, "stop");
    assert_eq!(
        (a0.create_index, a0.modify_index, a0.alloc_modify_index),
        (3, 10, 10)
    );
    let a2 = s.alloc("a2").unwrap();
    assert_eq!(
        (a2.create_index, a2.modify_index, a2.alloc_modify_index),
        (5, 10, 5),
        "an in-place update keeps its AllocModifyIndex"
    );
    let d1 = s.deployment("d1").unwrap();
    assert_eq!((d1.create_index, d1.modify_index), (10, 10));
    let d0 = s.deployment("d0").unwrap();
    assert_eq!(
        (
            d0.status.as_str(),
            d0.status_description.as_str(),
            d0.modify_index
        ),
        ("cancelled", DESC_DEPLOYMENT_CANCELLED, 10)
    );
    let f1 = s.eval("f1").unwrap();
    assert_eq!((f1.create_index, f1.modify_index), (10, 10));
    assert_eq!(applied.tickets, [t]);
    assert_eq!(applied.evals.len(), 1);
    assert_eq!(s.index(), 10);
}

// req: STS-4 (a desired transition is a desired change)
#[test]
fn a_desired_transition_moves_alloc_modify_index() {
    let mut store = store();
    let marked = Allocation {
        desired_transition: DesiredTransition {
            migrate: Some(true),
            ..Default::default()
        },
        ..alloc("a0", 3)
    };
    let result = PlanResult {
        committed: PlanRequest {
            upsert: by_node(vec![marked]),
            ..Default::default()
        },
        ..Default::default()
    };
    commit(&mut store, Write::Plan(ticket(), result));
    let a0 = store.reader().snapshot().alloc("a0").unwrap().clone();
    assert_eq!(a0.alloc_modify_index, 10);
}

// req: STS-4 (evaluation writes update one and create others)
#[test]
fn eval_writes_update_and_create() {
    let mut store = store();
    let writes = EvalWrites {
        update: Evaluation {
            create_index: 0,
            ..eval("e1", "complete", 3)
        },
        create: vec![eval("b1", "blocked", 0)],
    };
    let t = ticket();
    let applied = commit(&mut store, Write::Evals(t, writes));
    let s = store.reader().snapshot();
    let e1 = s.eval("e1").unwrap();
    assert_eq!(
        (e1.status.as_str(), e1.create_index, e1.modify_index),
        ("complete", 3, 10)
    );
    let b1 = s.eval("b1").unwrap();
    assert_eq!((b1.create_index, b1.modify_index), (10, 10));
    assert_eq!(applied.tickets, [t]);
    let ids: Vec<&str> = applied.evals.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["e1", "b1"]);
}

// req: STS-4 (canceled and failed evaluations)
#[test]
fn cancel_and_failed_write_their_status() {
    let mut store = store();
    let e = Arc::new(eval("e1", "blocked", 3));
    let applied = commit(&mut store, Write::Cancel(vec![Arc::clone(&e)]));
    let s = store.reader().snapshot();
    let e1 = s.eval("e1").unwrap();
    assert_eq!(
        (e1.status.as_str(), e1.modify_index, e1.modify_time),
        (EVAL_CANCELED, 10, NOW)
    );
    assert_eq!(applied.evals.len(), 1);
    let mut txn = store.txn(11).unwrap();
    apply(&mut txn, Write::Failed(vec![e]), NOW).unwrap();
    txn.commit();
    let e1 = store.reader().snapshot().eval("e1").unwrap().clone();
    assert_eq!((e1.status.as_str(), e1.modify_index), (EVAL_FAILED, 11));
}

fn leader() -> Leader {
    let env = Env::new(
        Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH)),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let mut l = Leader::new(LeaderConfig::default(), &env);
    l.establish(&StateStore::new().reader().snapshot());
    l
}

// req: STS-4 (a commit is reported to the leader: tickets, evaluations)
#[test]
fn report_tells_the_leader() {
    let mut store = store();
    let mut l = leader();
    // The plan's evaluation is delivered to a worker first.
    l.eval_committed(eval("e1", "pending", 3), 3);
    let delivery = l.broker_mut().dequeue(&["service"]).unwrap();
    let t = l
        .submit_plan(PlanRequest {
            eval_id: "e1".into(),
            eval_token: delivery.token.clone(),
            stop: by_node(vec![Allocation {
                desired_status: "stop".into(),
                ..alloc("a0", 3)
            }]),
            ..Default::default()
        })
        .unwrap();
    l.apply_plans(&store.reader().snapshot());
    let outbox = l.take_outbox();
    let writes = writes_of(outbox);
    assert_eq!(writes.len(), 1);
    let mut txn = store.txn(10).unwrap();
    let mut applied = apply(&mut txn, writes.into_iter().next().unwrap(), NOW).unwrap();
    txn.commit();
    applied.evals.push(Arc::new(Evaluation {
        job_id: "other".into(),
        ..eval("p1", "pending", 10)
    }));
    report(&mut l, &applied, 10);
    assert_eq!(l.plan_outcome(t).map(|(_, i)| i), Some(10));
    assert_eq!(
        l.broker().stats().total_ready,
        1,
        "the pending evaluation is enqueued"
    );
    // A ticket the leader no longer waits for is ignored.
    report(&mut l, &applied, 11);
}

// req: STS-4 (an outbox splits into writes in the order of its fields)
#[test]
fn writes_of_keeps_the_outbox_order() {
    let outbox = Outbox {
        cancel: vec![Arc::new(eval("c", "blocked", 1))],
        failed: vec![Arc::new(eval("f", "pending", 1))],
        plans: vec![(ticket(), PlanResult::default())],
        evals: vec![(ticket(), EvalWrites::default())],
        ..Default::default()
    };
    let kinds: Vec<&str> = writes_of(outbox)
        .iter()
        .map(|w| match w {
            Write::Cancel(_) => "cancel",
            Write::Failed(_) => "failed",
            Write::Plan(..) => "plan",
            Write::Evals(..) => "evals",
        })
        .collect();
    assert_eq!(kinds, ["cancel", "failed", "plan", "evals"]);
    assert!(writes_of(Outbox::default()).is_empty());
}

// req: STS-4 (edge cases: an unknown deployment to cancel, a description
// change, an evaluation the state does not have)
#[test]
fn edges_of_a_plan_and_of_ended_evaluations() {
    let mut store = store();
    let result = PlanResult {
        committed: PlanRequest {
            upsert: by_node(vec![Allocation {
                desired_description: "a new reason".into(),
                ..alloc("a0", 3)
            }]),
            cancel_deployment: Some("nope".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    commit(&mut store, Write::Plan(ticket(), result));
    let s = store.reader().snapshot();
    assert_eq!(
        s.alloc("a0").unwrap().alloc_modify_index,
        10,
        "a desired change"
    );
    assert!(s.deployment("nope").is_none());
    let mut txn = store.txn(11).unwrap();
    let applied = apply(
        &mut txn,
        Write::Cancel(vec![Arc::new(eval("gone", "blocked", 2))]),
        NOW,
    )
    .unwrap();
    txn.commit();
    let gone = store.reader().snapshot().eval("gone").unwrap().clone();
    assert_eq!(
        (gone.status.as_str(), gone.create_index, gone.modify_index),
        (EVAL_CANCELED, 11, 11)
    );
    assert_eq!(applied.evals.len(), 1);
}

// req: STS-4 (report passes jobs, removed jobs and nodes to the leader)
#[test]
fn report_passes_jobs_and_nodes() {
    let mut l = leader();
    let applied = Applied {
        jobs: vec![Arc::new(job())],
        removed_jobs: vec![("default".into(), "web".into())],
        nodes: vec![Arc::new(ronin_structs::Node {
            id: "n1".into(),
            status: "ready".into(),
            scheduling_eligibility: "eligible".into(),
            ..Default::default()
        })],
        ..Applied::default()
    };
    report(&mut l, &applied, 10);
    assert_eq!(
        l.periodic().tracked(),
        0,
        "a non-periodic job is not launched"
    );
}
