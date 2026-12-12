//! The local log: writes applied one at a time at the next index and
//! reported to the leader (spec 05 §2; jobs HTTP API plan Q31, Task 21).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use ronin_core::{Env, Supervisor};
use ronin_server::commit::Write;
use ronin_server::drainer::DrainWrites;
use ronin_server::log::{LocalLog, Log};
use ronin_server::plan_request::PlanRequest;
use ronin_server::{Leader, LeaderConfig, LeaderHandle};
use ronin_state::StateStore;
use ronin_structs::{Allocation, Evaluation, Node};
use ronin_testkit::{FakeClock, SeededRng, SeqIdGen};
use tokio::sync::watch;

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

/// A log over an empty store, with its leader handle.
fn log() -> (Arc<LocalLog>, LeaderHandle) {
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let env = Env::new(
        clock.clone(),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let handle = LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock.clone());
    let log = Arc::new(LocalLog::new(
        StateStore::new(),
        handle.clone(),
        clock,
        Arc::new(SeqIdGen::default()),
    ));
    (log, handle)
}

fn drain_eval(id: &str) -> Write {
    Write::Drain(DrainWrites {
        evals: vec![Arc::new(eval(id))],
        ..Default::default()
    })
}

// req: STS-4 (concurrent writes each get their own index, in order)
#[tokio::test]
async fn writes_apply_in_order_at_the_next_index() {
    let (log, _) = log();
    let writes = (0..10).map(|i| {
        let log = Arc::clone(&log);
        tokio::spawn(async move { log.write(drain_eval(&format!("e{i}"))).await.unwrap() })
    });
    let mut indexes: Vec<u64> = Vec::new();
    for w in writes {
        let (index, applied) = w.await.unwrap();
        let id = applied.evals[0].id.clone();
        let stored = log.reader().snapshot().eval(&id).unwrap().modify_index;
        assert_eq!(stored, index, "{id}");
        indexes.push(index);
    }
    indexes.sort_unstable();
    assert_eq!(indexes, (1..=10).collect::<Vec<u64>>());
    assert_eq!(log.reader().snapshot().index(), 10);
}

// req: STS-4 (a node registration write)
#[tokio::test]
async fn a_node_is_written_and_reported() {
    let (log, handle) = log();
    handle.with(|l| l.establish(&log.reader().snapshot()));
    let node = Node {
        id: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        ..Default::default()
    };
    let (index, applied) = log.write(Write::UpsertNode(Box::new(node))).await.unwrap();
    let stored = log.reader().snapshot().node("n1").unwrap().clone();
    assert_eq!((stored.create_index, stored.modify_index), (index, index));
    assert_eq!(applied.nodes.len(), 1);
}

// req: STS-4 (the outbox loop commits what the leader wants written)
#[tokio::test]
async fn the_outbox_loop_commits_a_submitted_plan() {
    let (log, handle) = log();
    let supervisor = Supervisor::new("test");
    let (_lead, leadership) = watch::channel(Some(1));
    supervisor.spawn({
        let handle = handle.clone();
        let reader = log.reader();
        let supervisor = supervisor.clone();
        move |_| ronin_server::run(handle, reader, leadership, supervisor)
    });
    supervisor.spawn({
        let log = Arc::clone(&log);
        move |stop| log.run_outbox(stop)
    });
    // Wait for the term to start, then put an evaluation and an allocation
    // in the state through the log.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !handle.read(Leader::is_leader) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let alloc = Allocation {
        id: "a0".into(),
        namespace: "default".into(),
        job_id: "job-e1".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        ..Default::default()
    };
    log.write(Write::Plan(
        ronin_server::applier::PlanQueue::default().ticket(),
        ronin_server::applier::PlanResult {
            committed: PlanRequest {
                upsert: IndexMap::from([("n1".to_string(), vec![alloc.clone()])]),
                ..Default::default()
            },
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    log.write(drain_eval("e1")).await.unwrap();
    let delivery = handle
        .dequeue(&["service"], Duration::from_secs(5))
        .await
        .expect("the committed evaluation is delivered");
    let (_, index) = tokio::time::timeout(
        Duration::from_secs(5),
        handle.submit_plan(PlanRequest {
            eval_id: "e1".into(),
            eval_token: delivery.token,
            stop: IndexMap::from([(
                "n1".to_string(),
                vec![Allocation {
                    desired_status: "stop".into(),
                    ..alloc
                }],
            )]),
            ..Default::default()
        }),
    )
    .await
    .expect("the plan commits")
    .unwrap();
    let a0 = log.reader().snapshot().alloc("a0").unwrap().clone();
    assert_eq!(
        (a0.desired_status.as_str(), a0.modify_index),
        ("stop", index)
    );
    supervisor
        .shutdown(
            &FakeClock::new(jiff::Timestamp::UNIX_EPOCH),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}
