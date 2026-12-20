//! The server gauges `/v1/metrics` reports (API-009; jobs HTTP API plan
//! H17, Q107).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::sync::Arc;

use kiyome_core::Env;
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::metrics::{job_status_gauges, leader_gauges};
use ronin_server::plan_request::PlanRequest;
use ronin_server::{Leader, LeaderConfig};
use ronin_state::StateStore;
use ronin_structs::{Evaluation, Job};

fn leader() -> Leader {
    let env = Env::new(
        Arc::new(FakeClock::default()),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    Leader::new(LeaderConfig::default(), &env)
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

fn gauges(list: Vec<(&'static str, f64)>) -> BTreeMap<&'static str, f64> {
    list.into_iter().collect()
}

// req: API-009 (the broker, blocked and plan queue gauges follow the
// leader: ready and unacked evaluations, blocked ones and the duplicates
// waiting to be cancelled, queued plans; plan Q107)
#[test]
fn leader_gauges_follow_the_leader() {
    let mut l = leader();
    l.establish(&StateStore::new().reader().snapshot());
    let fresh = gauges(leader_gauges(&l));
    assert_eq!(fresh.len(), 9);
    assert!(fresh.values().all(|v| *v == 0.0));
    for id in ["a", "b"] {
        l.eval_committed(eval(id, &format!("job-{id}"), "pending"), 2);
    }
    let delivery = l.broker_mut().dequeue(&["service"]).unwrap();
    for (id, index) in [("x", 3), ("y", 4)] {
        l.eval_committed(eval(id, "job-blocked", "blocked"), index);
    }
    l.submit_plan(PlanRequest {
        eval_id: delivery.eval.id.clone(),
        eval_token: delivery.token.clone(),
        ..PlanRequest::default()
    })
    .unwrap();
    let g = gauges(leader_gauges(&l));
    assert_eq!(g["nomad.nomad.broker.total_ready"], 1.0);
    assert_eq!(g["nomad.nomad.broker.total_unacked"], 1.0);
    assert_eq!(g["nomad.nomad.broker.total_pending"], 0.0);
    assert_eq!(g["nomad.nomad.broker.total_waiting"], 0.0);
    assert_eq!(g["nomad.nomad.blocked_evals.total_blocked"], 1.0);
    assert_eq!(g["nomad.nomad.broker.total_cancelable"], 1.0);
    assert_eq!(g["nomad.nomad.blocked_evals.total_escaped"], 0.0);
    assert_eq!(g["nomad.nomad.blocked_evals.total_quota_limit"], 0.0);
    assert_eq!(g["nomad.nomad.plan.queue_depth"], 1.0);

    // Distinct counts, so no two broker gauges can be swapped unnoticed
    // (H17 review): unacked 1, ready 2, waiting 3, pending 4.
    l.eval_committed(eval("r", "job-r", "pending"), 5);
    for (i, id) in ["w1", "w2", "w3"].into_iter().enumerate() {
        let waiting = Evaluation {
            wait: 60_000_000_000,
            ..eval(id, &format!("job-{id}"), "pending")
        };
        l.eval_committed(waiting, 6 + i as u64);
    }
    for (i, id) in ["p1", "p2", "p3", "p4"].into_iter().enumerate() {
        l.eval_committed(eval(id, &delivery.eval.job_id, "pending"), 9 + i as u64);
    }
    let g = gauges(leader_gauges(&l));
    assert_eq!(g["nomad.nomad.broker.total_unacked"], 1.0);
    assert_eq!(g["nomad.nomad.broker.total_ready"], 2.0);
    assert_eq!(g["nomad.nomad.broker.total_waiting"], 3.0);
    assert_eq!(g["nomad.nomad.broker.total_pending"], 4.0);
}

// req: API-009 (the job status gauges count the stored statuses in every
// namespace; plan Q107)
#[test]
fn job_status_gauges_count_every_namespace() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    for (ns, id, status) in [
        ("default", "a", "pending"),
        ("default", "b", "running"),
        ("other", "c", "running"),
        ("other", "d", "dead"),
    ] {
        txn.upsert_job(Job {
            namespace: ns.into(),
            id: id.into(),
            status: status.into(),
            ..Default::default()
        });
    }
    let state = txn.commit();
    let g = gauges(job_status_gauges(&state));
    assert_eq!(
        g,
        BTreeMap::from([
            ("nomad.nomad.job_status.dead", 1.0),
            ("nomad.nomad.job_status.pending", 1.0),
            ("nomad.nomad.job_status.running", 2.0),
        ])
    );
}
