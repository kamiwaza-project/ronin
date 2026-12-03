//! Core garbage collection: thresholds at ±1, eligibility, cascades,
//! intervals, forced collection (spec 05 §3, on a fake clock).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use rsmad_core::{Clock, Env};
use rsmad_server::gc::plan;
use rsmad_server::{CoreGc, GcConfig, GcPlan, Leader, LeaderConfig};
use rsmad_state::{Snapshot, StateStore};
use rsmad_structs::{Allocation, Deployment, Evaluation, Job, Node};
use rsmad_testkit::{FakeClock, SeededRng, SeqIdGen};

const HOUR: i64 = 3_600_000_000_000;

/// The fake clock's start, 2026-01-01T00:00:00Z.
fn now() -> Timestamp {
    FakeClock::default().now()
}

/// Unix nanoseconds `ago` before [`now`].
fn ago(ago: i64) -> i64 {
    i64::try_from(now().as_nanosecond()).unwrap() - ago
}

fn job(id: &str, kind: &str, status: &str) -> Job {
    Job {
        id: id.into(),
        namespace: "default".into(),
        r#type: kind.into(),
        status: status.into(),
        submit_time: ago(100 * HOUR),
        ..Default::default()
    }
}

fn eval(id: &str, job: &str, kind: &str, status: &str, changed: i64) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: job.into(),
        r#type: kind.into(),
        status: status.into(),
        modify_time: changed,
        ..Default::default()
    }
}

fn alloc(id: &str, eval: &str, job: &str, client: &str, changed: i64) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        eval_id: eval.into(),
        job_id: job.into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: client.into(),
        modify_time: changed,
        ..Default::default()
    }
}

fn deployment(id: &str, job: &str, status: &str, create_index: u64, changed: i64) -> Deployment {
    Deployment {
        id: id.into(),
        namespace: "default".into(),
        job_id: job.into(),
        status: status.into(),
        create_index,
        modify_time: changed,
        ..Default::default()
    }
}

fn node(id: &str, status: &str, changed_secs: i64) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        status_updated_at: changed_secs,
        ..Default::default()
    }
}

#[derive(Default)]
struct World {
    jobs: Vec<Job>,
    evals: Vec<Evaluation>,
    allocs: Vec<Allocation>,
    deployments: Vec<Deployment>,
    nodes: Vec<Node>,
}

impl World {
    fn state(self) -> Snapshot {
        let mut store = StateStore::new();
        let mut txn = store.txn(10).unwrap();
        for (i, mut e) in self.evals.into_iter().enumerate() {
            if e.create_index == 0 {
                e.create_index = u64::try_from(i).unwrap() + 1;
            }
            txn.upsert_eval(e);
        }
        for j in self.jobs {
            txn.upsert_job(j);
        }
        for a in self.allocs {
            txn.upsert_alloc(a);
        }
        for d in self.deployments {
            txn.upsert_deployment(d);
        }
        for n in self.nodes {
            txn.upsert_node(n);
        }
        txn.commit()
    }
}

fn rest(world: World) -> GcPlan {
    plan(
        &world.state(),
        &GcConfig::default(),
        now(),
        false,
        true,
        false,
    )
}

fn jobs(world: World) -> GcPlan {
    plan(
        &world.state(),
        &GcConfig::default(),
        now(),
        true,
        false,
        false,
    )
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(ToString::to_string).collect()
}

// req: spec 05 §3 (core GC: eval_gc_threshold ±1)
#[test]
fn terminal_evaluations_go_exactly_at_eval_gc_threshold() {
    let p = rest(World {
        evals: vec![
            eval("at", "j", "service", "complete", ago(HOUR)),
            eval("before", "j", "service", "complete", ago(HOUR - 1)),
            eval("failed", "j", "service", "failed", ago(HOUR)),
            eval("canceled", "j", "service", "canceled", ago(HOUR)),
            eval("pending", "j", "service", "pending", ago(10 * HOUR)),
            eval("blocked", "j", "service", "blocked", ago(10 * HOUR)),
        ],
        ..World::default()
    });
    assert_eq!(p.evals, strings(&["at", "canceled", "failed"]));
}

// req: spec 05 §3 (core GC: batch_eval_gc_threshold ±1)
#[test]
fn batch_evaluations_wait_for_batch_eval_gc_threshold_and_the_latest_stays() {
    let p = rest(World {
        jobs: vec![job("b", "batch", "running")],
        evals: vec![
            eval("at", "b", "batch", "complete", ago(24 * HOUR)),
            eval("before", "b", "batch", "complete", ago(24 * HOUR - 1)),
            // The most recent one of the job, however old.
            Evaluation {
                create_index: 99,
                ..eval("latest", "b", "batch", "complete", ago(100 * HOUR))
            },
        ],
        ..World::default()
    });
    assert_eq!(p.evals, strings(&["at"]));
}

// req: spec 05 §3 (core GC: allocations go with their evaluation)
#[test]
fn an_evaluation_waits_for_its_allocations_and_takes_them_along() {
    let old = ago(2 * HOUR);
    let p = rest(World {
        evals: vec![
            eval("done", "j", "service", "complete", old),
            eval("running", "j", "service", "complete", old),
            eval("recent", "j", "service", "complete", old),
        ],
        allocs: vec![
            alloc("d1", "done", "j", "complete", old),
            alloc("d2", "done", "j", "failed", old),
            alloc("d3", "done", "j", "lost", old),
            Allocation {
                desired_status: "stop".into(),
                ..alloc("d4", "done", "j", "running", old)
            },
            Allocation {
                desired_status: "evict".into(),
                ..alloc("d5", "done", "j", "pending", old)
            },
            alloc("r1", "running", "j", "running", old),
            alloc("n1", "recent", "j", "complete", ago(HOUR - 1)),
        ],
        ..World::default()
    });
    assert_eq!(p.evals, strings(&["done"]));
    assert_eq!(p.allocs, strings(&["d1", "d2", "d3", "d4", "d5"]));
}

// req: spec 05 §3 (core GC: batch work is not lost)
#[test]
fn a_live_batch_job_keeps_the_allocations_of_its_collected_evaluations() {
    let old = ago(30 * HOUR);
    let world = |status: &str| World {
        jobs: vec![job("b", "batch", status)],
        evals: vec![
            eval("e1", "b", "batch", "complete", old),
            eval("e2", "b", "batch", "complete", old),
        ],
        allocs: vec![alloc("a1", "e1", "b", "complete", old)],
        ..World::default()
    };
    let p = rest(world("running"));
    assert_eq!(p.evals, strings(&["e1"]));
    assert_eq!(p.allocs, [] as [std::string::String; 0]);

    // Dead, or gone: nothing left to protect.
    let p = rest(world("dead"));
    assert_eq!(p.allocs, strings(&["a1"]));
    let gone = World {
        jobs: vec![],
        ..world("dead")
    };
    assert_eq!(rest(gone).allocs, strings(&["a1"]));
}

// req: spec 05 §3 (core GC: job_gc_threshold ±1)
#[test]
fn dead_jobs_go_at_job_gc_threshold_after_their_last_change_with_everything() {
    let world = |last_alloc_change: i64| World {
        jobs: vec![job("j", "service", "dead")],
        evals: vec![eval("e", "j", "service", "complete", ago(10 * HOUR))],
        allocs: vec![alloc("a", "e", "j", "complete", last_alloc_change)],
        deployments: vec![deployment("d", "j", "successful", 1, ago(10 * HOUR))],
        ..World::default()
    };
    let p = jobs(world(ago(4 * HOUR)));
    assert_eq!(
        p,
        GcPlan {
            jobs: vec![("default".into(), "j".into())],
            evals: strings(&["e"]),
            allocs: strings(&["a"]),
            deployments: strings(&["d"]),
            nodes: vec![],
        }
    );
    // An allocation changed later keeps the job a little longer.
    assert!(jobs(world(ago(4 * HOUR - 1))).is_empty());
}

// req: spec 05 §3 (core GC: job_gc_threshold ±1)
#[test]
fn a_job_goes_only_when_dead_and_all_its_work_is_terminal() {
    let old = ago(10 * HOUR);
    let p = jobs(World {
        jobs: vec![
            job("running", "service", "running"),
            job("blocked", "service", "dead"),
            job("alloc", "service", "dead"),
            job("submitted", "service", "dead"),
            Job {
                submit_time: ago(4 * HOUR - 1),
                ..job("resubmitted", "service", "dead")
            },
            job("deploying", "service", "dead"),
            job("empty", "service", "dead"),
        ],
        evals: vec![
            eval("e1", "blocked", "service", "blocked", old),
            eval("e2", "alloc", "service", "complete", old),
        ],
        allocs: vec![alloc("a1", "e2", "alloc", "running", old)],
        deployments: vec![deployment("d1", "deploying", "running", 1, ago(HOUR))],
        ..World::default()
    });
    assert_eq!(
        p.jobs,
        [
            ("default".to_string(), "empty".to_string()),
            ("default".to_string(), "submitted".to_string())
        ]
    );
}

// req: spec 05 §3 (core GC: deployment_gc_threshold ±1)
#[test]
fn terminal_deployments_go_at_deployment_gc_threshold_but_a_jobs_latest_stays() {
    let p = rest(World {
        jobs: vec![job("j", "service", "running")],
        deployments: vec![
            deployment("at", "j", "successful", 1, ago(HOUR)),
            deployment("failed", "j", "failed", 2, ago(HOUR)),
            deployment("cancelled", "j", "cancelled", 3, ago(HOUR)),
            deployment("before", "j", "successful", 4, ago(HOUR - 1)),
            deployment("running", "j", "running", 5, ago(10 * HOUR)),
            deployment("latest", "j", "successful", 9, ago(10 * HOUR)),
            // Its job is gone: the latest goes too.
            deployment("orphan", "gone", "successful", 9, ago(HOUR)),
        ],
        ..World::default()
    });
    assert_eq!(
        p.deployments,
        strings(&["at", "cancelled", "failed", "orphan"])
    );
}

// req: spec 05 §3 (core GC: node_gc_threshold ±1)
#[test]
fn down_nodes_go_at_node_gc_threshold_without_live_allocations() {
    let secs = |ns: i64| ns / 1_000_000_000;
    let p = rest(World {
        nodes: vec![
            node("at", "down", secs(ago(24 * HOUR))),
            node("before", "down", secs(ago(24 * HOUR)) + 1),
            node("ready", "ready", 0),
            node("busy", "down", 0),
            node("done", "down", 0),
        ],
        allocs: vec![
            Allocation {
                node_id: "busy".into(),
                ..alloc("a1", "e", "j", "running", 0)
            },
            Allocation {
                node_id: "done".into(),
                ..alloc("a2", "e", "j", "complete", 0)
            },
        ],
        // The running allocation also keeps its evaluation.
        evals: vec![eval("e", "j", "service", "complete", 0)],
        ..World::default()
    });
    assert_eq!(p.nodes, strings(&["at", "done"]));
}

// req: spec 05 §3 (core GC: forced collection)
#[test]
fn a_forced_collection_ignores_thresholds_but_not_the_rules() {
    let s = World {
        jobs: vec![
            Job {
                submit_time: ago(0),
                ..job("dead", "service", "dead")
            },
            job("live", "service", "running"),
        ],
        evals: vec![
            eval("fresh", "live", "service", "complete", ago(0)),
            eval("pending", "live", "service", "pending", ago(0)),
        ],
        nodes: vec![node("down", "down", secs_now()), node("up", "ready", 0)],
        ..World::default()
    }
    .state();
    let p = plan(&s, &GcConfig::default(), now(), true, true, true);
    assert_eq!(p.jobs, [("default".to_string(), "dead".to_string())]);
    assert_eq!(p.evals, strings(&["fresh"]));
    assert_eq!(p.nodes, strings(&["down"]));
    // Without force, nothing is old enough.
    assert!(plan(&s, &GcConfig::default(), now(), true, true, false).is_empty());
}

fn secs_now() -> i64 {
    now().as_second()
}

// --- the collector's intervals ---

fn collector(config: GcConfig) -> (CoreGc, FakeClock) {
    let clock = FakeClock::default();
    let mut gc = CoreGc::new(config, Arc::new(clock.clone()));
    gc.set_enabled(true);
    (gc, clock)
}

/// A dead job and an old terminal evaluation of a live job.
fn garbage() -> Snapshot {
    World {
        jobs: vec![
            job("dead", "service", "dead"),
            job("live", "service", "running"),
        ],
        evals: vec![eval("old", "live", "service", "complete", ago(10 * HOUR))],
        ..World::default()
    }
    .state()
}

// req: spec 05 §3 (core GC: intervals)
#[test]
fn collections_run_on_their_intervals() {
    let (mut gc, clock) = collector(GcConfig {
        job_interval: Duration::from_secs(600),
        ..GcConfig::default()
    });
    let s = garbage();
    assert_eq!(
        gc.next_deadline(),
        Some(clock.monotonic() + Duration::from_secs(300))
    );
    clock.advance(Duration::from_secs(299));
    gc.tick(&s);
    assert!(gc.take().is_empty());

    // Five minutes: evaluations, not jobs yet.
    clock.advance(Duration::from_secs(1));
    gc.tick(&s);
    let p = gc.take();
    assert_eq!(p.evals, strings(&["old"]));
    assert_eq!(
        p.jobs,
        [] as [(std::string::String, std::string::String); 0]
    );
    assert_eq!(
        gc.next_deadline(),
        Some(clock.monotonic() + Duration::from_secs(300))
    );

    // Ten minutes: both.
    clock.advance(Duration::from_secs(300));
    gc.tick(&s);
    let p = gc.take();
    assert_eq!(p.jobs, [("default".to_string(), "dead".to_string())]);
    assert_eq!(p.evals, strings(&["old"]));
}

// req: spec 05 §3 (core GC: intervals)
#[test]
fn plans_not_yet_taken_merge_without_duplicates() {
    let (mut gc, clock) = collector(GcConfig::default());
    let s = garbage();
    clock.advance(Duration::from_secs(300));
    gc.tick(&s);
    assert!(gc.force(&s));
    let p = gc.take();
    assert_eq!(p.evals, strings(&["old"]));
    assert_eq!(p.jobs.len(), 1);
}

// req: spec 05 §3 (core GC: disabled outside leadership)
#[test]
fn a_disabled_collector_does_nothing() {
    let (mut gc, clock) = collector(GcConfig::default());
    let s = garbage();
    gc.force(&s);
    gc.set_enabled(false);
    assert!(!gc.enabled());
    assert!(gc.take().is_empty());
    assert_eq!(gc.next_deadline(), None);
    assert!(!gc.force(&s));
    clock.advance(Duration::from_secs(3600));
    gc.tick(&s);
    assert!(gc.take().is_empty());
}

// --- the leader ---

// req: spec 05 §3 (core GC: runs on the leader)
#[test]
fn the_leader_collects_while_it_leads() {
    let clock = FakeClock::default();
    let clock_dyn: Arc<dyn Clock> = Arc::new(clock.clone());
    let env = Env::new(
        clock_dyn,
        Arc::new(SeededRng::new(7)),
        Arc::new(SeqIdGen::default()),
    );
    let mut l = Leader::new(LeaderConfig::default(), &env);
    let s = garbage();
    assert!(!l.force_gc(&s));

    l.establish(&s);
    assert!(l.gc().enabled());
    assert_eq!(
        l.next_deadline(),
        Some(clock.monotonic() + Duration::from_secs(300))
    );
    clock.advance(Duration::from_secs(300));
    l.tick_with(&s);
    let out = l.take_outbox();
    assert!(!out.is_empty());
    assert_eq!(out.gc.evals, strings(&["old"]));
    assert_eq!(out.gc.jobs.len(), 1);

    assert!(l.force_gc(&s));
    assert_eq!(l.take_outbox().gc.evals, strings(&["old"]));

    l.revoke();
    assert!(!l.gc().enabled());
}

// req: spec 05 §3 (core GC: runs on the leader)
#[test]
fn any_delete_makes_the_plan_not_empty() {
    assert!(GcPlan::default().is_empty());
    let one = || vec!["x".to_string()];
    for p in [
        GcPlan {
            jobs: vec![("default".into(), "j".into())],
            ..GcPlan::default()
        },
        GcPlan {
            evals: one(),
            ..GcPlan::default()
        },
        GcPlan {
            allocs: one(),
            ..GcPlan::default()
        },
        GcPlan {
            deployments: one(),
            ..GcPlan::default()
        },
        GcPlan {
            nodes: one(),
            ..GcPlan::default()
        },
    ] {
        assert!(!p.is_empty(), "{p:?}");
    }
}
