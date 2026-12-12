//! Job summaries and job status kept on commit (jobs HTTP API plan Q29,
//! Q30, Task 19).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_server::applier::{PlanQueue, PlanResult};
use ronin_server::commit::{Write, apply};
use ronin_server::gc::{GcPlan, Target};
use ronin_server::periodic::Launch;
use ronin_server::plan_request::PlanRequest;
use ronin_server::summary::{job_status, job_summary, refresh};
use ronin_state::StateStore;
use ronin_structs::{
    Allocation, Evaluation, Job, JobChildrenSummary, PeriodicConfig, TaskGroup, TaskGroupSummary,
};

fn job(groups: &[&str]) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        status: "pending".into(),
        task_groups: Some(
            groups
                .iter()
                .map(|g| TaskGroup {
                    name: (*g).into(),
                    count: 1,
                    ..Default::default()
                })
                .collect(),
        ),
        ..Default::default()
    }
}

fn alloc(id: &str, group: &str, client: &str) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: group.into(),
        desired_status: "run".into(),
        client_status: client.into(),
        create_index: 1,
        ..Default::default()
    }
}

fn eval(id: &str, status: &str, create: u64, queued: &[(&str, i64)]) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: status.into(),
        create_index: create,
        queued_allocations: Some(queued.iter().map(|(g, n)| ((*g).to_string(), *n)).collect()),
        ..Default::default()
    }
}

fn store_with(j: Job, allocs: Vec<Allocation>, evals: Vec<Evaluation>) -> StateStore {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(j);
    for a in allocs {
        txn.upsert_alloc(a);
    }
    for e in evals {
        txn.upsert_eval(e);
    }
    txn.commit();
    store
}

fn group(s: &ronin_structs::JobSummary, g: &str) -> TaskGroupSummary {
    s.summary.as_ref().unwrap()[g].clone()
}

// req: STS-2 (the recorded summary: one running allocation)
#[test]
fn the_recorded_summary_shape() {
    let store = store_with(job(&["g"]), vec![alloc("a", "g", "running")], vec![]);
    let s = store.reader().snapshot();
    let summary = job_summary(&s, s.job("default", "web").unwrap(), 4);
    assert_eq!(
        group(&summary, "g"),
        TaskGroupSummary {
            running: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        summary.children.as_deref(),
        Some(&JobChildrenSummary::default())
    );
    assert_eq!((summary.create_index, summary.modify_index), (4, 4));
    assert_eq!(
        (summary.job_id.as_str(), summary.namespace.as_str()),
        ("web", "default")
    );
}

// req: STS-2 (allocations are counted by client status)
#[test]
fn client_statuses_are_counted() {
    let allocs = [
        "pending", "running", "complete", "failed", "lost", "unknown", "running",
    ]
    .iter()
    .enumerate()
    .map(|(i, c)| alloc(&format!("a{i}"), "g", c))
    .chain([alloc("other-group", "h", "running")])
    .collect();
    let store = store_with(job(&["g", "h"]), allocs, vec![]);
    let s = store.reader().snapshot();
    let summary = job_summary(&s, s.job("default", "web").unwrap(), 2);
    assert_eq!(
        group(&summary, "g"),
        TaskGroupSummary {
            starting: 1,
            running: 2,
            complete: 1,
            failed: 1,
            lost: 1,
            unknown: 1,
            queued: 0,
        }
    );
    assert_eq!(group(&summary, "h").running, 1);
}

// req: STS-2 (what does not fit is left out: an unknown client status,
// queued counts of a group the job lacks, children of another namespace)
#[test]
fn what_does_not_fit_is_left_out() {
    let parent = Job {
        parameterized_job: Some(Box::default()),
        ..job(&["g"])
    };
    let mut store = store_with(
        parent,
        vec![alloc("a", "g", "strange"), alloc("b", "gone", "running")],
        vec![eval("e", "complete", 1, &[("gone", 3)])],
    );
    let mut txn = store.txn(2).unwrap();
    txn.upsert_job(Job {
        id: "c".into(),
        namespace: "other".into(),
        parent_id: "web".into(),
        status: "running".into(),
        ..job(&["g"])
    });
    txn.commit();
    let s = store.reader().snapshot();
    let parent = s.job("default", "web").unwrap();
    let summary = job_summary(&s, parent, 3);
    assert_eq!(group(&summary, "g"), TaskGroupSummary::default());
    assert_eq!(summary.summary.as_ref().unwrap().len(), 1);
    assert_eq!(
        summary.children.as_deref(),
        Some(&JobChildrenSummary::default())
    );
    assert_eq!(job_status(&s, parent), "running", "a parameterized parent");
}

// req: STS-2 (queued comes from the job's newest evaluation)
#[test]
fn queued_comes_from_the_newest_evaluation() {
    let store = store_with(
        job(&["g"]),
        vec![],
        vec![
            eval("old", "complete", 1, &[("g", 5)]),
            eval("new", "blocked", 2, &[("g", 2)]),
        ],
    );
    let s = store.reader().snapshot();
    let summary = job_summary(&s, s.job("default", "web").unwrap(), 3);
    assert_eq!(group(&summary, "g").queued, 2);
}

// req: STS-2 (a periodic parent counts its children)
#[test]
fn children_of_a_periodic_parent() {
    let parent = Job {
        periodic: Some(Box::new(PeriodicConfig::default())),
        ..job(&["g"])
    };
    let child = |id: &str, status: &str| Job {
        id: id.into(),
        parent_id: "web".into(),
        status: status.into(),
        ..job(&["g"])
    };
    let mut store = store_with(parent, vec![], vec![]);
    let mut txn = store.txn(2).unwrap();
    for (id, status) in [
        ("c1", "pending"),
        ("c2", "running"),
        ("c3", "dead"),
        ("c4", "dead"),
    ] {
        txn.upsert_job(child(id, status));
    }
    txn.commit();
    let s = store.reader().snapshot();
    let summary = job_summary(&s, s.job("default", "web").unwrap(), 3);
    assert_eq!(
        summary.children.as_deref(),
        Some(&JobChildrenSummary {
            pending: 1,
            running: 1,
            dead: 2,
        })
    );
    assert_eq!(job_status(&s, s.job("default", "web").unwrap()), "running");
}

// req: STS-2 (job status: pending, running, dead)
#[test]
fn status_follows_allocations_and_evaluations() {
    let status = |allocs: Vec<Allocation>, evals: Vec<Evaluation>, j: Job| {
        let store = store_with(j, allocs, evals);
        let s = store.reader().snapshot();
        job_status(&s, s.job("default", "web").unwrap())
    };
    assert_eq!(status(vec![], vec![], job(&["g"])), "pending");
    assert_eq!(
        status(vec![], vec![eval("e", "pending", 1, &[])], job(&["g"])),
        "pending"
    );
    assert_eq!(
        status(vec![alloc("a", "g", "pending")], vec![], job(&["g"])),
        "running"
    );
    assert_eq!(
        status(vec![alloc("a", "g", "running")], vec![], job(&["g"])),
        "running"
    );
    assert_eq!(
        status(vec![alloc("a", "g", "complete")], vec![], job(&["g"])),
        "dead"
    );
    assert_eq!(
        status(
            vec![alloc("a", "g", "complete")],
            vec![eval("e", "blocked", 1, &[])],
            job(&["g"])
        ),
        "pending"
    );
    assert_eq!(
        status(
            vec![alloc("a", "g", "failed")],
            vec![eval("e", "pending", 1, &[])],
            job(&["g"])
        ),
        "pending"
    );
    let stopped = Job {
        stop: true,
        ..job(&["g"])
    };
    assert_eq!(
        status(vec![alloc("a", "g", "running")], vec![], stopped),
        "dead"
    );
}

// req: STS-2 (a commit refreshes the summary and status of the jobs it
// touches)
#[test]
fn a_plan_commit_updates_the_summary() {
    let mut store = store_with(job(&["g"]), vec![], vec![]);
    let placed = Allocation {
        create_index: 0,
        ..alloc("a1", "g", "pending")
    };
    let result = PlanResult {
        committed: PlanRequest {
            upsert: IndexMap::from([("n1".to_string(), vec![placed])]),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut txn = store.txn(5).unwrap();
    let applied = apply(
        &mut txn,
        Write::Plan(PlanQueue::default().ticket(), result),
        0,
    )
    .unwrap();
    txn.commit();
    let s = store.reader().snapshot();
    let summary = s.job_summary("default", "web").unwrap();
    assert_eq!((group(summary, "g").starting, summary.modify_index), (1, 5));
    let j = s.job("default", "web").unwrap();
    assert_eq!((j.status.as_str(), j.modify_index), ("running", 5));
    assert_eq!(
        applied.jobs.len(),
        1,
        "a job whose status changed is reported"
    );
    // Refreshing again changes nothing: the job keeps its index.
    let mut txn = store.txn(6).unwrap();
    assert!(refresh(&mut txn, "default", "web").is_none());
    txn.commit();
    let s = store.reader().snapshot();
    assert_eq!(s.job("default", "web").unwrap().modify_index, 5);
    assert_eq!(
        s.job_summary("default", "web").unwrap().modify_index,
        5,
        "the summary too"
    );
    let mut txn = store.txn(7).unwrap();
    assert!(
        refresh(&mut txn, "default", "gone").is_none(),
        "no job, nothing to refresh"
    );
    txn.commit();
}

mod drift {
    use super::*;
    use proptest::prelude::*;

    const CLIENT: [&str; 6] = [
        "pending", "running", "complete", "failed", "lost", "unknown",
    ];

    proptest! {
        // req: STS-2 (after any sequence of commits the stored summary is
        // the one computed from scratch)
        #[test]
        fn the_stored_summary_never_drifts(
            writes in proptest::collection::vec(
                proptest::collection::vec((0..6_usize, 0..2_usize, 0..6_usize), 1..4),
                1..12,
            )
        ) {
            let mut store = store_with(job(&["g", "h"]), vec![], vec![]);
            for (i, batch) in writes.iter().enumerate() {
                let allocs: Vec<Allocation> = batch
                    .iter()
                    .map(|(id, g, c)| Allocation {
                        create_index: 0,
                        ..alloc(&format!("a{id}"), ["g", "h"][*g], CLIENT[*c])
                    })
                    .collect();
                let result = PlanResult {
                    committed: PlanRequest {
                        upsert: IndexMap::from([("n1".to_string(), allocs)]),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                let mut txn = store.txn(2 + i as u64).unwrap();
                apply(&mut txn, Write::Plan(PlanQueue::default().ticket(), result), 0).unwrap();
                txn.commit();
            }
            let s = store.reader().snapshot();
            let stored = s.job_summary("default", "web").unwrap();
            let fresh = job_summary(&s, s.job("default", "web").unwrap(), stored.modify_index);
            prop_assert_eq!(stored.as_ref(), &fresh);
            prop_assert_eq!(stored.create_index, 2);
        }

        // req: STS-2 (after any sequence of writes, launches, stops,
        // purges, allocation stops and GC included, every job's stored
        // summary and status are the ones computed from scratch, a periodic
        // parent's Children too)
        #[test]
        fn no_summary_drifts_under_any_write(
            ops in proptest::collection::vec((0..6_usize, 0..3_usize, 0..6_usize), 1..16)
        ) {
            let parent = Job {
                id: "cron".into(),
                periodic: Some(Box::new(PeriodicConfig::default())),
                status: "running".into(),
                ..job(&["g"])
            };
            let mut store = store_with(job(&["g", "h"]), vec![], vec![]);
            let mut txn = store.txn(2).unwrap();
            txn.upsert_job(parent.clone());
            txn.commit();
            for (i, (op, n, c)) in ops.iter().copied().enumerate() {
                let s = store.reader().snapshot();
                let child = format!("cron/c{n}");
                let write = match op {
                    // An allocation of web, or of a child.
                    0 | 1 => {
                        let job_id = if op == 0 { "web".to_string() } else { child.clone() };
                        if s.job("default", &job_id).is_none() {
                            continue;
                        }
                        let a = Allocation {
                            id: format!("{job_id}-a{c}"),
                            job_id,
                            create_index: 0,
                            ..alloc("", "g", CLIENT[c])
                        };
                        Write::Plan(
                            PlanQueue::default().ticket(),
                            PlanResult {
                                committed: PlanRequest {
                                    upsert: IndexMap::from([("n1".to_string(), vec![a])]),
                                    ..Default::default()
                                },
                                ..Default::default()
                            },
                        )
                    }
                    2 => Write::Launches(vec![(
                        Launch {
                            child: std::sync::Arc::new(Job {
                                id: child,
                                parent_id: "cron".into(),
                                periodic: None,
                                ..parent.clone()
                            }),
                            launch_time: jiff::Timestamp::UNIX_EPOCH,
                            forced: false,
                        },
                        format!("ev{i}"),
                    )]),
                    3 => {
                        if s.job("default", &child).is_none() {
                            continue;
                        }
                        Write::Deregister {
                            namespace: "default".into(),
                            job_id: child,
                            purge: c % 2 == 0,
                            eval_id: format!("ev{i}"),
                        }
                    }
                    4 => match s.allocs().nth(c) {
                        Some(a) => Write::StopAlloc {
                            alloc_id: a.id.clone(),
                            eval_id: format!("ev{i}"),
                        },
                        None => continue,
                    },
                    _ => Write::Gc(GcPlan {
                        allocs: s
                            .allocs()
                            .take(n)
                            .map(|a| Target { id: a.id.clone(), modify_index: a.modify_index })
                            .collect(),
                        evals: s
                            .evals()
                            .take(c)
                            .map(|e| Target { id: e.id.clone(), modify_index: e.modify_index })
                            .collect(),
                        ..Default::default()
                    }),
                };
                let mut txn = store.txn(3 + i as u64).unwrap();
                apply(&mut txn, write, 0).unwrap();
                txn.commit();
            }
            let s = store.reader().snapshot();
            for j in s.jobs() {
                prop_assert_eq!(j.status.as_str(), job_status(&s, j), "{}", j.id);
                if let Some(stored) = s.job_summary(&j.namespace, &j.id) {
                    let fresh = job_summary(&s, j, stored.modify_index);
                    prop_assert_eq!(stored.as_ref(), &fresh, "{}", j.id);
                }
            }
        }
    }
}
