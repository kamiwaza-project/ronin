//! Job summaries and job status kept on commit (jobs HTTP API plan Q29,
//! Q30, Task 19; Q119, Task 94).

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
    Allocation, Deployment, Evaluation, Job, JobChildrenSummary, PeriodicConfig, TaskGroup,
    TaskGroupSummary,
};
use serde_json::Value;

#[path = "support/stack.rs"]
mod stack;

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

// req: STS-2 (queued skips the newer evaluations without queued counts:
// recorded `system.json`, step `gcj-queued`, a batch job that cannot be
// placed shows `Queued: 1` after its blocked evaluation is written)
#[test]
fn queued_skips_evaluations_without_queued_counts() {
    let store = store_with(
        job(&["g"]),
        vec![],
        vec![
            eval("done", "complete", 1, &[("g", 1)]),
            Evaluation {
                queued_allocations: None,
                ..eval("blocked", "blocked", 2, &[])
            },
            eval("pending", "pending", 3, &[]),
        ],
    );
    let s = store.reader().snapshot();
    let summary = job_summary(&s, s.job("default", "web").unwrap(), 4);
    assert_eq!(group(&summary, "g").queued, 1);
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

/// `web`'s deployment `d` with `status`.
fn deployment(status: &str) -> Deployment {
    Deployment {
        id: "d".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        status: status.into(),
        ..Default::default()
    }
}

/// The status of `web` with a blocked evaluation and its deployment at
/// `status`.
fn blocked_with(status: &str) -> &'static str {
    let mut store = store_with(job(&["g"]), vec![], vec![eval("b", "blocked", 1, &[])]);
    let mut txn = store.txn(2).unwrap();
    txn.upsert_deployment(deployment(status));
    txn.commit();
    let s = store.reader().snapshot();
    job_status(&s, s.job("default", "web").unwrap())
}

/// The `Job` events in `frame`, as `(Type, Status)`.
fn job_events(frame: &Value) -> Vec<(String, String)> {
    stack::events(frame)
        .into_iter()
        .filter(|(topic, ..)| *topic == "Job")
        .map(|(_, kind, p)| (kind.to_owned(), p["Status"].as_str().unwrap().to_owned()))
        .collect()
}

/// The frame at `index` in `frames`.
fn at(frames: &[Value], index: u64) -> &Value {
    frames
        .iter()
        .find(|f| f["Index"] == index)
        .unwrap_or_else(|| panic!("no frame {index}: {frames:#?}"))
}

/// Whether `frames` hold evaluation `id` with `status`.
fn has_eval(frames: &[Value], id: &str, status: &str) -> bool {
    frames
        .iter()
        .flat_map(stack::events)
        .any(|(topic, _, p)| topic == "Evaluation" && p["ID"] == id && p["Status"] == status)
}

// req: STS-2 (a job that cannot be placed but whose deployment runs is
// `running` from its evaluation's completion, whose write carries the
// `Job` event; plan Q119, recorded `events.json` indexes 3 to 5)
#[tokio::test]
async fn blocked_with_a_running_deployment_is_running() {
    let mut s = stack::start(|sink| sink).await;
    let reg = s.register("e-reg").await;
    let frames = s.frames_until(|f| has_eval(f, "e-reg", "complete")).await;
    assert_eq!(
        job_events(at(&frames, reg)),
        [("JobRegistered".to_owned(), "pending".to_owned())]
    );
    // The blocked evaluation (3) and the plan with the deployment (4)
    // leave the job as it was.
    assert!(job_events(at(&frames, reg + 1)).is_empty(), "{frames:#?}");
    assert!(job_events(at(&frames, reg + 2)).is_empty(), "{frames:#?}");
    assert_eq!(
        job_events(at(&frames, reg + 3)),
        [("EvaluationUpdated".to_owned(), "running".to_owned())]
    );
    let state = s.state();
    let cf = state.job("default", "cf").unwrap();
    assert_eq!((cf.status.as_str(), cf.modify_index), ("running", reg + 3));
    assert_eq!(s.evals_with("blocked").len(), 1);
    s.stop().await;
}

// req: STS-2 (a batch child without a deployment stays `pending` while
// its evaluation is blocked: no `Job` event at its completion; plan Q119,
// recorded `events.json` indexes 15 and 19)
#[tokio::test]
async fn blocked_without_a_deployment_is_pending() {
    use ronin_server::commit::Write;
    use ronin_server::dispatch::DispatchRequest;
    use ronin_server::log::Log;
    use ronin_structs::ParameterizedJobConfig;
    let mut s = stack::start(|sink| sink).await;
    let mut parent = stack::cf();
    parent.id = "pj".into();
    parent.name = "pj".into();
    parent.r#type = "batch".into();
    parent.parameterized_job = Some(Box::new(ParameterizedJobConfig {
        payload: "optional".into(),
        ..Default::default()
    }));
    for g in parent.task_groups.iter_mut().flatten() {
        g.update = None;
    }
    let write = Write::Register {
        job: Box::new(parent),
        eval_id: None,
        submission: ronin_server::commit::Submission::Carried,
    };
    s.log.write(write).await.unwrap();
    let dispatch = Write::Dispatch {
        namespace: "default".into(),
        parent_id: "pj".into(),
        request: DispatchRequest::default(),
        now_unix: 1,
        suffix: "x".into(),
        eval_id: "e-child".into(),
    };
    let (index, _) = s.log.write(dispatch).await.unwrap();
    let frames = s.frames_until(|f| has_eval(f, "e-child", "complete")).await;
    let state = s.state();
    let child = state
        .jobs()
        .find(|j| j.parent_id == "pj")
        .unwrap()
        .as_ref()
        .clone();
    assert_eq!(child.status, "pending");
    assert_eq!(child.modify_index, index, "never rewritten");
    let blocked = state.eval("e-child").unwrap().blocked_eval.clone();
    assert_eq!(state.eval(&blocked).unwrap().status, "blocked");
    assert!(
        state
            .deployments_by_job("default", &child.id)
            .next()
            .is_none()
    );
    let completion = frames
        .iter()
        .find(|f| has_eval(std::slice::from_ref(f), "e-child", "complete"))
        .unwrap();
    assert!(job_events(completion).is_empty(), "{completion:#}");
    s.stop().await;
}

// req: STS-2 (a paused deployment is active: its blocked job stays
// `running`; plan Q119, provisional)
#[test]
fn a_paused_deployment_keeps_running() {
    assert_eq!(blocked_with("running"), "running");
    assert_eq!(blocked_with("paused"), "running");
    assert_eq!(blocked_with("pending"), "running");
}

// req: STS-2 (a deployment that ended does not keep a blocked job
// `running`; plan Q119)
#[test]
fn a_terminal_deployment_does_not_count() {
    assert_eq!(blocked_with("failed"), "pending");
    assert_eq!(blocked_with("cancelled"), "pending");
    assert_eq!(blocked_with("successful"), "pending");
}

// req: STS-2 (a job that had a deployment has run: without allocations
// and with nothing waiting it is `dead` (recorded `backlog` `fd-dead`,
// the failed deployment's job); one that never had a deployment or an
// allocation stays `pending` (recorded `backlog` `jobs`: `sb`, whose
// stop's completion at 44 turned it `dead`); plan Q134)
#[test]
fn a_job_that_had_a_deployment_has_run() {
    let status = |deployed: Option<&str>, evals: Vec<Evaluation>| {
        let mut store = store_with(job(&["g"]), vec![], evals);
        if let Some(d) = deployed {
            let mut txn = store.txn(2).unwrap();
            txn.upsert_deployment(deployment(d));
            txn.commit();
        }
        let s = store.reader().snapshot();
        job_status(&s, s.job("default", "web").unwrap())
    };
    for ended in ["complete", "canceled", "failed"] {
        let evals = || vec![eval("e", ended, 1, &[])];
        assert_eq!(status(Some("failed"), evals()), "dead", "{ended}");
        assert_eq!(status(Some("successful"), evals()), "dead", "{ended}");
        assert_eq!(status(None, evals()), "pending", "{ended}");
    }
    assert_eq!(
        status(Some("failed"), vec![eval("b", "blocked", 1, &[])]),
        "pending"
    );
}

// req: STS-2 (a stopped system job is `dead` at once, without waiting
// for its `job-deregister` evaluation or its live allocations: recorded
// `backlog` `jobs`, `sy` dead at its stop's index 41, and observed on the
// 2.0.7 reference with a running allocation (docs/protocol/http-api.md,
// Backlog); a sysbatch or service job waits, `sb` dead at 44; plan Q137)
#[test]
fn a_stopped_system_job_is_dead_at_once() {
    for (kind, want) in [
        ("system", "dead"),
        ("sysbatch", "pending"),
        ("service", "pending"),
    ] {
        for allocs in [vec![], vec![alloc("a", "g", "running")]] {
            let live = !allocs.is_empty();
            let stopped = Job {
                stop: true,
                r#type: kind.into(),
                status: if live { "running" } else { "pending" }.into(),
                ..job(&["g"])
            };
            let stop = Evaluation {
                triggered_by: "job-deregister".into(),
                ..eval("s", "pending", 1, &[])
            };
            let store = store_with(stopped, allocs, vec![stop]);
            let s = store.reader().snapshot();
            let want = if live && kind != "system" {
                "running"
            } else {
                want
            };
            assert_eq!(
                job_status(&s, s.job("default", "web").unwrap()),
                want,
                "{kind}, live allocation: {live}"
            );
        }
    }
}

// req: STS-4 (so the namespace and node pool of a stopped system job
// whose allocation still runs can be deleted: the job is `dead`; plan
// Q137, provisional: the deletes themselves were not probed)
#[test]
fn a_stopped_system_jobs_namespace_and_pool_can_be_deleted() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_namespace(ronin_structs::Namespace {
        name: "ns2".into(),
        ..Default::default()
    });
    txn.upsert_node_pool(ronin_structs::NodePool {
        name: "p2".into(),
        ..Default::default()
    });
    txn.upsert_job(Job {
        namespace: "ns2".into(),
        node_pool: "p2".into(),
        r#type: "system".into(),
        status: "running".into(),
        ..job(&["g"])
    });
    txn.upsert_alloc(Allocation {
        namespace: "ns2".into(),
        ..alloc("a", "g", "running")
    });
    txn.commit();
    let mut txn = store.txn(2).unwrap();
    let stop = Write::Deregister {
        namespace: "ns2".into(),
        job_id: "web".into(),
        purge: false,
        eval_id: "stop".into(),
    };
    apply(&mut txn, stop, 0).unwrap();
    for w in [
        Write::DeleteNamespace {
            name: "ns2".into(),
            region: "global".into(),
        },
        Write::DeleteNodePool {
            name: "p2".into(),
            region: "global".into(),
        },
    ] {
        apply(&mut txn, w, 0).unwrap();
    }
    txn.commit();
    let s = store.reader().snapshot();
    assert!(s.namespace("ns2").is_none() && s.node_pool("p2").is_none());
}

// req: STS-2 (a stopped job keeps its status while its `job-deregister`
// evaluation is pending, and is `dead` at its completion; plan Q119,
// recorded `events.json` indexes 28 to 30)
#[tokio::test]
async fn a_stop_keeps_the_status_until_its_evaluation_ends() {
    let mut s = stack::start(|sink| sink).await;
    s.register("e-reg").await;
    s.settle().await;
    assert_eq!(s.state().job("default", "cf").unwrap().status, "running");
    let stop = s.deregister("e-stop", false).await;
    let frames = s.frames_until(|f| has_eval(f, "e-stop", "complete")).await;
    let deregistered = stack::events(at(&frames, stop))
        .into_iter()
        .find(|(topic, ..)| *topic == "Job")
        .unwrap()
        .2
        .clone();
    assert_eq!(
        (&deregistered["Stop"], &deregistered["Status"]),
        (&Value::Bool(true), &Value::from("running"))
    );
    let completion = frames
        .iter()
        .find(|f| has_eval(std::slice::from_ref(f), "e-stop", "complete"))
        .unwrap();
    let done = completion["Index"].as_u64().unwrap();
    for f in frames.iter().filter(|f| {
        let i = f["Index"].as_u64().unwrap();
        i > stop && i < done
    }) {
        assert!(job_events(f).is_empty(), "{f:#}");
    }
    assert_eq!(
        job_events(completion),
        [("EvaluationUpdated".to_owned(), "dead".to_owned())]
    );
    assert_eq!(s.state().job("default", "cf").unwrap().status, "dead");
    s.stop().await;
}

// req: STS-2 (a stop whose evaluation fails does not keep the job
// `running`: it is `dead`; plan Q119)
#[test]
fn a_stop_whose_evaluation_fails_is_dead() {
    let running = Job {
        status: "running".into(),
        ..job(&["g"])
    };
    let mut store = store_with(running, vec![], vec![eval("b", "blocked", 1, &[])]);
    let mut txn = store.txn(2).unwrap();
    txn.upsert_deployment(deployment("running"));
    txn.commit();
    let mut txn = store.txn(3).unwrap();
    let write = Write::Deregister {
        namespace: "default".into(),
        job_id: "web".into(),
        purge: false,
        eval_id: "stop".into(),
    };
    let applied = apply(&mut txn, write, 0).unwrap();
    txn.commit();
    let s = store.reader().snapshot();
    let j = s.job("default", "web").unwrap();
    assert_eq!((j.stop, j.status.as_str()), (true, "running"));
    assert_eq!(applied.jobs[0].status, "running", "as written");
    let stop = s.eval("stop").unwrap().clone();
    let mut txn = store.txn(4).unwrap();
    let applied = apply(&mut txn, Write::Failed(vec![stop]), 0).unwrap();
    txn.commit();
    let s = store.reader().snapshot();
    let j = s.job("default", "web").unwrap();
    assert_eq!((j.status.as_str(), j.modify_index), ("dead", 4));
    assert_eq!(applied.jobs.len(), 1, "reported");
}

// req: STS-2 (only a pending `job-deregister` evaluation keeps a stopped
// job's status, and only a `pending` or `running` one; plan Q119)
#[test]
fn only_a_pending_deregister_keeps_a_stopped_status() {
    let status = |was: &str, trigger: &str, eval_status: &str| {
        let stopped = Job {
            stop: true,
            status: was.into(),
            ..job(&["g"])
        };
        let e = Evaluation {
            triggered_by: trigger.into(),
            ..eval("e", eval_status, 1, &[])
        };
        let store = store_with(stopped, vec![alloc("a", "g", "running")], vec![e]);
        let s = store.reader().snapshot();
        job_status(&s, s.job("default", "web").unwrap())
    };
    assert_eq!(status("running", "job-deregister", "pending"), "running");
    assert_eq!(status("pending", "job-deregister", "pending"), "pending");
    assert_eq!(status("dead", "job-deregister", "pending"), "dead");
    assert_eq!(status("", "job-deregister", "pending"), "dead");
    assert_eq!(status("running", "job-deregister", "blocked"), "dead");
    assert_eq!(status("running", "job-deregister", "complete"), "dead");
    assert_eq!(status("running", "job-register", "pending"), "dead");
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

// req: STS-2 (a dispatched child with its parent's block is no parent: it is
// pending with a blocked evaluation, recorded `events.json` index 19, Q120)
#[test]
fn a_dispatched_child_is_not_a_parent() {
    let block = Some(Box::new(ronin_structs::ParameterizedJobConfig::default()));
    let child = Job {
        id: "web".into(),
        parent_id: "param".into(),
        dispatched: true,
        parameterized_job: block.clone(),
        ..job(&["g"])
    };
    let store = store_with(child, vec![], vec![eval("b", "blocked", 1, &[])]);
    let s = store.reader().snapshot();
    assert_eq!(job_status(&s, s.job("default", "web").unwrap()), "pending");
    let parent = Job {
        parameterized_job: block,
        ..job(&["g"])
    };
    let store = store_with(parent, vec![], vec![]);
    let s = store.reader().snapshot();
    assert_eq!(job_status(&s, s.job("default", "web").unwrap()), "running");
}
