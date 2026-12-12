//! Job summaries and job status, kept on every commit (STS-2; jobs HTTP
//! API plan Q29, Q30).
//!
//! **Provisional** (no protocol doc describes them; the recordings show
//! one job with one running allocation):
//!
//! - a group's allocations are counted by client status: `pending` as
//!   `Starting`, then `Running`, `Complete`, `Failed`, `Lost`, `Unknown`;
//!   `Queued` is the group's `QueuedAllocations` in the job's newest
//!   evaluation. `Children` counts the jobs whose parent this is, by
//!   status, and is always present (zeros), as recorded;
//! - a job is `dead` when stopped; `running` when it is a periodic or
//!   parameterized parent or has a non-terminal allocation; `pending`
//!   while an evaluation is pending or blocked or nothing ran yet; `dead`
//!   once all its allocations are terminal, and still `dead` (or, from
//!   `running`, now `dead`) once they are collected. The job's current
//!   version carries its status.

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_scheduler::alloc::CLIENT_TERMINAL;
use ronin_state::{State, Txn};
use ronin_structs::{Job, JobChildrenSummary, JobSummary, TaskGroupSummary};

use crate::leader::{EVAL_BLOCKED, EVAL_PENDING};

/// Job status: waiting to run.
pub const JOB_PENDING: &str = "pending";
/// Job status: running.
pub const JOB_RUNNING: &str = "running";
/// Job status: done or stopped.
pub const JOB_DEAD: &str = "dead";

/// The summary of `job` in `state`, as written at `index`.
#[must_use]
pub fn job_summary(state: &State, job: &Job, index: u64) -> JobSummary {
    let mut groups: IndexMap<String, TaskGroupSummary> = job
        .task_groups
        .iter()
        .flatten()
        .map(|g| (g.name.clone(), TaskGroupSummary::default()))
        .collect();
    for a in state.allocs_by_job(&job.namespace, &job.id) {
        let Some(g) = groups.get_mut(&a.task_group) else {
            continue;
        };
        match a.client_status.as_str() {
            "pending" => g.starting += 1,
            "running" => g.running += 1,
            "complete" => g.complete += 1,
            "failed" => g.failed += 1,
            "lost" => g.lost += 1,
            "unknown" => g.unknown += 1,
            _ => {}
        }
    }
    let newest = state
        .evals_by_job(&job.namespace, &job.id)
        .max_by_key(|e| e.create_index);
    for (name, queued) in newest
        .and_then(|e| e.queued_allocations.as_ref())
        .into_iter()
        .flatten()
    {
        if let Some(g) = groups.get_mut(name) {
            g.queued = *queued;
        }
    }
    let mut children = JobChildrenSummary::default();
    for child in state.children(&job.namespace, &job.id) {
        match child.status.as_str() {
            JOB_RUNNING => children.running += 1,
            JOB_DEAD => children.dead += 1,
            _ => children.pending += 1,
        }
    }
    let create_index = state
        .job_summary(&job.namespace, &job.id)
        .map_or(index, |s| s.create_index);
    JobSummary {
        job_id: job.id.clone(),
        namespace: job.namespace.clone(),
        summary: Some(groups),
        children: Some(Box::new(children)),
        create_index,
        modify_index: index,
    }
}

/// The status of `job` in `state` (module docs).
#[must_use]
pub fn job_status(state: &State, job: &Job) -> &'static str {
    if job.stop {
        return JOB_DEAD;
    }
    if job.periodic.is_some() || job.parameterized_job.is_some() {
        return JOB_RUNNING;
    }
    let allocs: Vec<_> = state.allocs_by_job(&job.namespace, &job.id).collect();
    if allocs
        .iter()
        .any(|a| !CLIENT_TERMINAL.contains(&a.client_status.as_str()))
    {
        return JOB_RUNNING;
    }
    let waiting = state
        .evals_by_job(&job.namespace, &job.id)
        .any(|e| e.status == EVAL_PENDING || e.status == EVAL_BLOCKED);
    // Without allocations, a job that ran (its allocations collected)
    // stays dead; one that never ran is pending.
    let ran = !allocs.is_empty() || job.status == JOB_RUNNING || job.status == JOB_DEAD;
    if waiting || !ran {
        JOB_PENDING
    } else {
        JOB_DEAD
    }
}

/// Writes the summary of the job `namespace`/`id` if it changed, and its
/// status if that changed; returns the job when its status changed (it is
/// then reported). Nothing when the job is gone.
pub fn refresh(txn: &mut Txn<'_>, namespace: &str, id: &str) -> Option<Arc<Job>> {
    let index = txn.index();
    let job = txn.state().job(namespace, id)?.as_ref().clone();
    let summary = job_summary(txn.state(), &job, index);
    let changed = txn.state().job_summary(namespace, id).is_none_or(|old| {
        JobSummary {
            modify_index: index,
            ..old.as_ref().clone()
        } != summary
    });
    if changed {
        txn.upsert_job_summary(summary);
    }
    let status = job_status(txn.state(), &job);
    (job.status != status).then(|| {
        let job = Arc::new(Job {
            status: status.to_owned(),
            modify_index: index,
            ..job
        });
        txn.upsert_job(Arc::clone(&job));
        // Its current version carries the status too (the recorded
        // versions show it).
        if let Some(v) = txn.state().job_version(namespace, id, job.version) {
            let v = Job {
                status: job.status.clone(),
                modify_index: index,
                ..v.as_ref().clone()
            };
            txn.upsert_job_version(v);
        }
        job
    })
}
