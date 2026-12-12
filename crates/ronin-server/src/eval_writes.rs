//! What a scheduler run writes back about its evaluation (scheduler plan
//! Q34, Q35).
//!
//! The evaluation is updated with its status, `FailedTGAllocs` (null when
//! none failed) and `QueuedAllocations`. Failed placements create a blocked
//! evaluation, as in the evaluations API sample: status `blocked`,
//! triggered by `queued-allocs`, "created to place remaining allocations",
//! with `PreviousEval` pointing back and the original's `BlockedEval`
//! pointing forward, carrying the class eligibility; both carry the
//! snapshot index the run planned on, so the blocked evaluation is
//! released only by changes after it. Each follow-up time creates a
//! `pending` evaluation with `WaitUntil` and `PreviousEval`; these are
//! committed with the plan whose allocations point to them
//! ([`followup_evals`]), so a lost evaluation write cannot orphan them.
//!
//! Each job whose allocations a plan preempts gets one `pending`
//! evaluation, committed with the plan ([`preemption_evals`]).
//!
//! The follow-ups' `TriggeredBy` strings are not documented; they are
//! provisional and kept in the constants below (plan Q34).

use ronin_core::IdGen;
use ronin_scheduler::plan::{Outcome, Plan};
use ronin_state::State;
use ronin_structs::Evaluation;
use ronin_structs::go::GoTime;

use crate::leader::{EVAL_BLOCKED, EVAL_PENDING};

/// Triggered by: allocations the scheduler could not place (docs).
pub const TRIGGER_QUEUED_ALLOCS: &str = "queued-allocs";
/// Triggered by: a delayed reschedule (provisional, plan Q34).
pub const TRIGGER_RESCHEDULE_LATER: &str = "alloc-failure";
/// Triggered by: the next batch of a system job's update (provisional,
/// plan Q34).
pub const TRIGGER_ROLLING_UPDATE: &str = "rolling-update";
/// Triggered by: allocations evicted by preemption (provisional, plan
/// Q50).
pub const TRIGGER_PREEMPTION: &str = "preemption";
/// Triggered by: a job registration, and a forced evaluation (recorded).
pub const TRIGGER_JOB_REGISTER: &str = "job-register";
/// Triggered by: a job's stop or purge (recorded).
pub const TRIGGER_JOB_DEREGISTER: &str = "job-deregister";
/// Triggered by: an allocation's stop (recorded).
pub const TRIGGER_ALLOC_STOP: &str = "alloc-stop";
/// Triggered by: a periodic job's launch (provisional, jobs HTTP API plan
/// Task 20).
pub const TRIGGER_PERIODIC_JOB: &str = "periodic-job";
/// Triggered by: a task group's scaling (provisional, jobs HTTP API plan
/// Q42).
pub const TRIGGER_JOB_SCALING: &str = "job-scaling";
/// Status description of a blocked evaluation (docs).
pub const DESC_BLOCKED: &str = "created to place remaining allocations";

const NANOS: i64 = 1_000_000_000;

/// The evaluation writes of one run.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EvalWrites {
    /// The evaluation, with its outcome.
    pub update: Evaluation,
    /// The blocked evaluation, if any.
    pub create: Vec<Evaluation>,
}

/// An ID for each follow-up of `outcome`, with the allocations that wait
/// on it; made before the plan, whose allocations point to them.
#[must_use]
pub fn followup_ids(outcome: &Outcome, ids: &dyn IdGen) -> Vec<(String, Vec<String>)> {
    outcome
        .followups
        .iter()
        .map(|f| (ids.generate().to_string(), f.alloc_ids.clone()))
        .collect()
}

/// The writes for `eval` after a run with `outcome` on the state at
/// `snapshot_index`: the evaluation's update and, when placements failed,
/// the blocked evaluation. Both carry `snapshot_index`, so the blocked
/// evaluation waits for capacity changes after it.
#[must_use]
pub fn eval_writes(
    eval: &Evaluation,
    outcome: &Outcome,
    snapshot_index: u64,
    ids: &dyn IdGen,
    now: i64,
) -> EvalWrites {
    let mut update = eval.clone();
    outcome.status.as_str().clone_into(&mut update.status);
    update
        .status_description
        .clone_from(&outcome.status_description);
    update.failed_tg_allocs = (!outcome.failed_tg_allocs.is_empty()).then(|| {
        outcome
            .failed_tg_allocs
            .iter()
            .map(|(g, m)| (g.clone(), Some(m.clone())))
            .collect()
    });
    update.queued_allocations = Some(outcome.queued.clone());
    update.snapshot_index = snapshot_index;
    update.modify_time = now;
    let mut create = Vec::new();
    if let Some(b) = &outcome.blocked {
        let blocked = Evaluation {
            id: ids.generate().to_string(),
            status_description: DESC_BLOCKED.to_owned(),
            class_eligibility: Some(b.class_eligibility.clone()),
            escaped_computed_class: b.escaped_computed_class,
            snapshot_index,
            ..child(eval, EVAL_BLOCKED, TRIGGER_QUEUED_ALLOCS, now)
        };
        update.blocked_eval.clone_from(&blocked.id);
        create.push(blocked);
    }
    EvalWrites { update, create }
}

/// The follow-up evaluations of `outcome` for `eval` of a `job_type` job,
/// with the IDs from [`followup_ids`]. They are committed with the plan
/// whose allocations point to them.
#[must_use]
pub fn followup_evals(
    eval: &Evaluation,
    job_type: &str,
    outcome: &Outcome,
    followups: &[(String, Vec<String>)],
    now: i64,
) -> Vec<Evaluation> {
    let trigger = if matches!(job_type, "system" | "sysbatch") {
        TRIGGER_ROLLING_UPDATE
    } else {
        TRIGGER_RESCHEDULE_LATER
    };
    followups
        .iter()
        .zip(&outcome.followups)
        .map(|((id, _), f)| Evaluation {
            id: id.clone(),
            wait_until: GoTime::from_unix(
                f.at.div_euclid(NANOS),
                u32::try_from(f.at.rem_euclid(NANOS)).unwrap_or(0),
            ),
            ..child(eval, EVAL_PENDING, trigger, now)
        })
        .collect()
}

/// One `pending` evaluation per job whose allocations `plan` preempts,
/// in the order first preempted, with the job's type and priority (plan
/// Q50). Victims or jobs `state` no longer has are skipped. They are
/// committed with the plan, so the victims' jobs place their
/// replacements when there is room.
#[must_use]
pub fn preemption_evals(plan: &Plan, state: &State, ids: &dyn IdGen, now: i64) -> Vec<Evaluation> {
    let mut seen: Vec<(&str, &str)> = Vec::new();
    let mut out = Vec::new();
    let victims = plan
        .place
        .iter()
        .flat_map(|p| &p.placement.preempted)
        .filter_map(|id| state.alloc(id));
    for v in victims {
        let key = (v.namespace.as_str(), v.job_id.as_str());
        if seen.contains(&key) {
            continue;
        }
        seen.push(key);
        let Some(job) = state.job(key.0, key.1) else {
            continue;
        };
        out.push(Evaluation {
            id: ids.generate().to_string(),
            namespace: job.namespace.clone(),
            job_id: job.id.clone(),
            r#type: job.r#type.clone(),
            priority: job.priority,
            job_modify_index: job.job_modify_index,
            status: EVAL_PENDING.to_owned(),
            triggered_by: TRIGGER_PREEMPTION.to_owned(),
            create_time: now,
            modify_time: now,
            ..Default::default()
        });
    }
    out
}

/// A new evaluation of `eval`'s job that follows it.
fn child(eval: &Evaluation, status: &str, triggered_by: &str, now: i64) -> Evaluation {
    Evaluation {
        namespace: eval.namespace.clone(),
        job_id: eval.job_id.clone(),
        r#type: eval.r#type.clone(),
        priority: eval.priority,
        job_modify_index: eval.job_modify_index,
        status: status.to_owned(),
        triggered_by: triggered_by.to_owned(),
        previous_eval: eval.id.clone(),
        create_time: now,
        modify_time: now,
        ..Default::default()
    }
}
