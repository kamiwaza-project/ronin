//! What a scheduler run writes back about its evaluation (scheduler plan
//! Q34, Q35).
//!
//! The evaluation is updated with its status, `FailedTGAllocs` (null when
//! none failed) and `QueuedAllocations`. Failed placements create a blocked
//! evaluation, as in the evaluations API sample: status `blocked`,
//! triggered by `queued-allocs`, "created to place remaining allocations",
//! with `PreviousEval` pointing back and the original's `BlockedEval`
//! pointing forward, carrying the class eligibility. Each follow-up time
//! creates a `pending` evaluation with `WaitUntil` and `PreviousEval`.
//!
//! The follow-ups' `TriggeredBy` strings are not documented; they are
//! provisional and kept in the constants below (plan Q34).

use rsmad_core::IdGen;
use rsmad_scheduler::plan::Outcome;
use rsmad_structs::Evaluation;
use rsmad_structs::go::GoTime;

use crate::leader::{EVAL_BLOCKED, EVAL_PENDING};

/// Triggered by: allocations the scheduler could not place (docs).
pub const TRIGGER_QUEUED_ALLOCS: &str = "queued-allocs";
/// Triggered by: a delayed reschedule (provisional, plan Q34).
pub const TRIGGER_RESCHEDULE_LATER: &str = "alloc-failure";
/// Triggered by: the next batch of a system job's update (provisional,
/// plan Q34).
pub const TRIGGER_ROLLING_UPDATE: &str = "rolling-update";
/// Status description of a blocked evaluation (docs).
pub const DESC_BLOCKED: &str = "created to place remaining allocations";

const NANOS: i64 = 1_000_000_000;

/// The evaluation writes of one run.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EvalWrites {
    /// The evaluation, with its outcome.
    pub update: Evaluation,
    /// The blocked evaluation, then the follow-ups.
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

/// The writes for `eval` of a `job_type` job after a run with `outcome`;
/// `followups` from [`followup_ids`].
#[must_use]
pub fn eval_writes(
    eval: &Evaluation,
    job_type: &str,
    outcome: &Outcome,
    followups: &[(String, Vec<String>)],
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
    update.modify_time = now;
    let child = |status: &str, triggered_by: &str| Evaluation {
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
    };
    let mut create = Vec::new();
    if let Some(b) = &outcome.blocked {
        let blocked = Evaluation {
            id: ids.generate().to_string(),
            status_description: DESC_BLOCKED.to_owned(),
            class_eligibility: Some(b.class_eligibility.clone()),
            escaped_computed_class: b.escaped_computed_class,
            ..child(EVAL_BLOCKED, TRIGGER_QUEUED_ALLOCS)
        };
        update.blocked_eval.clone_from(&blocked.id);
        create.push(blocked);
    }
    let trigger = if matches!(job_type, "system" | "sysbatch") {
        TRIGGER_ROLLING_UPDATE
    } else {
        TRIGGER_RESCHEDULE_LATER
    };
    for ((id, _), f) in followups.iter().zip(&outcome.followups) {
        create.push(Evaluation {
            id: id.clone(),
            wait_until: GoTime::from_unix(
                f.at.div_euclid(NANOS),
                u32::try_from(f.at.rem_euclid(NANOS)).unwrap_or(0),
            ),
            ..child(EVAL_PENDING, trigger)
        });
    }
    EvalWrites { update, create }
}
