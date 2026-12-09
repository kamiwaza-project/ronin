//! `job plan`: what the scheduler would do with a job, without writing
//! (SCH-006; scheduler plan Q32, Q33).
//!
//! The submitted job (canonicalized as registration would store it) is
//! scheduled as the next version of the stored job when it differs from
//! it in anything but the fields registration sets itself (`Version`, the
//! indexes, `Status`, `StatusDescription`, `Stable`, `SubmitTime`), as the
//! stored version when it does not, and as version 0 when there is none.
//! The response carries the plan's `DesiredTGUpdates`, the failed
//! placements and the stored job's `JobModifyIndex`; the `Diff` is not
//! built yet (plan Q32).

use rsmad_core::Rng;
use rsmad_scheduler::generic::Unsupported;
use rsmad_state::State;
use rsmad_structs::{Evaluation, Job, JobPlanResponse};

use crate::leader::EVAL_PENDING;
use crate::scheduler::run_scheduler;

/// Plans `job` against `state` for the servers of `region` at `now`.
///
/// # Errors
/// [`Unsupported`] when no scheduler runs the job's type.
pub fn plan_job(
    state: &State,
    job: &Job,
    region: &str,
    now: i64,
    rng: &dyn Rng,
) -> Result<JobPlanResponse, Unsupported> {
    let stored = state.job(&job.namespace, &job.id);
    let mut planned = job.clone();
    planned.version = match stored {
        None => 0,
        Some(s) if registered(s) == registered(job) => s.version,
        Some(s) => s.version + 1,
    };
    let eval = Evaluation {
        namespace: job.namespace.clone(),
        job_id: job.id.clone(),
        r#type: job.r#type.clone(),
        priority: job.priority,
        status: EVAL_PENDING.to_owned(),
        annotate_plan: true,
        ..Default::default()
    };
    let (plan, outcome) = run_scheduler(state, region, &eval, Some(&planned), now, rng)?;
    Ok(JobPlanResponse {
        annotations: plan.annotations.map(Box::new),
        failed_tg_allocs: (!outcome.failed_tg_allocs.is_empty()).then(|| {
            outcome
                .failed_tg_allocs
                .into_iter()
                .map(|(g, m)| (g, Some(m)))
                .collect()
        }),
        index: state.index(),
        job_modify_index: stored.map_or(0, |s| s.job_modify_index),
        ..JobPlanResponse::default()
    })
}

/// `job` without the fields registration sets itself.
fn registered(job: &Job) -> Job {
    Job {
        version: 0,
        create_index: 0,
        modify_index: 0,
        job_modify_index: 0,
        status: String::new(),
        status_description: String::new(),
        stable: false,
        submit_time: 0,
        ..job.clone()
    }
}
