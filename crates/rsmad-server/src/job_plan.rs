//! `job plan`: what the scheduler would do with a job, without writing
//! (SCH-006; scheduler plan Q32, Q33).
//!
//! The submitted job (canonicalized as registration would store it) is
//! scheduled as the next version of the stored job when it differs from
//! it in anything but the fields registration sets itself (`Version`, the
//! indexes, `Status`, `StatusDescription`, `Stable`, `SubmitTime`), as the
//! stored version when it does not, and as version 0 when there is none.
//! The response carries the plan's `DesiredTGUpdates`, the failed
//! placements and the stored job's `JobModifyIndex`; when asked, the
//! `Diff` of the stored and the submitted job with each group's planned
//! `Updates` ([`job_diff`], plan Q32, Q55–Q60).

use rsmad_core::Rng;
use rsmad_scheduler::diff::job_diff;
use rsmad_scheduler::generic::Unsupported;
use rsmad_state::State;
use rsmad_structs::{Evaluation, Job, JobPlanResponse};

use crate::scheduler::run_scheduler;

/// Plans `job` against `state` for the servers of `region` at `now`; with
/// `diff`, the response carries the job diff.
///
/// # Errors
/// [`Unsupported`] when no scheduler runs the job's type.
pub fn plan_job(
    state: &State,
    job: &Job,
    diff: bool,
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
    // The scheduler takes type and priority from the job.
    let eval = Evaluation {
        namespace: job.namespace.clone(),
        job_id: job.id.clone(),
        annotate_plan: true,
        ..Default::default()
    };
    let (plan, outcome) = run_scheduler(state, region, &eval, Some(&planned), now, rng)?;
    let diff = diff.then(|| {
        let updates = plan
            .annotations
            .as_ref()
            .and_then(|a| a.desired_tg_updates.as_ref());
        Box::new(job_diff(stored.map(AsRef::as_ref), job, updates))
    });
    Ok(JobPlanResponse {
        diff,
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

/// `job` without the fields registration sets itself; the same fields as
/// [`rsmad_scheduler::diff::REGISTRATION_FIELDS`], keep both in step.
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
