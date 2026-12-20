//! `job plan`: what the scheduler would do with a job, without writing
//! (SCH-006; scheduler plan Q32, Q33).
//!
//! The submitted job (canonicalized as registration would store it) is
//! scheduled as the next version of the stored job when the job diff
//! shows a change ([`job_diff`]: the fields the server sets itself are
//! not compared, and an unset, `null` or empty value is no change), as
//! the stored version when it does not, and as version 0 when there is
//! none.
//! The response carries the plan's `DesiredTGUpdates`, the failed
//! placements and the stored job's `JobModifyIndex`; when asked, the
//! `Diff` of the stored and the submitted job with each group's planned
//! `Updates` ([`job_diff`], plan Q32, Q55–Q60).

use kiyome_core::Rng;
use ronin_scheduler::diff::{DIFF_NONE, job_diff};
use ronin_scheduler::generic::Unsupported;
use ronin_state::State;
use ronin_structs::{Evaluation, Job, JobPlanResponse};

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
        Some(s) if job_diff(Some(s), job, None).r#type == DIFF_NONE => s.version,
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
