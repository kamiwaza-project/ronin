//! Job validation: the problems that make the servers reject a job
//! (JS-004, the part this milestone needs).
//!
//! Recorded: a job without task groups is `Missing job task groups`
//! (`jobs.toml`, `register-invalid`; that job has no `Name`, and a missing
//! name is not reported). Provisional: a missing ID, and a type no
//! scheduler runs. Problems are listed in that order: ID, task groups,
//! type.
//!
//! Warnings do not reject a job. Recorded: a task with services and no
//! `ShutdownDelay` (`search` step `runner`). Provisional (plan Q142):
//! whether group services warn too, which this module does not do.

use ronin_structs::Job;

/// The start of the problem for a job type no scheduler runs
/// (provisional), followed by `: {type}`.
pub const INVALID_TYPE: &str = "Invalid job type";

/// The job types the schedulers run.
const TYPES: &[&str] = &["service", "batch", "system", "sysbatch"];

/// What is wrong with the canonicalized `job`; empty when nothing is.
#[must_use]
pub fn validate(job: &Job) -> Vec<String> {
    let mut problems = Vec::new();
    if job.id.is_empty() {
        problems.push("Missing job ID".to_owned());
    }
    if job.task_groups.as_ref().is_none_or(Vec::is_empty) {
        problems.push("Missing job task groups".to_owned());
    }
    if !TYPES.contains(&job.r#type.as_str()) {
        problems.push(format!("{INVALID_TYPE}: {}", job.r#type));
    }
    problems
}

/// What the servers warn about in the canonicalized `job`, one item per
/// problem, in task order; empty when nothing is (recorded text: `search`
/// step `runner`; plan Q142).
#[must_use]
pub fn warnings(job: &Job) -> Vec<String> {
    job.task_groups
        .iter()
        .flatten()
        .flat_map(|group| {
            group
                .tasks
                .iter()
                .flatten()
                .filter(|task| {
                    task.services.as_ref().is_some_and(|s| !s.is_empty())
                        && task.shutdown_delay == 0
                })
                .map(|task| {
                    format!(
                        "task \"{}\" in group \"{}\" defines services, but has no shutdown_delay set",
                        task.name, group.name
                    )
                })
        })
        .collect()
}
