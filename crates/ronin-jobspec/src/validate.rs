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
//! `ShutdownDelay` (`search` step `runner`). Observed on the 2.0.7
//! reference (docs/protocol/http-api.md "Search"): a `ShutdownDelay` of 0
//! counts as unset; a group with services and no group `ShutdownDelay`
//! warns after its tasks. Provisional (plan Q142): a task's delay
//! silences the group's item, and the order across several groups.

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
/// problem; empty when nothing is. Each group gives its tasks' items in
/// task order, then its own (recorded task text: `search` step `runner`;
/// the group's text and the order observed; plan Q142).
#[must_use]
pub fn warnings(job: &Job) -> Vec<String> {
    let mut items = Vec::new();
    for group in job.task_groups.iter().flatten() {
        let tasks = group.tasks.as_deref().unwrap_or_default();
        for task in tasks {
            if has_services(task.services.as_deref()) && task.shutdown_delay == 0 {
                items.push(format!(
                    "task \"{}\" in group \"{}\" defines services, but has no shutdown_delay set",
                    task.name, group.name
                ));
            }
        }
        let delayed = group.shutdown_delay.unwrap_or(0) != 0
            || tasks.iter().any(|task| task.shutdown_delay != 0);
        if has_services(group.services.as_deref()) && !delayed {
            items.push(format!(
                "group \"{}\" defines services, but neither the group nor any of its tasks \
                 have shutdown_delay set",
                group.name
            ));
        }
    }
    items
}

/// Whether `services` names any.
fn has_services<T>(services: Option<&[T]>) -> bool {
    services.is_some_and(|s| !s.is_empty())
}
