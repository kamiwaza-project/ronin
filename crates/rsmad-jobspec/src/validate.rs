//! Job validation: the problems that make the servers reject a job
//! (JS-004, the part this milestone needs).
//!
//! Recorded: a job without task groups is `Missing job task groups`
//! (`jobs.toml`, `register-invalid`; that job has no `Name`, and a missing
//! name is not reported). Provisional: a missing ID, and a type no
//! scheduler runs. Problems are listed in that order: ID, task groups,
//! type.

use rsmad_structs::Job;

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
