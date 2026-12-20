//! Job validation: the problems that make the servers reject a job
//! (JS-004, the part this milestone needs).
//!
//! Recorded: a job without task groups is `Missing job task groups`
//! (`jobs.toml`, `register-invalid`; that job has no `Name`, and a missing
//! name is not reported). Provisional: a missing ID, and a type no
//! scheduler runs.
//!
//! The problems form a tree, job → groups → tasks, each level printed in
//! Go's multierror frame (recorded in `validation.toml`, plan Q143): a
//! task without a driver or with a negative `ShutdownDelay`; a group with
//! a negative count or two tasks of one name; a job priority outside
//! [1, 100], and a group's negative `ShutdownDelay`, at job level.
//!
//! Warnings do not reject a job. Recorded: a task with services and no
//! `ShutdownDelay` (`search` step `runner`). Observed on the 2.0.7
//! reference (docs/protocol/http-api.md "Search"): a `ShutdownDelay` of 0
//! counts as unset; a group with services and no group `ShutdownDelay`
//! warns after its tasks. Provisional (plan Q142): a task's delay
//! silences the group's item, and the order across several groups.

use std::collections::HashMap;

use ronin_structs::{Job, Task, TaskGroup};

/// The start of the problem for a job type no scheduler runs
/// (provisional), followed by `: {type}`.
pub const INVALID_TYPE: &str = "Invalid job type";

/// The job types the schedulers run.
const TYPES: &[&str] = &["service", "batch", "system", "sysbatch"];

/// One item of a validation error list: a text, or a group's or a task's
/// own list (plan Q143).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Problem {
    /// A problem of its own.
    Text(String),
    /// The problems of the task group `name`.
    Group {
        /// The group's name.
        name: String,
        /// Its own problems, then its tasks'.
        problems: Vec<Problem>,
    },
    /// The problems of the task `name`.
    Task {
        /// The task's name.
        name: String,
        /// Its problems.
        problems: Vec<Problem>,
    },
}

impl Problem {
    /// The item's text: a group's or a task's carries its prefix and its
    /// list's frame.
    #[must_use]
    pub fn text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Group { name, problems } => {
                format!(
                    "Task group {name} validation failed: {}",
                    multierror(problems)
                )
            }
            Self::Task { name, problems } => {
                format!("Task {name} validation failed: {}", multierror(problems))
            }
        }
    }
}

/// `problems` as Go's multierror prints them: `1 error occurred:` or
/// `{n} errors occurred:`, `\n\t* {item}` for each item, then `\n\n`
/// (recorded, plan Q143).
#[must_use]
pub fn multierror(problems: &[Problem]) -> String {
    let mut text = if problems.len() == 1 {
        "1 error occurred:".to_owned()
    } else {
        format!("{} errors occurred:", problems.len())
    };
    for problem in problems {
        text.push_str("\n\t* ");
        text.push_str(&problem.text());
    }
    text.push_str("\n\n");
    text
}

/// `errors` in [`multierror`]'s frame, each a plain item: the one entry
/// point for refusals that are not job validation (node pools,
/// namespaces, variables; recorded).
#[must_use]
pub fn multierror_texts(errors: &[String]) -> String {
    let items: Vec<Problem> = errors.iter().cloned().map(Problem::Text).collect();
    multierror(&items)
}

/// A negative task or group `ShutdownDelay` (recorded `task-delay`,
/// `group-delay`; plan Q144).
pub const NEGATIVE_SHUTDOWN_DELAY: &str = "ShutdownDelay must be a positive value";

/// What is wrong with the canonicalized `job`, the job-level list in plan
/// Q143's order: each group's item in job order, then the job's own
/// problems (ID, task groups, type, priority, then one item per group
/// with a negative `ShutdownDelay`; their order among themselves is
/// provisional). Empty when nothing is wrong.
#[must_use]
pub fn validate(job: &Job) -> Vec<Problem> {
    let groups = job.task_groups.as_deref().unwrap_or_default();
    let mut problems: Vec<Problem> = groups.iter().filter_map(group_item).collect();
    let mut text = |t: String| problems.push(Problem::Text(t));
    if job.id.is_empty() {
        text("Missing job ID".to_owned());
    }
    if groups.is_empty() {
        text("Missing job task groups".to_owned());
    }
    if !TYPES.contains(&job.r#type.as_str()) {
        text(format!("{INVALID_TYPE}: {}", job.r#type));
    }
    if !(1..=100).contains(&job.priority) {
        text("job priority must be between [1, 100]".to_owned());
    }
    // Not nested under the group (recorded `group-delay`).
    for group in groups {
        if group.shutdown_delay.is_some_and(|d| d < 0) {
            text(NEGATIVE_SHUTDOWN_DELAY.to_owned());
        }
    }
    problems
}

/// The group's item, if anything in it is wrong: its own problems (count,
/// then repeated task names), then its tasks' items in declaration order
/// (recorded `count-and-task`, `two-bad-tasks`).
fn group_item(group: &TaskGroup) -> Option<Problem> {
    let tasks = group.tasks.as_deref().unwrap_or_default();
    let mut problems = Vec::new();
    if group.count < 0 {
        problems.push(Problem::Text(
            "Task group count can't be negative".to_owned(),
        ));
    }
    // Numbered from 1, each repeat naming the first of its name (recorded
    // `duplicate-task`: `Task 2 redefines 'tk' from task 1`).
    let mut first: HashMap<&str, usize> = HashMap::new();
    for (n, task) in (1..).zip(tasks) {
        if let Some(m) = first.get(task.name.as_str()) {
            problems.push(Problem::Text(format!(
                "Task {n} redefines '{}' from task {m}",
                task.name
            )));
        } else {
            first.insert(&task.name, n);
        }
    }
    problems.extend(tasks.iter().filter_map(task_item));
    (!problems.is_empty()).then(|| Problem::Group {
        name: group.name.clone(),
        problems,
    })
}

/// The task's item, if anything in it is wrong: its driver, then its
/// `ShutdownDelay` (recorded `no-driver-delay`).
fn task_item(task: &Task) -> Option<Problem> {
    let mut problems = Vec::new();
    if task.driver.is_empty() {
        problems.push(Problem::Text("Missing task driver".to_owned()));
    }
    if task.shutdown_delay < 0 {
        problems.push(Problem::Text(NEGATIVE_SHUTDOWN_DELAY.to_owned()));
    }
    (!problems.is_empty()).then(|| Problem::Task {
        name: task.name.clone(),
        problems,
    })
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
