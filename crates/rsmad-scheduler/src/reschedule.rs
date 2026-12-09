//! The reschedule policy of a group.
//!
//! From the public `reschedule` block docs: service jobs default to
//! `delay = 30s`, `exponential`, `max_delay = 1h`, unlimited; batch jobs to
//! one attempt in 24h after 5s, `constant`. System and sysbatch jobs do not
//! reschedule, nor does a block with `attempts = 0` and `unlimited = false`.
//!
//! Times are Unix nanoseconds, like the allocation fields they come from.

use std::time::Duration;

use rsmad_structs::go::is_go_zero;
use rsmad_structs::{Allocation, TaskGroup};

/// How the delay grows from one reschedule to the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelayFunction {
    /// Always `delay`.
    Constant,
    /// `delay`, doubled after every reschedule.
    Exponential,
    /// The sum of the two previous delays, starting `delay, delay`.
    Fibonacci,
}

/// A group's effective reschedule policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    /// Reschedules allowed within `interval`.
    pub attempts: u32,
    /// The window in which `attempts` count.
    pub interval: Duration,
    /// The first delay.
    pub delay: Duration,
    /// How the delay grows.
    pub function: DelayFunction,
    /// The cap for growing delays.
    pub max_delay: Duration,
    /// Reschedule without a limit.
    pub unlimited: bool,
}

impl Policy {
    /// The group's policy, or the documented default for `job_type`;
    /// `None` when the group does not reschedule.
    #[must_use]
    pub fn of(group: &TaskGroup, job_type: &str) -> Option<Self> {
        if matches!(job_type, "system" | "sysbatch") {
            return None;
        }
        let policy = match group.reschedule_policy.as_deref() {
            Some(p) => Self {
                attempts: u32::try_from(p.attempts.max(0)).unwrap_or(u32::MAX),
                interval: nanos(p.interval),
                delay: nanos(p.delay),
                function: match p.delay_function.as_str() {
                    "exponential" => DelayFunction::Exponential,
                    "fibonacci" => DelayFunction::Fibonacci,
                    _ => DelayFunction::Constant,
                },
                max_delay: nanos(p.max_delay),
                unlimited: p.unlimited,
            },
            None if job_type == "batch" => Self {
                attempts: 1,
                interval: Duration::from_hours(24),
                delay: Duration::from_secs(5),
                function: DelayFunction::Constant,
                max_delay: Duration::from_secs(3600),
                unlimited: false,
            },
            None => Self {
                attempts: 0,
                interval: Duration::ZERO,
                delay: Duration::from_secs(30),
                function: DelayFunction::Exponential,
                max_delay: Duration::from_secs(3600),
                unlimited: true,
            },
        };
        (policy.unlimited || policy.attempts > 0).then_some(policy)
    }

    /// The delay before reschedule number `n + 1`, after `n` earlier ones.
    #[must_use]
    pub fn delay_after(&self, n: usize) -> Duration {
        match self.function {
            DelayFunction::Constant => self.delay,
            DelayFunction::Exponential => {
                let mut d = self.delay;
                for _ in 0..n {
                    if d >= self.max_delay {
                        break;
                    }
                    d = d.saturating_mul(2);
                }
                d.min(self.max_delay)
            }
            DelayFunction::Fibonacci => {
                let (mut prev, mut d) = (self.delay, self.delay);
                for _ in 1..n {
                    if d >= self.max_delay {
                        break;
                    }
                    (prev, d) = (d, d.saturating_add(prev));
                }
                d.min(self.max_delay)
            }
        }
    }
}

/// What to do with a failed allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reschedule {
    /// Place a replacement now.
    Now,
    /// Place a replacement at this time (Unix nanoseconds).
    Later(i64),
    /// Leave it failed.
    Never,
}

/// When to replace `alloc`, failed or marked for rescheduling, under
/// `policy` at `now` (Unix nanoseconds).
///
/// `-force-reschedule` replaces at once, past the limit; `alloc stop`
/// (transition `reschedule`) replaces at once within the limit (plan Q15).
#[must_use]
pub fn decide(alloc: &Allocation, policy: &Policy, now: i64) -> Reschedule {
    if alloc.desired_transition.force_reschedule == Some(true) {
        return Reschedule::Now;
    }
    let events = alloc
        .reschedule_tracker
        .as_deref()
        .and_then(|t| t.events.as_deref())
        .unwrap_or_default();
    if !policy.unlimited {
        let since = now.saturating_sub(as_nanos(policy.interval));
        let recent = events.iter().filter(|e| e.reschedule_time > since).count();
        if recent >= usize::try_from(policy.attempts).unwrap_or(usize::MAX) {
            return Reschedule::Never;
        }
    }
    if alloc.desired_transition.reschedule == Some(true) {
        return Reschedule::Now;
    }
    let due = failed_at(alloc).saturating_add(as_nanos(policy.delay_after(events.len())));
    if due <= now {
        Reschedule::Now
    } else {
        Reschedule::Later(due)
    }
}

/// When `alloc` failed: its latest task finish, else its modify time (Q15).
fn failed_at(alloc: &Allocation) -> i64 {
    alloc
        .task_states
        .iter()
        .flat_map(|m| m.values())
        .flatten()
        .filter(|s| !is_go_zero(&s.finished_at))
        .map(|s| {
            s.finished_at
                .unix_secs()
                .saturating_mul(1_000_000_000)
                .saturating_add(i64::from(s.finished_at.nsec))
        })
        .max()
        .unwrap_or(alloc.modify_time)
}

fn nanos(n: i64) -> Duration {
    Duration::from_nanos(u64::try_from(n).unwrap_or(0))
}

fn as_nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}
