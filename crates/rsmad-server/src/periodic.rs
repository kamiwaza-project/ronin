//! The periodic dispatcher (spec 05 §3).
//!
//! A periodic job is a template: at each time its `periodic` block names,
//! the leader launches a child job from it. Per the public `periodic` block
//! and `job periodic force` docs:
//!
//! - only `batch` and `sysbatch` jobs can be periodic;
//! - `crons` (or the older `cron`) lists cron expressions, with predefined
//!   ones such as `@daily`; the job runs at the earliest time any of them
//!   matches;
//! - the expressions are read in `time_zone`, UTC by default. When the
//!   clocks spring forward, times in the skipped hour do not run that day;
//!   when they fall back, times in the repeated hour run twice;
//! - `prohibit_overlap` waits until earlier instances have completed;
//! - `enabled = false` stops both scheduled and forced launches;
//! - a forced launch runs at once, even if it overlaps.
//!
//! Where the docs are silent, rsmad chooses, and says so here:
//!
//! - cron expressions have five fields, or six with a leading seconds
//!   field (the docs' examples use both); this is croner's reading;
//! - a child job is named `<parent>/periodic-<launch time in unix
//!   seconds>`, as in the docs' example, carries the parent's ID in
//!   `ParentID` and is not periodic itself;
//! - an earlier instance is running while a child job of the parent is not
//!   `dead`. A launch that would overlap is skipped, not delayed;
//! - launches missed while there was no leader, or while the leader was
//!   late, are not caught up: the next launch is the next time after now;
//! - a stopped parent, a parameterized parent and a job whose expressions
//!   do not parse are not launched.
//!
//! The launch history (the last launch of each job) is not kept in the
//! state yet; the protocol docs do not describe it.
//!
//! Like the other leader subsystems, the dispatcher is synchronous and does
//! no I/O: it collects [`Launch`]es for the writer, which registers each
//! child job (creating its evaluation). Each launch is asked for once; the
//! writer retries a failed write.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use croner::Cron;
use croner::parser::{CronParser, Seconds};
use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::{SignedDuration, Timestamp, Zoned};
use rsmad_core::Clock;
use rsmad_state::State;
use rsmad_structs::{Job, PeriodicConfig};

/// Job status: all of the job's allocations and evaluations are terminal.
pub const JOB_DEAD: &str = "dead";
/// Job status: waiting to be scheduled.
pub const JOB_PENDING: &str = "pending";

const PERIODIC_TYPES: [&str; 2] = ["batch", "sysbatch"];
const SPEC_CRON: &str = "cron";
/// How far before the start the search for the next match begins, in local
/// time: a repeated hour can put a later instant on an earlier wall clock.
const FOLD_REACH: SignedDuration = SignedDuration::from_hours(2);
/// Matches looked at before giving up (each skipped one is a nonexistent or
/// past wall-clock time).
const MAX_CANDIDATES: usize = 100_000;

/// Why a `periodic` block has no schedule.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScheduleError {
    /// No cron expression.
    #[error("periodic block has no cron expression")]
    NoSpec,
    /// A spec type other than `cron`.
    #[error("unsupported periodic spec type {0:?}")]
    SpecType(String),
    /// A cron expression that does not parse.
    #[error("invalid cron expression {spec:?}: {reason}")]
    Cron {
        /// The expression.
        spec: String,
        /// Why it does not parse.
        reason: String,
    },
    /// An unknown time zone.
    #[error("unknown time zone {0:?}")]
    TimeZone(String),
}

/// A parsed `periodic` block: when a job launches.
#[derive(Debug, Clone)]
pub struct Schedule {
    crons: Vec<Cron>,
    tz: TimeZone,
}

impl Schedule {
    /// Parses `config`. `specs` wins over `spec` when it is not empty.
    ///
    /// # Errors
    /// See [`ScheduleError`].
    pub fn parse(config: &PeriodicConfig) -> Result<Self, ScheduleError> {
        if !config.spec_type.is_empty() && config.spec_type != SPEC_CRON {
            return Err(ScheduleError::SpecType(config.spec_type.clone()));
        }
        let specs: Vec<&str> = match config.specs.as_deref() {
            Some(specs) if !specs.is_empty() => specs.iter().map(String::as_str).collect(),
            _ if !config.spec.is_empty() => vec![config.spec.as_str()],
            _ => return Err(ScheduleError::NoSpec),
        };
        let parser = CronParser::builder().seconds(Seconds::Optional).build();
        let crons = specs
            .into_iter()
            .map(|spec| {
                parser.parse(spec).map_err(|e| ScheduleError::Cron {
                    spec: spec.to_owned(),
                    reason: e.to_string(),
                })
            })
            .collect::<Result<_, _>>()?;
        let tz = if config.time_zone.is_empty() {
            TimeZone::UTC
        } else {
            TimeZone::get(&config.time_zone)
                .map_err(|_| ScheduleError::TimeZone(config.time_zone.clone()))?
        };
        Ok(Self { crons, tz })
    }

    /// The first launch strictly after `after`, if there is one.
    #[must_use]
    pub fn next_after(&self, after: Timestamp) -> Option<Timestamp> {
        self.crons
            .iter()
            .filter_map(|cron| self.next_for(cron, after))
            .min()
    }

    /// Matches `cron` on the local wall clock, then finds the instants of
    /// each matching wall-clock time: none in a gap (skipped), two in a
    /// fold (both run). In a fold, a later wall-clock time can be an
    /// earlier instant (01:30 EDT comes before 01:00 EST), so the search
    /// goes on until no later match can be earlier. A fixed offset has no
    /// folds: the first match is the next launch.
    fn next_for(&self, cron: &Cron, after: Timestamp) -> Option<Timestamp> {
        let fixed = self.tz.to_fixed_offset().is_ok();
        let local = self.tz.to_datetime(after);
        let start = if fixed {
            local
        } else {
            local.checked_sub(FOLD_REACH).unwrap_or(local)
        };
        // Wall-clock arithmetic: UTC has no gaps or folds.
        let mut cursor: Zoned = start.to_zoned(TimeZone::UTC).ok()?;
        let mut best: Option<Timestamp> = None;
        for _ in 0..MAX_CANDIDATES {
            let Ok(next) = cron.find_next_occurrence(&cursor, false) else {
                break;
            };
            cursor = next;
            let wall = cursor.datetime();
            if let Some(b) = best {
                let limit = self.tz.to_datetime(b).saturating_add(FOLD_REACH);
                if wall > limit {
                    break;
                }
            }
            let instants: Vec<Timestamp> = match self.tz.to_ambiguous_timestamp(wall).offset() {
                AmbiguousOffset::Unambiguous { offset } => {
                    offset.to_timestamp(wall).ok().into_iter().collect()
                }
                AmbiguousOffset::Gap { .. } => Vec::new(),
                AmbiguousOffset::Fold {
                    before,
                    after: later,
                } => [before, later]
                    .into_iter()
                    .filter_map(|o| o.to_timestamp(wall).ok())
                    .collect(),
            };
            for t in instants.into_iter().filter(|t| *t > after) {
                best = Some(best.map_or(t, |b| b.min(t)));
            }
            // Without folds or gaps, the first match is past `after`.
            if fixed {
                break;
            }
        }
        best
    }
}

/// A child job to register.
#[derive(Debug, Clone, PartialEq)]
pub struct Launch {
    /// The child job, derived from its parent.
    pub child: Arc<Job>,
    /// The time it was launched for.
    pub launch_time: Timestamp,
    /// Whether it was forced (`job periodic force`).
    pub forced: bool,
}

/// Why a periodic job cannot be force-launched.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ForceError {
    /// This server does not lead.
    #[error("not the leader")]
    NotLeader,
    /// No such job.
    #[error("job not found")]
    NotFound,
    /// The job is not periodic.
    #[error("job is not periodic")]
    NotPeriodic,
    /// The job's `periodic.enabled` is false.
    #[error("periodic job is disabled")]
    Disabled,
    /// The job is stopped.
    #[error("job is stopped")]
    Stopped,
    /// A child for this second already exists.
    #[error("job {0:?} already exists")]
    Exists(String),
}

#[derive(Debug)]
struct Tracked {
    job: Arc<Job>,
    schedule: Schedule,
    next: Option<Timestamp>,
}

type Key = (String, String);

/// The leader's periodic dispatcher. See the module docs.
#[derive(Debug)]
pub struct PeriodicDispatcher {
    clock: Arc<dyn Clock>,
    enabled: bool,
    tracked: HashMap<Key, Tracked>,
    queue: BTreeSet<(Timestamp, Key)>,
    launches: Vec<Launch>,
}

impl PeriodicDispatcher {
    /// A disabled dispatcher. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            enabled: false,
            tracked: HashMap::new(),
            queue: BTreeSet::new(),
            launches: Vec::new(),
        }
    }

    /// Enables or disables the dispatcher. Disabling drops everything.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.tracked.clear();
            self.queue.clear();
            self.launches.clear();
        }
    }

    /// Whether the dispatcher runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// The job was registered or changed. A job that launches periodically
    /// is (re)scheduled from now; any other stops being tracked.
    pub fn upsert(&mut self, job: Arc<Job>) {
        if !self.enabled {
            return;
        }
        let key = (job.namespace.clone(), job.id.clone());
        self.remove(&key.0, &key.1);
        let Some(schedule) = schedule_of(&job) else {
            return;
        };
        let next = schedule.next_after(self.clock.now());
        self.queue.extend(next.map(|at| (at, key.clone())));
        self.tracked.insert(
            key,
            Tracked {
                job,
                schedule,
                next,
            },
        );
    }

    /// The job was deregistered.
    pub fn remove(&mut self, namespace: &str, job_id: &str) {
        let key = (namespace.to_owned(), job_id.to_owned());
        if let Some(Tracked { next: Some(at), .. }) = self.tracked.remove(&key) {
            self.queue.remove(&(at, key));
        }
    }

    /// Number of tracked periodic jobs.
    #[must_use]
    pub fn tracked(&self) -> usize {
        self.tracked.len()
    }

    /// The next launch of the tracked job, if any.
    #[must_use]
    pub fn next_launch(&self, namespace: &str, job_id: &str) -> Option<Timestamp> {
        self.tracked
            .get(&(namespace.to_owned(), job_id.to_owned()))
            .and_then(|t| t.next)
    }

    /// When [`PeriodicDispatcher::tick`] next has work, in monotonic clock
    /// time (converted from the wall clock now).
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        let (at, _) = self.queue.first()?;
        let left = self.clock.now().duration_until(*at);
        let left = Duration::try_from(left).unwrap_or(Duration::ZERO);
        Some(self.clock.monotonic().saturating_add(left))
    }

    /// Launches the jobs that are due, unless an earlier instance still
    /// runs and the job prohibits overlap. `state` is the committed state,
    /// for the earlier instances.
    pub fn tick(&mut self, state: &State) {
        if !self.enabled {
            return;
        }
        let now = self.clock.now();
        while let Some((at, key)) = self.queue.pop_first() {
            if at > now {
                self.queue.insert((at, key));
                break;
            }
            // Every queued job is tracked: removing one dequeues it.
            let due = self.tracked.get_mut(&key).map(|tracked| {
                // Not caught up: the next launch is after now.
                tracked.next = tracked.schedule.next_after(at.max(now));
                (Arc::clone(&tracked.job), tracked.next)
            });
            if let Some((job, next)) = due {
                self.queue.extend(next.map(|n| (n, key.clone())));
                let overlap = job.periodic.as_deref().is_some_and(|p| p.prohibit_overlap)
                    && running_child(state, &job);
                if !overlap {
                    self.launch(&job, at, false);
                }
            }
        }
    }

    /// Launches the periodic job `job_id` in `namespace` now, overlap or
    /// not (`job periodic force`). Returns the child job.
    ///
    /// # Errors
    /// See [`ForceError`].
    pub fn force(
        &mut self,
        state: &State,
        namespace: &str,
        job_id: &str,
    ) -> Result<Arc<Job>, ForceError> {
        if !self.enabled {
            return Err(ForceError::NotLeader);
        }
        let job = state.job(namespace, job_id).ok_or(ForceError::NotFound)?;
        let periodic = job.periodic.as_deref().ok_or(ForceError::NotPeriodic)?;
        if !periodic.enabled {
            return Err(ForceError::Disabled);
        }
        if job.stop {
            return Err(ForceError::Stopped);
        }
        let now = self.clock.now();
        let id = child_id(job, now);
        if state.job(namespace, &id).is_some()
            || self
                .launches
                .iter()
                .any(|l| l.child.namespace == namespace && l.child.id == id)
        {
            return Err(ForceError::Exists(id));
        }
        Ok(self.launch(&Arc::clone(job), now, true))
    }

    fn launch(&mut self, parent: &Job, at: Timestamp, forced: bool) -> Arc<Job> {
        let id = child_id(parent, at);
        let child = Arc::new(Job {
            id: id.clone(),
            name: id,
            parent_id: parent.id.clone(),
            periodic: None,
            status: JOB_PENDING.to_owned(),
            stop: false,
            create_index: 0,
            modify_index: 0,
            job_modify_index: 0,
            version: 0,
            ..parent.clone()
        });
        self.launches.push(Launch {
            child: Arc::clone(&child),
            launch_time: at,
            forced,
        });
        child
    }

    /// Takes the launches collected so far.
    pub fn take(&mut self) -> Vec<Launch> {
        std::mem::take(&mut self.launches)
    }
}

/// The job's schedule, if it launches periodically (see the module docs).
fn schedule_of(job: &Job) -> Option<Schedule> {
    let periodic = job.periodic.as_deref()?;
    if !periodic.enabled
        || job.stop
        || !job.parent_id.is_empty()
        || job.parameterized_job.is_some()
        || !PERIODIC_TYPES.contains(&job.r#type.as_str())
    {
        return None;
    }
    Schedule::parse(periodic).ok()
}

fn child_id(parent: &Job, at: Timestamp) -> String {
    format!("{}/periodic-{}", parent.id, at.as_second())
}

/// Whether a child job of `parent` is not dead yet.
fn running_child(state: &State, parent: &Job) -> bool {
    let prefix = format!("{}/periodic-", parent.id);
    state
        .jobs_by_prefix(&parent.namespace, &prefix)
        .any(|j| j.parent_id == parent.id && j.status != JOB_DEAD)
}
