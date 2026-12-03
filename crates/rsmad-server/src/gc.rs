//! Core garbage collection (spec 05 §3).
//!
//! The leader removes terminal objects from the state once they have been
//! terminal for a while, so they stay inspectable for a time and the state
//! does not grow without bound. Per the public server configuration and
//! garbage collection docs:
//!
//! - only terminal objects are collected, after a threshold: jobs after
//!   `job_gc_threshold` (4h), evaluations after `eval_gc_threshold` (1h),
//!   evaluations of batch jobs after `batch_eval_gc_threshold` (24h),
//!   deployments after `deployment_gc_threshold` (1h), nodes after
//!   `node_gc_threshold` (24h);
//! - jobs are looked at every `job_gc_interval` (5m), everything else every
//!   five minutes;
//! - allocations have no threshold of their own: they go with their
//!   evaluation, and an evaluation waits until its allocations are
//!   terminal;
//! - collecting a job also drops its remaining evaluations, deployments and
//!   allocations;
//! - the most recent evaluation of a batch job is kept;
//! - a forced collection (`nomad system gc`) ignores the thresholds; all
//!   other conditions still apply.
//!
//! Where the docs are silent, rsmad chooses, and says so here:
//!
//! - "time in a terminal state" is the time since the object last changed:
//!   `ModifyTime` for evaluations, allocations and deployments,
//!   `StatusUpdatedAt` (seconds) for nodes, and for a job the latest of its
//!   `SubmitTime` and the changes of its evaluations, allocations and
//!   deployments. An object is collected when that is at least the
//!   threshold ago;
//! - a job is terminal when its status is `dead` and all its evaluations
//!   and allocations are terminal;
//! - an allocation is terminal when it is desired to stop (`stop`, `evict`)
//!   or the client reports it `complete`, `failed` or `lost`; it must also
//!   have been unchanged for the evaluation's threshold;
//! - the allocations of a batch job that still exists are kept when their
//!   evaluation is collected: they record work that is done, and without
//!   them the scheduler would run it again;
//! - the latest deployment of a job that still exists is kept;
//! - a down node is collected only when no allocation on it is
//!   non-terminal.
//!
//! ACL tokens, CSI volumes and plugins, root keys and variables are not in
//! the state yet, so they are not collected yet.
//!
//! Like the other leader subsystems, the collector is synchronous and does
//! no I/O: it collects a [`GcPlan`] for the writer, which deletes. Deletes
//! are idempotent, so a plan asked for again before the last one is
//! applied does no harm.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use rsmad_core::Clock;
use rsmad_state::State;
use rsmad_structs::{Allocation, Deployment, Evaluation, Job};

const EVAL_TERMINAL: [&str; 3] = ["complete", "failed", "canceled"];
const ALLOC_DESIRED_TERMINAL: [&str; 2] = ["stop", "evict"];
const ALLOC_CLIENT_TERMINAL: [&str; 3] = ["complete", "failed", "lost"];
const DEPLOYMENT_TERMINAL: [&str; 3] = ["successful", "failed", "cancelled"];
const JOB_DEAD: &str = "dead";
const JOB_BATCH: &str = "batch";
const NODE_DOWN: &str = "down";

/// Garbage collection settings from the agent's `server` block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcConfig {
    /// `job_gc_interval`.
    pub job_interval: Duration,
    /// `job_gc_threshold`.
    pub job_threshold: Duration,
    /// `eval_gc_threshold`.
    pub eval_threshold: Duration,
    /// `batch_eval_gc_threshold`.
    pub batch_eval_threshold: Duration,
    /// `deployment_gc_threshold`.
    pub deployment_threshold: Duration,
    /// `node_gc_threshold`.
    pub node_threshold: Duration,
    /// How often evaluations, deployments and nodes are looked at (not
    /// configurable in Nomad).
    pub interval: Duration,
}

impl Default for GcConfig {
    /// The documented defaults.
    fn default() -> Self {
        const MINUTE: u64 = 60;
        const HOUR: u64 = 60 * MINUTE;
        Self {
            job_interval: Duration::from_secs(5 * MINUTE),
            job_threshold: Duration::from_secs(4 * HOUR),
            eval_threshold: Duration::from_secs(HOUR),
            batch_eval_threshold: Duration::from_secs(24 * HOUR),
            deployment_threshold: Duration::from_secs(HOUR),
            node_threshold: Duration::from_secs(24 * HOUR),
            interval: Duration::from_secs(5 * MINUTE),
        }
    }
}

/// What to delete. Every list is sorted and free of duplicates.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcPlan {
    /// Jobs (namespace, ID), with their versions and summary.
    pub jobs: Vec<(String, String)>,
    /// Evaluations.
    pub evals: Vec<String>,
    /// Allocations.
    pub allocs: Vec<String>,
    /// Deployments.
    pub deployments: Vec<String>,
    /// Nodes.
    pub nodes: Vec<String>,
}

impl GcPlan {
    /// Whether there is nothing to delete.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty()
            && self.evals.is_empty()
            && self.allocs.is_empty()
            && self.deployments.is_empty()
            && self.nodes.is_empty()
    }
}

/// Which collections to run, and how old objects must be.
#[derive(Debug, Clone, Copy)]
struct Pass<'a> {
    config: &'a GcConfig,
    now: Timestamp,
    jobs: bool,
    rest: bool,
    /// Ignore the thresholds.
    force: bool,
}

impl Pass<'_> {
    /// Whether `changed` (Unix nanoseconds) is at least `threshold` ago.
    fn old(&self, changed_nanos: i64, threshold: Duration) -> bool {
        if self.force {
            return true;
        }
        let threshold = i128::try_from(threshold.as_nanos()).unwrap_or(i128::MAX);
        self.now.as_nanosecond() - i128::from(changed_nanos) >= threshold
    }
}

/// Plans a collection of `state` at `now`: of jobs if `jobs`, of
/// evaluations, deployments and nodes if `rest`. `force` ignores the
/// thresholds.
#[must_use]
pub fn plan(
    state: &State,
    config: &GcConfig,
    now: Timestamp,
    jobs: bool,
    rest: bool,
    force: bool,
) -> GcPlan {
    let pass = Pass {
        config,
        now,
        jobs,
        rest,
        force,
    };
    let mut out = Sets::default();
    if pass.jobs {
        collect_jobs(state, &pass, &mut out);
    }
    if pass.rest {
        collect_evals(state, &pass, &mut out);
        collect_deployments(state, &pass, &mut out);
        collect_nodes(state, &pass, &mut out);
    }
    out.into_plan()
}

#[derive(Debug, Default)]
struct Sets {
    jobs: BTreeSet<(String, String)>,
    evals: BTreeSet<String>,
    allocs: BTreeSet<String>,
    deployments: BTreeSet<String>,
    nodes: BTreeSet<String>,
}

impl Sets {
    fn into_plan(self) -> GcPlan {
        GcPlan {
            jobs: self.jobs.into_iter().collect(),
            evals: self.evals.into_iter().collect(),
            allocs: self.allocs.into_iter().collect(),
            deployments: self.deployments.into_iter().collect(),
            nodes: self.nodes.into_iter().collect(),
        }
    }
}

fn eval_terminal(eval: &Evaluation) -> bool {
    EVAL_TERMINAL.contains(&eval.status.as_str())
}

fn alloc_terminal(alloc: &Allocation) -> bool {
    ALLOC_DESIRED_TERMINAL.contains(&alloc.desired_status.as_str())
        || ALLOC_CLIENT_TERMINAL.contains(&alloc.client_status.as_str())
}

fn deployment_terminal(deployment: &Deployment) -> bool {
    DEPLOYMENT_TERMINAL.contains(&deployment.status.as_str())
}

/// Dead jobs whose evaluations and allocations are all terminal, unchanged
/// for `job_gc_threshold`; with their evaluations, allocations and
/// deployments.
fn collect_jobs(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    for job in state.jobs().filter(|j| j.status == JOB_DEAD) {
        let evals: Vec<&Arc<Evaluation>> = state.evals_by_job(&job.namespace, &job.id).collect();
        let allocs: Vec<&Arc<Allocation>> = state.allocs_by_job(&job.namespace, &job.id).collect();
        let deployments: Vec<&Arc<Deployment>> =
            state.deployments_by_job(&job.namespace, &job.id).collect();
        if !evals.iter().all(|e| eval_terminal(e)) || !allocs.iter().all(|a| alloc_terminal(a)) {
            continue;
        }
        let changed = evals
            .iter()
            .map(|e| e.modify_time)
            .chain(allocs.iter().map(|a| a.modify_time))
            .chain(deployments.iter().map(|d| d.modify_time))
            .fold(job.submit_time, i64::max);
        if !pass.old(changed, pass.config.job_threshold) {
            continue;
        }
        out.jobs.insert((job.namespace.clone(), job.id.clone()));
        out.evals.extend(evals.iter().map(|e| e.id.clone()));
        out.allocs.extend(allocs.iter().map(|a| a.id.clone()));
        out.deployments
            .extend(deployments.iter().map(|d| d.id.clone()));
    }
}

/// The job of `eval` if it still exists and is a live batch job.
fn live_batch_job<'a>(state: &'a State, eval: &Evaluation) -> Option<&'a Arc<Job>> {
    state
        .job(&eval.namespace, &eval.job_id)
        .filter(|j| j.r#type == JOB_BATCH && j.status != JOB_DEAD)
}

/// Terminal evaluations, unchanged for their threshold, whose allocations
/// are terminal and unchanged as long; with those allocations.
fn collect_evals(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    // The most recent evaluation of each batch job is kept.
    let mut latest_batch: HashSet<&str> = HashSet::new();
    for job in state.jobs().filter(|j| j.r#type == JOB_BATCH) {
        if let Some(e) = state
            .evals_by_job(&job.namespace, &job.id)
            .max_by_key(|e| (e.create_index, &e.id))
        {
            latest_batch.insert(&e.id);
        }
    }
    for eval in state.evals().filter(|e| eval_terminal(e)) {
        if latest_batch.contains(eval.id.as_str()) {
            continue;
        }
        let threshold = if eval.r#type == JOB_BATCH {
            pass.config.batch_eval_threshold
        } else {
            pass.config.eval_threshold
        };
        if !pass.old(eval.modify_time, threshold) {
            continue;
        }
        let allocs: Vec<&Arc<Allocation>> = state.allocs_by_eval(&eval.id).collect();
        if !allocs
            .iter()
            .all(|a| alloc_terminal(a) && pass.old(a.modify_time, threshold))
        {
            continue;
        }
        out.evals.insert(eval.id.clone());
        if live_batch_job(state, eval).is_none() {
            out.allocs.extend(allocs.iter().map(|a| a.id.clone()));
        }
    }
}

/// Terminal deployments unchanged for `deployment_gc_threshold`, except
/// the latest of a job that still exists.
fn collect_deployments(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    for d in state.deployments().filter(|d| deployment_terminal(d)) {
        if !pass.old(d.modify_time, pass.config.deployment_threshold) {
            continue;
        }
        let latest = state.job(&d.namespace, &d.job_id).is_some()
            && state
                .deployments_by_job(&d.namespace, &d.job_id)
                .max_by_key(|x| (x.create_index, &x.id))
                .is_some_and(|x| x.id == d.id);
        if !latest {
            out.deployments.insert(d.id.clone());
        }
    }
}

/// Down nodes unchanged for `node_gc_threshold` without a non-terminal
/// allocation.
fn collect_nodes(state: &State, pass: &Pass<'_>, out: &mut Sets) {
    for node in state.nodes().filter(|n| n.status == NODE_DOWN) {
        let changed = node.status_updated_at.saturating_mul(1_000_000_000);
        if pass.old(changed, pass.config.node_threshold)
            && state.allocs_by_node(&node.id).all(|a| alloc_terminal(a))
        {
            out.nodes.insert(node.id.clone());
        }
    }
}

/// The leader's garbage collector: runs [`plan`] on its intervals. See the
/// module docs.
#[derive(Debug)]
pub struct CoreGc {
    config: GcConfig,
    clock: Arc<dyn Clock>,
    enabled: bool,
    /// Next job collection, in monotonic clock time.
    next_jobs: Option<Duration>,
    /// Next collection of everything else, in monotonic clock time.
    next_rest: Option<Duration>,
    plan: GcPlan,
}

impl CoreGc {
    /// A disabled collector. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(config: GcConfig, clock: Arc<dyn Clock>) -> Self {
        Self {
            config,
            clock,
            enabled: false,
            next_jobs: None,
            next_rest: None,
            plan: GcPlan::default(),
        }
    }

    /// Enables or disables the collector. Enabling starts both intervals
    /// from now; disabling drops everything.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        self.plan = GcPlan::default();
        if enabled {
            let now = self.clock.monotonic();
            self.next_jobs = Some(now.saturating_add(self.config.job_interval));
            self.next_rest = Some(now.saturating_add(self.config.interval));
        } else {
            self.next_jobs = None;
            self.next_rest = None;
        }
    }

    /// Whether the collector runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// When [`CoreGc::tick`] next has work, in monotonic clock time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        [self.next_jobs, self.next_rest].into_iter().flatten().min()
    }

    /// Runs the collections that are due on the committed `state`.
    pub fn tick(&mut self, state: &State) {
        let now = self.clock.monotonic();
        let jobs = self.next_jobs.is_some_and(|d| d <= now);
        let rest = self.next_rest.is_some_and(|d| d <= now);
        if jobs {
            self.next_jobs = Some(now.saturating_add(self.config.job_interval));
        }
        if rest {
            self.next_rest = Some(now.saturating_add(self.config.interval));
        }
        if jobs || rest {
            let found = plan(state, &self.config, self.clock.now(), jobs, rest, false);
            self.merge(found);
        }
    }

    /// Collects everything terminal now, ignoring the thresholds
    /// (`nomad system gc`). Returns `false` when not leading.
    pub fn force(&mut self, state: &State) -> bool {
        if !self.enabled {
            return false;
        }
        let found = plan(state, &self.config, self.clock.now(), true, true, true);
        self.merge(found);
        true
    }

    fn merge(&mut self, found: GcPlan) {
        let merged = Sets {
            jobs: self.plan.jobs.drain(..).chain(found.jobs).collect(),
            evals: self.plan.evals.drain(..).chain(found.evals).collect(),
            allocs: self.plan.allocs.drain(..).chain(found.allocs).collect(),
            deployments: self
                .plan
                .deployments
                .drain(..)
                .chain(found.deployments)
                .collect(),
            nodes: self.plan.nodes.drain(..).chain(found.nodes).collect(),
        };
        self.plan = merged.into_plan();
    }

    /// Takes the deletes collected so far.
    pub fn take(&mut self) -> GcPlan {
        std::mem::take(&mut self.plan)
    }
}
