//! The scheduler processor: runs an evaluation end to end (spec 05 §3,
//! STS-4; scheduler plan Q35, Q38, Q40).
//!
//! [`SchedulerProcessor`] is the worker pool's [`Processor`]. For an
//! evaluation that is still `pending` it:
//!
//! 1. runs the scheduler ([`process`]) on the snapshot, with the job, the
//!    job's latest deployment and the default scheduler configuration plus
//!    the job's node pool (the configuration is not in the state yet);
//! 2. turns the plan into allocations ([`materialize`]) and, when there is
//!    something to write, submits it to a [`PlanSink`] (the leader's plan
//!    queue) and waits for the commit;
//! 3. when the applier rejected part of the plan, waits until its state
//!    reaches the result's `refresh_index` (at most [`REFRESH_WAIT`]) and
//!    starts over, at most [`MAX_PLANS`] plans in all; then fails;
//! 4. writes the evaluation's outcome ([`eval_writes`]). Follow-ups whose
//!    allocations an earlier, partly rejected plan already committed are
//!    kept: the scheduler does not ask for them again.
//!
//! A job type no scheduler runs fails the evaluation, with the type in its
//! status description. An evaluation that is no longer `pending` is left
//! alone.

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use rsmad_core::{Clock, IdGen, Rng};
use rsmad_scheduler::generic::{EvalInput, Unsupported, process};
use rsmad_scheduler::plan::{EvalStatus, FollowUp, Outcome, Plan};
use rsmad_scheduler::random::Random;
use rsmad_scheduler::select::SchedulerParams;
use rsmad_state::{Snapshot, State, StateReader, Table, WatchSet};
use rsmad_structs::{Evaluation, Job, SchedulerConfiguration};

use crate::applier::PlanResult;
use crate::eval_writes::{EvalWrites, eval_writes, followup_ids};
use crate::leader::EVAL_PENDING;
use crate::plan_request::{PlanRequest, materialize};
use crate::view::StateView;
use crate::worker::BoxFuture;
use crate::{LeaderHandle, ProcessError, Processor};

/// Plans submitted for one evaluation before it fails.
pub const MAX_PLANS: usize = 5;
/// How long a worker waits for its state to reach a refresh index.
pub const REFRESH_WAIT: Duration = Duration::from_secs(5);

const DEFAULT_POOL: &str = "default";

/// Where a worker sends plans and evaluation writes: the leader.
pub trait PlanSink: Send + Sync + Debug + 'static {
    /// Submits `plan`; returns the applier's result and its commit index.
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>>;

    /// Writes `writes`; returns their commit index.
    fn write_evals(&self, writes: EvalWrites) -> BoxFuture<'_, Result<u64, ProcessError>>;
}

impl PlanSink for LeaderHandle {
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>> {
        Box::pin(async move {
            self.submit_plan(plan)
                .await
                .map_err(|e| ProcessError(e.to_string()))
        })
    }

    fn write_evals(&self, writes: EvalWrites) -> BoxFuture<'_, Result<u64, ProcessError>> {
        Box::pin(async move {
            LeaderHandle::write_evals(self, writes)
                .await
                .map_err(|e| ProcessError(e.to_string()))
        })
    }
}

/// The scheduler's randomness from the agent's.
struct AgentRandom<'a>(&'a dyn Rng);

impl Random for AgentRandom<'_> {
    fn next_u64(&self) -> u64 {
        self.0.next_u64()
    }
}

/// Runs evaluations for the worker pool. See the module docs.
#[derive(Debug, Clone)]
pub struct SchedulerProcessor {
    sink: Arc<dyn PlanSink>,
    reader: StateReader,
    ids: Arc<dyn IdGen>,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn Rng>,
    region: String,
}

impl SchedulerProcessor {
    /// A processor for the servers of `region`, submitting to `sink` and
    /// reading fresh state from `reader`.
    #[must_use]
    pub fn new(
        sink: Arc<dyn PlanSink>,
        reader: StateReader,
        ids: Arc<dyn IdGen>,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn Rng>,
        region: String,
    ) -> Self {
        Self {
            sink,
            reader,
            ids,
            clock,
            rng,
            region,
        }
    }

    async fn run(&self, eval: &Evaluation, mut snapshot: Snapshot) -> Result<(), ProcessError> {
        if eval.status != EVAL_PENDING {
            return Ok(());
        }
        // Follow-ups an earlier, partly committed plan points to.
        let mut carried: Vec<(String, FollowUp)> = Vec::new();
        for _ in 0..MAX_PLANS {
            let now = nanos(self.clock.now());
            let (job, plan, mut outcome) = match self.plan(eval, &snapshot, now) {
                Ok(planned) => planned,
                Err(Unsupported::JobType(kind)) => return self.fail(eval, &kind, now).await,
            };
            let followups = followup_ids(&outcome, &*self.ids);
            let request = materialize(
                &snapshot,
                eval,
                job.as_ref(),
                &plan,
                &followups,
                &*self.ids,
                now,
            );
            if !request.is_empty() {
                let (result, _) = self.sink.submit(request).await?;
                if let Some(refresh) = result.refresh_index {
                    carried.extend(committed_followups(&result, &followups, &outcome));
                    snapshot = self.fresh(refresh).await;
                    continue;
                }
            }
            let kind = job
                .as_ref()
                .map_or(eval.r#type.as_str(), |j| j.r#type.as_str());
            let mut all: Vec<(String, Vec<String>)> = carried
                .iter()
                .map(|(id, f)| (id.clone(), f.alloc_ids.clone()))
                .collect();
            all.extend(followups);
            let mut followup_list: Vec<FollowUp> = carried.into_iter().map(|(_, f)| f).collect();
            followup_list.append(&mut outcome.followups);
            outcome.followups = followup_list;
            let writes = eval_writes(eval, kind, &outcome, &all, &*self.ids, now);
            self.sink.write_evals(writes).await?;
            return Ok(());
        }
        Err(ProcessError(format!(
            "plan rejected {MAX_PLANS} times for evaluation {}",
            eval.id
        )))
    }

    /// Runs the scheduler for `eval` on `state`.
    fn plan(
        &self,
        eval: &Evaluation,
        state: &State,
        now: i64,
    ) -> Result<(Option<Arc<Job>>, Plan, Outcome), Unsupported> {
        let job = state.job(&eval.namespace, &eval.job_id).cloned();
        let (plan, outcome) =
            run_scheduler(state, &self.region, eval, job.as_deref(), now, &*self.rng)?;
        Ok((job, plan, outcome))
    }

    /// Fails `eval`: no scheduler runs `kind` jobs.
    async fn fail(&self, eval: &Evaluation, kind: &str, now: i64) -> Result<(), ProcessError> {
        let mut update = eval.clone();
        EvalStatus::Failed.as_str().clone_into(&mut update.status);
        update.status_description = format!("no scheduler for job type \"{kind}\"");
        update.modify_time = now;
        self.sink
            .write_evals(EvalWrites {
                update,
                create: Vec::new(),
            })
            .await
            .map(drop)
    }

    /// The state at `index` or later, or the latest after [`REFRESH_WAIT`].
    async fn fresh(&self, index: u64) -> Snapshot {
        let mut set = WatchSet::new();
        for t in [
            Table::Nodes,
            Table::Jobs,
            Table::Evals,
            Table::Allocs,
            Table::Deployment,
        ] {
            set.table(t);
        }
        let mut timeout = self.clock.sleep(REFRESH_WAIT);
        loop {
            let s = self.reader.snapshot();
            if s.index() >= index {
                return s;
            }
            tokio::select! {
                () = self.reader.watch(&set, s.index()) => {}
                () = &mut timeout => return self.reader.snapshot(),
            }
        }
    }
}

impl Processor for SchedulerProcessor {
    fn process(
        &self,
        eval: Arc<Evaluation>,
        snapshot: Snapshot,
    ) -> BoxFuture<'static, Result<(), ProcessError>> {
        let this = self.clone();
        Box::pin(async move { this.run(&eval, snapshot).await })
    }
}

/// Runs the scheduler for `eval` of `job` on `state` at `now`: with the
/// job's latest deployment, the default scheduler configuration and the
/// job's node pool (scheduler plan Q40).
pub(crate) fn run_scheduler(
    state: &State,
    region: &str,
    eval: &Evaluation,
    job: Option<&Job>,
    now: i64,
    rng: &dyn Rng,
) -> Result<(Plan, Outcome), Unsupported> {
    let deployment = state
        .deployments_by_job(&eval.namespace, &eval.job_id)
        .max_by_key(|d| d.create_index);
    let pool = job.and_then(|j| {
        let name = if j.node_pool.is_empty() {
            DEFAULT_POOL
        } else {
            j.node_pool.as_str()
        };
        state.node_pool(name)
    });
    let input = EvalInput {
        eval,
        job,
        deployment: deployment.map(AsRef::as_ref),
        params: SchedulerParams::of(&SchedulerConfiguration::default(), pool.map(AsRef::as_ref)),
        now,
    };
    process(&StateView::new(state, region), &input, &AgentRandom(rng))
}

/// The follow-ups of `outcome` whose allocations `result` committed.
fn committed_followups(
    result: &PlanResult,
    followups: &[(String, Vec<String>)],
    outcome: &Outcome,
) -> Vec<(String, FollowUp)> {
    followups
        .iter()
        .zip(&outcome.followups)
        .filter(|((id, _), _)| {
            result
                .committed
                .upsert
                .values()
                .flatten()
                .any(|a| a.followup_eval_id == *id)
        })
        .map(|((id, _), f)| (id.clone(), f.clone()))
        .collect()
}

/// `t` in Unix nanoseconds.
fn nanos(t: jiff::Timestamp) -> i64 {
    i64::try_from(t.as_nanosecond()).unwrap_or(i64::MAX)
}
