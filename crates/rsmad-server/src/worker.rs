//! Scheduler workers (spec 05 §3).
//!
//! A [`WorkerPool`] runs `num_schedulers` workers. Each worker loops:
//!
//! 1. dequeue an evaluation of one of the `enabled_schedulers` types from an
//!    [`EvalSource`], waiting up to [`WorkerConfig::dequeue_timeout`];
//! 2. hand it with the latest state snapshot to a [`Processor`] (the
//!    scheduler);
//! 3. ack it on success; on failure nack it and back off before the next
//!    dequeue.
//!
//! The pool can be paused (workers finish the evaluation in hand, then
//! wait; a worker backing off pauses at once), resumed, and resized or given
//! other scheduler types at runtime.
//!
//! A worker removed by [`WorkerPool::reconfigure`], or stopped by its
//! supervisor shutting down, nacks the evaluation in hand, so it is
//! redelivered without waiting for the nack timeout. Dropping the pool
//! instead lets each worker finish and ack the evaluation in hand, then
//! stop.
//!
//! A processor that panics counts as a failure: the evaluation is nacked and
//! the worker backs off and carries on. The backoff is per worker; it resets
//! after a success or a dequeue that found nothing.
//!
//! The source must only deliver evaluations already applied to the state
//! the worker reads: the leader's broker does (the FSM reports commits after
//! applying them). A source on a follower has to wait for that index first.
//!
//! The backoff timings and the dequeue timeout are rsmad's choices; the
//! public docs do not describe them.

use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rsmad_core::{Clock, IdGen, Supervisor};
use rsmad_state::{Snapshot, StateReader};
use rsmad_structs::Evaluation;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::{AckError, Delivery, LeaderHandle};

/// A boxed, sendable future.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where workers get evaluations from: the leader's broker, or later the
/// leader over RPC.
pub trait EvalSource: Send + Sync + Debug + 'static {
    /// Waits up to `timeout` for an evaluation of one of the `schedulers`
    /// types. `None` on timeout.
    ///
    /// Must be cancellation safe: a worker drops this future when it is
    /// paused, reconfigured or stopped, and a delivery taken by a dropped
    /// future would stay unacked until the nack timeout.
    fn dequeue<'a>(
        &'a self,
        schedulers: &'a [String],
        timeout: Duration,
    ) -> BoxFuture<'a, Option<Delivery>>;

    /// Acks a delivery.
    fn ack<'a>(&'a self, id: &'a str, token: &'a str) -> BoxFuture<'a, Result<(), AckError>>;

    /// Nacks a delivery.
    fn nack<'a>(&'a self, id: &'a str, token: &'a str) -> BoxFuture<'a, Result<(), AckError>>;
}

impl EvalSource for LeaderHandle {
    fn dequeue<'a>(
        &'a self,
        schedulers: &'a [String],
        timeout: Duration,
    ) -> BoxFuture<'a, Option<Delivery>> {
        Box::pin(async move {
            let names: Vec<&str> = schedulers.iter().map(String::as_str).collect();
            LeaderHandle::dequeue(self, &names, timeout).await
        })
    }

    fn ack<'a>(&'a self, id: &'a str, token: &'a str) -> BoxFuture<'a, Result<(), AckError>> {
        Box::pin(std::future::ready(self.with(|l| l.ack(id, token))))
    }

    fn nack<'a>(&'a self, id: &'a str, token: &'a str) -> BoxFuture<'a, Result<(), AckError>> {
        Box::pin(std::future::ready(self.with(|l| l.nack(id, token))))
    }
}

/// Processing an evaluation failed; it is nacked and retried.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ProcessError(pub String);

/// Runs one evaluation against a state snapshot: the scheduler.
pub trait Processor: Send + Sync + Debug + 'static {
    /// Processes `eval`, reading `snapshot`.
    fn process(
        &self,
        eval: Arc<Evaluation>,
        snapshot: Snapshot,
    ) -> BoxFuture<'static, Result<(), ProcessError>>;
}

/// Worker pool settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerConfig {
    /// Number of workers (`num_schedulers`). 0 means this server does not
    /// schedule.
    pub num_schedulers: usize,
    /// Scheduler types the workers dequeue (`enabled_schedulers`).
    pub enabled_schedulers: Vec<String>,
    /// How long one dequeue waits.
    pub dequeue_timeout: Duration,
    /// Backoff after the first failure in a row; it doubles with each
    /// further failure.
    pub backoff_base: Duration,
    /// Longest backoff.
    pub backoff_max: Duration,
}

impl Default for WorkerConfig {
    /// One worker per CPU, all scheduler types.
    fn default() -> Self {
        Self {
            num_schedulers: std::thread::available_parallelism().map_or(1, usize::from),
            enabled_schedulers: ["service", "batch", "system", "sysbatch", "_core"]
                .map(String::from)
                .to_vec(),
            dequeue_timeout: Duration::from_secs(5),
            backoff_base: Duration::from_millis(100),
            backoff_max: Duration::from_secs(30),
        }
    }
}

/// What a worker is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerState {
    /// Waiting for an evaluation.
    Dequeuing,
    /// Processing an evaluation.
    Scheduling,
    /// Waiting after a failure.
    Backoff,
    /// Paused.
    Paused,
    /// Stopped.
    Stopped,
}

/// One worker's status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStatus {
    /// The worker's id.
    pub id: String,
    /// What it is doing.
    pub state: WorkerState,
}

/// Settings workers pick up while running.
#[derive(Debug, Clone)]
struct Control {
    paused: bool,
    enabled: Arc<[String]>,
}

/// What the workers share.
#[derive(Debug)]
struct Ctx {
    source: Arc<dyn EvalSource>,
    processor: Arc<dyn Processor>,
    reader: StateReader,
    clock: Arc<dyn Clock>,
    dequeue_timeout: Duration,
    backoff_base: Duration,
    backoff_max: Duration,
}

#[derive(Debug)]
struct Worker {
    id: String,
    state: Arc<Mutex<WorkerState>>,
    token: CancellationToken,
    task: JoinHandle<()>,
}

/// The pool of scheduler workers. See the module docs.
#[derive(Debug)]
pub struct WorkerPool {
    ctx: Arc<Ctx>,
    control: watch::Sender<Control>,
    workers: Vec<Worker>,
    ids: Arc<dyn IdGen>,
    supervisor: Supervisor,
    stop: CancellationToken,
}

/// The tools a pool needs.
#[derive(Debug, Clone)]
pub struct WorkerDeps {
    /// Where evaluations come from.
    pub source: Arc<dyn EvalSource>,
    /// The scheduler.
    pub processor: Arc<dyn Processor>,
    /// The state the scheduler reads.
    pub reader: StateReader,
    /// Time, for backoff.
    pub clock: Arc<dyn Clock>,
    /// Worker ids.
    pub ids: Arc<dyn IdGen>,
}

impl WorkerPool {
    /// Starts `config.num_schedulers` workers under `supervisor`. They stop
    /// when it shuts down.
    #[must_use]
    pub fn start(config: &WorkerConfig, deps: WorkerDeps, supervisor: Supervisor) -> Self {
        let ctx = Arc::new(Ctx {
            source: deps.source,
            processor: deps.processor,
            reader: deps.reader,
            clock: deps.clock,
            dequeue_timeout: config.dequeue_timeout,
            backoff_base: config.backoff_base,
            backoff_max: config.backoff_max,
        });
        let (control, _) = watch::channel(Control {
            paused: false,
            enabled: config.enabled_schedulers.clone().into(),
        });
        let mut pool = Self {
            ctx,
            control,
            workers: Vec::new(),
            ids: deps.ids,
            stop: supervisor.token(),
            supervisor,
        };
        pool.grow(config.num_schedulers);
        pool
    }

    fn grow(&mut self, to: usize) {
        // A worker started after shutdown would only waste a delivery.
        if self.stop.is_cancelled() {
            return;
        }
        while self.workers.len() < to {
            let id = self.ids.generate().to_string();
            let state = Arc::new(Mutex::new(WorkerState::Dequeuing));
            let token = self.stop.child_token();
            let task = self.supervisor.spawn({
                let (ctx, control, state, token) = (
                    Arc::clone(&self.ctx),
                    self.control.subscribe(),
                    Arc::clone(&state),
                    token.clone(),
                );
                move |_| work(ctx, control, state, token)
            });
            self.workers.push(Worker {
                id,
                state,
                token,
                task,
            });
        }
    }

    /// Pauses or resumes the workers. A worker processing an evaluation
    /// finishes it first.
    pub fn set_paused(&self, paused: bool) {
        self.control.send_modify(|c| c.paused = paused);
    }

    /// Changes the number of workers and the scheduler types they dequeue.
    /// Removed workers (the newest first) stop like on shutdown; this waits
    /// for them. After shutdown, no workers are started.
    pub async fn reconfigure(&mut self, num_schedulers: usize, enabled_schedulers: Vec<String>) {
        self.control
            .send_modify(|c| c.enabled = enabled_schedulers.into());
        let removed = self
            .workers
            .split_off(num_schedulers.min(self.workers.len()));
        for w in &removed {
            w.token.cancel();
        }
        for w in removed {
            // A worker ends only by cancellation; its result says nothing.
            drop(w.task.await);
        }
        self.grow(num_schedulers);
    }

    /// Each worker's status, oldest first.
    #[must_use]
    pub fn statuses(&self) -> Vec<WorkerStatus> {
        self.workers
            .iter()
            .map(|w| WorkerStatus {
                id: w.id.clone(),
                state: *lock(&w.state),
            })
            .collect()
    }

    /// The scheduler types the workers dequeue.
    #[must_use]
    pub fn enabled_schedulers(&self) -> Vec<String> {
        self.control.borrow().enabled.to_vec()
    }

    /// Whether the pool is paused.
    #[must_use]
    pub fn paused(&self) -> bool {
        self.control.borrow().paused
    }
}

fn lock(state: &Mutex<WorkerState>) -> MutexGuard<'_, WorkerState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The next backoff after `last` (zero: no failure yet).
fn next_backoff(ctx: &Ctx, last: Duration) -> Duration {
    if last.is_zero() {
        ctx.backoff_base
    } else {
        last.saturating_mul(2)
    }
    .min(ctx.backoff_max)
}

async fn work(
    ctx: Arc<Ctx>,
    mut control: watch::Receiver<Control>,
    state: Arc<Mutex<WorkerState>>,
    stop: CancellationToken,
) {
    let set = |s| *lock(&state) = s;
    let mut backoff = Duration::ZERO;
    'work: loop {
        let c = control.borrow_and_update().clone();
        if c.paused {
            set(WorkerState::Paused);
            tokio::select! {
                () = stop.cancelled() => break,
                changed = control.changed() => if changed.is_err() { break } else { continue },
            }
        }
        set(WorkerState::Dequeuing);
        // The source's dequeue is cancellation safe (see `EvalSource`).
        let delivery = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            changed = control.changed() => if changed.is_err() { break } else { continue },
            d = ctx.source.dequeue(&c.enabled, ctx.dequeue_timeout) => d,
        };
        let Some(d) = delivery else {
            // Idle: the failures before are history.
            backoff = Duration::ZERO;
            continue;
        };

        set(WorkerState::Scheduling);
        // On its own task, so a panic is a failure rather than the end of
        // this worker.
        let mut task = tokio::spawn({
            let (processor, eval, snapshot) = (
                Arc::clone(&ctx.processor),
                Arc::clone(&d.eval),
                ctx.reader.snapshot(),
            );
            async move { processor.process(eval, snapshot).await }
        });
        let result = tokio::select! {
            () = stop.cancelled() => {
                task.abort();
                // Redelivered at once rather than after the nack timeout.
                drop(ctx.source.nack(&d.eval.id, &d.token).await);
                break;
            }
            joined = &mut task => joined.unwrap_or_else(|e| {
                Err(ProcessError(format!("processor panicked: {e}")))
            }),
        };
        // A refused ack or nack means the delivery timed out or the leader
        // changed; the evaluation is redelivered either way.
        if result.is_ok() {
            backoff = Duration::ZERO;
            drop(ctx.source.ack(&d.eval.id, &d.token).await);
            continue;
        }
        drop(ctx.source.nack(&d.eval.id, &d.token).await);
        backoff = next_backoff(&ctx, backoff);
        set(WorkerState::Backoff);
        let until = ctx.clock.monotonic().saturating_add(backoff);
        loop {
            let left = until.saturating_sub(ctx.clock.monotonic());
            tokio::select! {
                () = stop.cancelled() => break 'work,
                // Pausing or dropping the pool does not wait for the backoff.
                changed = control.changed() => match changed {
                    Err(_) => break 'work,
                    Ok(()) if control.borrow().paused => continue 'work,
                    Ok(()) => {}
                },
                () = ctx.clock.sleep(left) => break,
            }
        }
    }
    set(WorkerState::Stopped);
}
