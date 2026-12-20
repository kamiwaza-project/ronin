//! The evaluation broker (spec 05 §3).
//!
//! The leader enqueues pending evaluations; scheduler workers dequeue them,
//! run the scheduler, and ack. Delivery is at least once: an evaluation that
//! is nacked, or not acked within the nack timeout, is delivered again,
//! until the delivery limit sends it to the failed list for the leader.
//!
//! Every evaluation is in one of these states, the ones Nomad's broker
//! metrics count (`nomad.nomad.broker.total_*`, public metrics reference):
//!
//! - **waiting**: delayed until its `WaitUntil` or `Wait`, or before a
//!   redelivery after a nack;
//! - **pending**: another evaluation of the same job is ready or unacked;
//!   it becomes ready when that one is acked or fails;
//! - **ready**: queued for its scheduler type, highest priority first, then
//!   in enqueue order;
//! - **unacked**: delivered to a worker with a token, not acked yet.
//!
//! The broker is synchronous and does no I/O. Time comes from the injected
//! [`Clock`]; [`Broker::tick`] runs the timers and [`Broker::next_deadline`]
//! says when it is next due. The delivery limit, nack timeout and
//! redelivery delays are ronin's choices (see [`BrokerConfig`]); the public
//! docs do not describe them.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, IdGen};
use ronin_structs::Evaluation;
use ronin_structs::go::GoZero as _;

/// Broker timing and limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerConfig {
    /// Deliveries before an evaluation goes to the failed list.
    pub delivery_limit: u32,
    /// How long a delivery may stay unacked before it counts as a nack.
    pub nack_timeout: Duration,
    /// Delay before redelivering after the first nack.
    pub initial_redelivery_delay: Duration,
    /// Delay before redelivering after later nacks.
    pub subsequent_redelivery_delay: Duration,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            delivery_limit: 3,
            nack_timeout: Duration::from_secs(60),
            initial_redelivery_delay: Duration::from_secs(1),
            subsequent_redelivery_delay: Duration::from_secs(20),
        }
    }
}

/// An evaluation handed to a worker.
#[derive(Debug, Clone, PartialEq)]
pub struct Delivery {
    /// The evaluation.
    pub eval: Arc<Evaluation>,
    /// Proof of this delivery, required to ack or nack it.
    pub token: String,
}

/// An ack or nack the broker refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AckError {
    /// The evaluation is not delivered and unacked (never was, already
    /// acked, timed out, or the broker was disabled).
    #[error("evaluation {0} is not outstanding")]
    NotOutstanding(String),
    /// The token belongs to another delivery.
    #[error("token does not match the delivery of evaluation {0}")]
    TokenMismatch(String),
}

/// Counts by state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BrokerStats {
    /// Waiting for a time.
    pub total_waiting: usize,
    /// Waiting for another evaluation of the same job.
    pub total_pending: usize,
    /// Ready to be dequeued.
    pub total_ready: usize,
    /// Delivered and not acked.
    pub total_unacked: usize,
    /// `(ready, unacked)` by scheduler type.
    pub by_scheduler: BTreeMap<String, (usize, usize)>,
}

type JobKey = (String, String);
/// Order within a queue: highest priority, then enqueue order.
type QueueKey = (Reverse<i64>, u64);

#[derive(Debug, Clone, PartialEq, Eq)]
enum State {
    /// `holds_job` is set for a redelivery, which keeps its job's slot.
    Waiting {
        due: Duration,
        holds_job: bool,
    },
    Pending,
    Ready,
    Unacked {
        token: String,
        due: Duration,
    },
}

#[derive(Debug)]
struct Tracked {
    eval: Arc<Evaluation>,
    seq: u64,
    deliveries: u32,
    state: State,
}

impl Tracked {
    fn queue_key(&self) -> QueueKey {
        (Reverse(self.eval.priority), self.seq)
    }

    /// Evaluations without a job (core GC) are not serialized.
    fn job(&self) -> Option<JobKey> {
        (!self.eval.job_id.is_empty())
            .then(|| (self.eval.namespace.clone(), self.eval.job_id.clone()))
    }
}

/// The evaluation broker. See the module docs.
#[derive(Debug)]
pub struct Broker {
    config: BrokerConfig,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGen>,
    enabled: bool,
    /// `PauseEvalBroker`: nothing is handed out (plan Q96).
    paused: bool,
    seq: u64,
    evals: HashMap<String, Tracked>,
    ready: BTreeMap<String, BTreeMap<QueueKey, String>>,
    pending: HashMap<JobKey, BTreeMap<QueueKey, String>>,
    /// The evaluation that is ready, unacked or awaiting redelivery for each
    /// job.
    job_slot: HashMap<JobKey, String>,
    timers: BTreeSet<(Duration, u64, String)>,
    failed: Vec<Arc<Evaluation>>,
}

impl Broker {
    /// A disabled broker. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(config: BrokerConfig, clock: Arc<dyn Clock>, ids: Arc<dyn IdGen>) -> Self {
        Self {
            config,
            clock,
            ids,
            enabled: false,
            paused: false,
            seq: 0,
            evals: HashMap::new(),
            ready: BTreeMap::new(),
            pending: HashMap::new(),
            job_slot: HashMap::new(),
            timers: BTreeSet::new(),
            failed: Vec::new(),
        }
    }

    /// Whether the broker accepts evaluations.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Enables or disables the broker. Disabling (on losing leadership)
    /// drops every evaluation, including failed ones not taken yet; the next
    /// leader enqueues them again from its state.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.evals.clear();
            self.ready.clear();
            self.pending.clear();
            self.job_slot.clear();
            self.timers.clear();
            self.failed.clear();
        }
    }

    /// Whether the broker is paused (`PauseEvalBroker`, plan Q96).
    #[must_use]
    pub fn paused(&self) -> bool {
        self.paused
    }

    /// Pauses or resumes handing out evaluations. A paused broker keeps
    /// accepting them, and acks and nacks still work.
    pub fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
    }

    /// Enqueues an evaluation. Returns `false`, and does nothing, if the
    /// broker is disabled or already holds an evaluation with this id.
    pub fn enqueue(&mut self, eval: impl Into<Arc<Evaluation>>) -> bool {
        self.enqueue_arc(eval.into())
    }

    fn enqueue_arc(&mut self, eval: Arc<Evaluation>) -> bool {
        if !self.enabled || self.evals.contains_key(&eval.id) {
            return false;
        }
        self.seq += 1;
        let delay = self.delay(&eval);
        let id = eval.id.clone();
        self.evals.insert(
            id.clone(),
            Tracked {
                eval,
                seq: self.seq,
                deliveries: 0,
                state: State::Pending,
            },
        );
        match delay {
            Some(delay) => self.wait(&id, delay, false),
            None => self.admit(&id),
        }
        true
    }

    /// How long `eval` waits before it may be scheduled: until `WaitUntil`
    /// if set, else for `Wait`.
    fn delay(&self, eval: &Evaluation) -> Option<Duration> {
        if !eval.wait_until.is_go_zero() {
            let secs = eval.wait_until.unix_secs();
            // An out-of-range nanosecond field is malformed; ignore it.
            let nanos = i32::try_from(eval.wait_until.nsec)
                .ok()
                .filter(|&n| n < 1_000_000_000)
                .unwrap_or(0);
            // Outside the calendar's range: long past means no wait, far
            // future means wait forever.
            let until = jiff::Timestamp::new(secs, nanos).unwrap_or(if secs < 0 {
                jiff::Timestamp::MIN
            } else {
                jiff::Timestamp::MAX
            });
            let left = self.clock.now().duration_until(until);
            return Duration::try_from(left).ok().filter(|d| !d.is_zero());
        }
        u64::try_from(eval.wait)
            .ok()
            .filter(|&ns| ns > 0)
            .map(Duration::from_nanos)
    }

    /// Takes the job's slot and makes `id` ready, or queues it behind the
    /// job's current evaluation.
    fn admit(&mut self, id: &str) {
        let Some(t) = self.evals.get_mut(id) else {
            return;
        };
        if let Some(job) = t.job() {
            if self.job_slot.contains_key(&job) {
                t.state = State::Pending;
                let key = t.queue_key();
                self.pending
                    .entry(job)
                    .or_default()
                    .insert(key, id.to_owned());
                return;
            }
            self.job_slot.insert(job, id.to_owned());
        }
        self.make_ready(id);
    }

    fn make_ready(&mut self, id: &str) {
        let Some(t) = self.evals.get_mut(id) else {
            return;
        };
        t.state = State::Ready;
        let key = t.queue_key();
        self.ready
            .entry(t.eval.r#type.clone())
            .or_default()
            .insert(key, id.to_owned());
    }

    fn wait(&mut self, id: &str, delay: Duration, holds_job: bool) {
        let due = self.clock.monotonic().saturating_add(delay);
        if let Some(t) = self.evals.get_mut(id) {
            t.state = State::Waiting { due, holds_job };
            self.timers.insert((due, t.seq, id.to_owned()));
        }
    }

    /// Delivers the best ready evaluation of the given scheduler types:
    /// highest priority, then first enqueued. Runs due timers first.
    pub fn dequeue(&mut self, schedulers: &[&str]) -> Option<Delivery> {
        self.tick();
        if self.paused {
            return None;
        }
        let (scheduler, key) = schedulers
            .iter()
            .filter_map(|s| {
                let (key, _) = self.ready.get(*s)?.first_key_value()?;
                Some((*s, *key))
            })
            .min_by_key(|&(_, key)| key)?;
        let queue = self.ready.get_mut(scheduler)?;
        let id = queue.remove(&key)?;
        if queue.is_empty() {
            self.ready.remove(scheduler);
        }

        let token = self.ids.generate().to_string();
        let due = self
            .clock
            .monotonic()
            .saturating_add(self.config.nack_timeout);
        let t = self.evals.get_mut(&id)?;
        t.deliveries += 1;
        t.state = State::Unacked {
            token: token.clone(),
            due,
        };
        self.timers.insert((due, t.seq, id));
        Some(Delivery {
            eval: Arc::clone(&t.eval),
            token,
        })
    }

    /// Takes `id` out of the unacked state if `token` matches.
    fn settle(&mut self, id: &str, token: &str) -> Result<(), AckError> {
        let t = self
            .evals
            .get(id)
            .ok_or_else(|| AckError::NotOutstanding(id.to_owned()))?;
        let State::Unacked {
            token: t_token,
            due,
        } = &t.state
        else {
            return Err(AckError::NotOutstanding(id.to_owned()));
        };
        if t_token != token {
            return Err(AckError::TokenMismatch(id.to_owned()));
        }
        self.timers.remove(&(*due, t.seq, id.to_owned()));
        Ok(())
    }

    /// Completes a delivery: the evaluation leaves the broker, and the next
    /// pending evaluation of its job becomes ready. Due timers run first, so
    /// a delivery past its nack timeout cannot be acked.
    ///
    /// # Errors
    /// [`AckError`] if `id` is not outstanding under `token`.
    pub fn ack(&mut self, id: &str, token: &str) -> Result<(), AckError> {
        self.tick();
        self.settle(id, token)?;
        self.remove(id);
        Ok(())
    }

    /// Gives a delivery back: the evaluation is delivered again after a
    /// delay, or goes to the failed list once it reached the delivery limit.
    /// Due timers run first, as for [`Broker::ack`].
    ///
    /// # Errors
    /// [`AckError`] if `id` is not outstanding under `token`.
    pub fn nack(&mut self, id: &str, token: &str) -> Result<(), AckError> {
        self.tick();
        self.settle(id, token)?;
        self.redeliver(id);
        Ok(())
    }

    /// The token of `id`'s current delivery, if it is unacked.
    #[must_use]
    pub fn outstanding(&self, id: &str) -> Option<&str> {
        match &self.evals.get(id)?.state {
            State::Unacked { token, .. } => Some(token),
            _ => None,
        }
    }

    fn redeliver(&mut self, id: &str) {
        let Some(t) = self.evals.get(id) else {
            return;
        };
        if t.deliveries >= self.config.delivery_limit {
            if let Some(eval) = self.remove(id) {
                self.failed.push(eval);
            }
            return;
        }
        let delay = if t.deliveries <= 1 {
            self.config.initial_redelivery_delay
        } else {
            self.config.subsequent_redelivery_delay
        };
        self.wait(id, delay, true);
    }

    /// Drops `id` and passes its job's slot on.
    fn remove(&mut self, id: &str) -> Option<Arc<Evaluation>> {
        let t = self.evals.remove(id)?;
        if let Some(job) = t.job()
            && self.job_slot.get(&job).is_some_and(|holder| holder == id)
        {
            self.job_slot.remove(&job);
            let next = self.pending.get_mut(&job).and_then(BTreeMap::pop_first);
            if self.pending.get(&job).is_some_and(BTreeMap::is_empty) {
                self.pending.remove(&job);
            }
            if let Some((_, next)) = next {
                self.job_slot.insert(job, next.clone());
                self.make_ready(&next);
            }
        }
        Some(t.eval)
    }

    /// Drops evaluation `id`, deleted from the state, whatever its state
    /// here (jobs HTTP API plan Q128): it is never delivered again, its
    /// job's slot passes on, and a failed one is not reported. An unacked
    /// delivery of it can no longer be acked.
    pub fn forget(&mut self, id: &str) {
        self.failed.retain(|e| e.id != id);
        let Some(t) = self.evals.get(id) else {
            return;
        };
        let key = t.queue_key();
        match &t.state {
            // A queue left empty goes.
            State::Ready => {
                let scheduler = &t.eval.r#type;
                if self.ready.get_mut(scheduler).is_some_and(|queue| {
                    queue.remove(&key);
                    queue.is_empty()
                }) {
                    self.ready.remove(scheduler);
                }
            }
            State::Pending => {
                if let Some(job) = t.job().filter(|job| {
                    self.pending.get_mut(job).is_some_and(|queue| {
                        queue.remove(&key);
                        queue.is_empty()
                    })
                }) {
                    self.pending.remove(&job);
                }
            }
            State::Waiting { due, .. } | State::Unacked { due, .. } => {
                let timer = (*due, t.seq, id.to_owned());
                self.timers.remove(&timer);
            }
        }
        self.remove(id);
    }

    /// Runs every timer that is due: unacked deliveries past the nack
    /// timeout count as nacks, and waiting evaluations become ready (or
    /// pending behind their job).
    pub fn tick(&mut self) {
        let now = self.clock.monotonic();
        while let Some((due, seq, id)) = self.timers.pop_first() {
            if due > now {
                self.timers.insert((due, seq, id));
                break;
            }
            match self.evals.get(&id).map(|t| t.state.clone()) {
                Some(State::Unacked { .. }) => self.redeliver(&id),
                Some(State::Waiting {
                    holds_job: true, ..
                }) => self.make_ready(&id),
                Some(State::Waiting { .. }) => self.admit(&id),
                _ => {}
            }
        }
    }

    /// When [`Broker::tick`] next has work, in monotonic clock time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        self.timers.first().map(|(due, _, _)| *due)
    }

    /// Takes the evaluations that reached the delivery limit. The leader
    /// marks them failed.
    pub fn take_failed(&mut self) -> Vec<Arc<Evaluation>> {
        std::mem::take(&mut self.failed)
    }

    /// Counts by state, with the ready and unacked counts by scheduler type.
    #[must_use]
    pub fn stats(&self) -> BrokerStats {
        let mut stats = self.totals();
        for t in self.evals.values() {
            let unacked = match t.state {
                State::Ready => false,
                State::Unacked { .. } => true,
                State::Waiting { .. } | State::Pending => continue,
            };
            let counts = stats.by_scheduler.entry(t.eval.r#type.clone()).or_default();
            if unacked {
                counts.1 += 1;
            } else {
                counts.0 += 1;
            }
        }
        stats
    }

    /// Counts by state only (`by_scheduler` stays empty): no allocation,
    /// for callers under the leader lock such as the metrics route.
    #[must_use]
    pub fn totals(&self) -> BrokerStats {
        let mut stats = BrokerStats::default();
        for t in self.evals.values() {
            *match t.state {
                State::Waiting { .. } => &mut stats.total_waiting,
                State::Pending => &mut stats.total_pending,
                State::Ready => &mut stats.total_ready,
                State::Unacked { .. } => &mut stats.total_unacked,
            } += 1;
        }
        stats
    }
}
