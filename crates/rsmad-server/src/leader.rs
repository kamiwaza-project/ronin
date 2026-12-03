//! The leader's evaluation pipeline (spec 05 §3, spec 03 §3).
//!
//! [`Leader`] owns the [`Broker`] and the [`BlockedEvals`] tracker. Both
//! exist only while this server leads:
//!
//! - [`Leader::establish`] enables them and fills them from the committed
//!   state. Pending evaluations go to the broker; blocked evaluations go to
//!   the tracker.
//! - [`Leader::revoke`] disables them and drops everything. The next leader
//!   fills its own from its state.
//!
//! While leading, the server reports what the FSM commits, with its Raft
//! index, after the commit is applied to the state store:
//!
//! - [`Leader::eval_committed`] routes an evaluation by its status. Reports
//!   at or below the index [`Leader::establish`] started from are already in
//!   its state and are ignored;
//! - [`Leader::node_committed`] releases the blocked evaluations a ready,
//!   eligible node may help;
//! - [`Leader::unblock`] does the same for any capacity change of a class;
//! - [`Leader::job_removed`] stops tracking a deregistered job.
//!
//! Workers ack through [`Leader::ack`] and nack through [`Leader::nack`].
//! A blocked evaluation released while a worker still holds it (the worker's
//! own re-block was committed before its ack) is enqueued again after the
//! ack, so the release is not lost.
//!
//! An evaluation that ends while it is in the broker stays there: the
//! scheduler sees its status when it runs and does nothing.
//!
//! Some outcomes need a Raft write: blocked evaluations replaced by a newer
//! one of their job are cancelled, and evaluations past the broker's
//! delivery limit are failed. The leader does not write; it collects them in
//! an [`Outbox`] for the caller to apply.
//!
//! The leader is synchronous and does no I/O; [`crate::runtime`] runs it.

use std::collections::BTreeMap;
use std::sync::Arc;

use rsmad_core::{Clock, IdGen};
use rsmad_state::State;
use rsmad_structs::{Evaluation, Node};

use crate::{AckError, BlockedEvals, Broker, BrokerConfig};

/// Evaluation status: waiting for a scheduler.
pub const EVAL_PENDING: &str = "pending";
/// Evaluation status: waiting for capacity.
pub const EVAL_BLOCKED: &str = "blocked";
/// Node status: ready to run work.
pub const NODE_READY: &str = "ready";
/// Node scheduling eligibility: accepts new placements.
pub const NODE_ELIGIBLE: &str = "eligible";

/// Raft writes the leader wants applied.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outbox {
    /// Blocked evaluations replaced by a newer one of their job. They are
    /// written back as canceled.
    pub cancel: Vec<Arc<Evaluation>>,
    /// Evaluations that reached the broker's delivery limit. They are
    /// written back as failed.
    pub failed: Vec<Arc<Evaluation>>,
}

impl Outbox {
    /// Whether there is nothing to write.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cancel.is_empty() && self.failed.is_empty()
    }
}

/// The leader's broker and blocked-evaluation tracker. See the module docs.
#[derive(Debug)]
pub struct Leader {
    broker: Broker,
    blocked: BlockedEvals,
    /// Released while unacked in the broker; enqueued again after the ack.
    deferred: BTreeMap<String, Arc<Evaluation>>,
    /// Raft index of the state the leader was established from.
    established_at: u64,
}

impl Leader {
    /// A leader that does not lead yet.
    #[must_use]
    pub fn new(config: BrokerConfig, clock: Arc<dyn Clock>, ids: Arc<dyn IdGen>) -> Self {
        Self {
            broker: Broker::new(config, clock, ids),
            blocked: BlockedEvals::new(),
            deferred: BTreeMap::new(),
            established_at: 0,
        }
    }

    /// Whether this server leads.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.broker.enabled()
    }

    /// Starts leading from the committed `state`: enables the broker and
    /// the tracker, and puts every pending and blocked evaluation in them,
    /// oldest first (`CreateIndex`, then id). Calling it while leading
    /// starts over.
    pub fn establish(&mut self, state: &State) {
        self.revoke();
        self.broker.set_enabled(true);
        self.blocked.set_enabled(true);
        self.established_at = state.index();
        let mut evals: Vec<&Arc<Evaluation>> = state
            .evals()
            .filter(|e| e.status == EVAL_PENDING || e.status == EVAL_BLOCKED)
            .collect();
        evals.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
        for eval in evals {
            self.route(Arc::clone(eval));
        }
    }

    /// Stops leading: disables the broker and the tracker, which drops
    /// everything in them, including the outbox.
    pub fn revoke(&mut self) {
        self.broker.set_enabled(false);
        self.blocked.set_enabled(false);
        self.deferred.clear();
        self.established_at = 0;
    }

    /// Routes an evaluation committed at Raft `index`. A pending one goes
    /// to the broker. A blocked one goes to the tracker, or to the broker
    /// right away if it missed a change it can use. Any other status ends
    /// the evaluation; if it was its job's blocked evaluation, it is no
    /// longer tracked.
    ///
    /// Does nothing when not leading, or when `index` is not after the state
    /// the leader was established from (that state already has it).
    pub fn eval_committed(&mut self, eval: impl Into<Arc<Evaluation>>, index: u64) {
        if self.is_leader() && index > self.established_at {
            self.route(eval.into());
        }
    }

    fn route(&mut self, eval: Arc<Evaluation>) {
        match eval.status.as_str() {
            EVAL_PENDING => {
                self.broker.enqueue(eval);
            }
            EVAL_BLOCKED => {
                if let Some(released) = self.blocked.block(eval) {
                    self.release(released);
                }
            }
            _ => {
                self.deferred.remove(&eval.id);
                if self
                    .blocked
                    .get(&eval.namespace, &eval.job_id)
                    .is_some_and(|b| b.id == eval.id)
                {
                    self.blocked.untrack(&eval.namespace, &eval.job_id);
                }
            }
        }
    }

    /// Reports a committed node at Raft `index`. A ready, eligible node may
    /// have room, so the evaluations blocked on its computed class are
    /// released to the broker. Returns how many.
    pub fn node_committed(&mut self, node: &Node, index: u64) -> usize {
        if node.status == NODE_READY && node.scheduling_eligibility == NODE_ELIGIBLE {
            self.unblock(&node.computed_class, index)
        } else {
            0
        }
    }

    /// Capacity of computed `class` changed at Raft `index` (for example an
    /// allocation stopped). Releases the evaluations that can use it to the
    /// broker and returns how many.
    pub fn unblock(&mut self, class: &str, index: u64) -> usize {
        let released = self.blocked.unblock(class, index);
        let n = released.len();
        for eval in released {
            self.release(eval);
        }
        n
    }

    /// Puts a released blocked evaluation in the broker. If a worker holds
    /// it unacked, it runs again after the ack; if it is otherwise still in
    /// the broker, it runs anyway.
    fn release(&mut self, eval: Arc<Evaluation>) {
        if self.broker.outstanding(&eval.id).is_some() {
            self.deferred.insert(eval.id.clone(), eval);
        } else {
            self.broker.enqueue(eval);
        }
    }

    /// Acks a delivery (see [`Broker::ack`]). A release deferred while it
    /// was unacked is enqueued now.
    ///
    /// # Errors
    /// As [`Broker::ack`].
    pub fn ack(&mut self, id: &str, token: &str) -> Result<(), AckError> {
        self.broker.ack(id, token)?;
        if let Some(eval) = self.deferred.remove(id) {
            self.broker.enqueue(eval);
        }
        Ok(())
    }

    /// Nacks a delivery (see [`Broker::nack`]). The redelivery sees the
    /// latest state, so a deferred release is dropped.
    ///
    /// # Errors
    /// As [`Broker::nack`].
    pub fn nack(&mut self, id: &str, token: &str) -> Result<(), AckError> {
        self.broker.nack(id, token)?;
        self.deferred.remove(id);
        Ok(())
    }

    /// The job was deregistered: its blocked evaluation, if any, is no
    /// longer tracked.
    pub fn job_removed(&mut self, namespace: &str, job_id: &str) {
        self.blocked.untrack(namespace, job_id);
    }

    /// Takes the Raft writes collected so far.
    pub fn take_outbox(&mut self) -> Outbox {
        let failed = self.broker.take_failed();
        for eval in &failed {
            self.deferred.remove(&eval.id);
        }
        Outbox {
            cancel: self.blocked.take_duplicates(),
            failed,
        }
    }

    /// The broker, for dequeues and timers. Ack and nack through the leader.
    pub fn broker_mut(&mut self) -> &mut Broker {
        &mut self.broker
    }

    /// The broker.
    #[must_use]
    pub fn broker(&self) -> &Broker {
        &self.broker
    }

    /// The blocked-evaluation tracker.
    #[must_use]
    pub fn blocked(&self) -> &BlockedEvals {
        &self.blocked
    }
}
