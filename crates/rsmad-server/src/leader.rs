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
//! While leading, the server reports what the FSM commits:
//!
//! - [`Leader::eval_committed`] routes an evaluation by its status;
//! - [`Leader::node_committed`] releases the blocked evaluations a ready,
//!   eligible node may help;
//! - [`Leader::unblock`] does the same for any capacity change of a class;
//! - [`Leader::job_removed`] stops tracking a deregistered job.
//!
//! Some outcomes need a Raft write: blocked evaluations replaced by a newer
//! one of their job are cancelled, and evaluations past the broker's
//! delivery limit are failed. The leader does not write; it collects them in
//! an [`Outbox`] for the caller to apply.
//!
//! The leader is synchronous and does no I/O; [`crate::runtime`] runs it.

use std::sync::Arc;

use rsmad_core::{Clock, IdGen};
use rsmad_state::State;
use rsmad_structs::{Evaluation, Node};

use crate::{BlockedEvals, Broker, BrokerConfig};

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
}

impl Leader {
    /// A leader that does not lead yet.
    #[must_use]
    pub fn new(config: BrokerConfig, clock: Arc<dyn Clock>, ids: Arc<dyn IdGen>) -> Self {
        Self {
            broker: Broker::new(config, clock, ids),
            blocked: BlockedEvals::new(),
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
        let mut evals: Vec<&Arc<Evaluation>> = state
            .evals()
            .filter(|e| e.status == EVAL_PENDING || e.status == EVAL_BLOCKED)
            .collect();
        evals.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
        for eval in evals {
            self.eval_committed(Arc::clone(eval));
        }
    }

    /// Stops leading: disables the broker and the tracker, which drops
    /// everything in them, including the outbox.
    pub fn revoke(&mut self) {
        self.broker.set_enabled(false);
        self.blocked.set_enabled(false);
    }

    /// Routes a committed evaluation. A pending one goes to the broker. A
    /// blocked one goes to the tracker, or to the broker right away if it
    /// missed a change it can use. Any other status ends the evaluation; if
    /// it was its job's blocked evaluation, it is no longer tracked.
    ///
    /// Does nothing when not leading.
    pub fn eval_committed(&mut self, eval: impl Into<Arc<Evaluation>>) {
        let eval = eval.into();
        if !self.is_leader() {
            return;
        }
        match eval.status.as_str() {
            EVAL_PENDING => {
                self.broker.enqueue(eval);
            }
            EVAL_BLOCKED => {
                if let Some(released) = self.blocked.block(eval) {
                    self.broker.enqueue(released);
                }
            }
            _ => {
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
            self.broker.enqueue(eval);
        }
        n
    }

    /// The job was deregistered: its blocked evaluation, if any, is no
    /// longer tracked.
    pub fn job_removed(&mut self, namespace: &str, job_id: &str) {
        self.blocked.untrack(namespace, job_id);
    }

    /// Takes the Raft writes collected so far.
    pub fn take_outbox(&mut self) -> Outbox {
        Outbox {
            cancel: self.blocked.take_duplicates(),
            failed: self.broker.take_failed(),
        }
    }

    /// The broker, for workers and timers.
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
