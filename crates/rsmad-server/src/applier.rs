//! The plan queue and the plan applier (spec 05 §3, STS-4; scheduler plan
//! Q36, Q37).
//!
//! Workers plan on snapshots without locks, so two plans can claim the
//! same room. The leader serves submitted plans from a [`PlanQueue`],
//! higher evaluation priority first, then in submission order, and
//! [`apply`] checks each against the latest state before it is committed:
//!
//! - a node that gets new allocations must exist, be `ready`, and take
//!   them next to its live allocations, without those the plan stops
//!   ([`node_takes`]); a node that fails loses all its new allocations,
//!   and the result names it with the reason and carries the state index
//!   as `refresh_index`, so the worker plans again on fresher state;
//! - with `all_at_once`, any rejection rejects the whole plan;
//! - stops, in-place updates and marks of allocations the state no longer
//!   has are dropped; the others are committed as planned. Eligibility and
//!   drains are not checked again.
//!
//! An allocation is new when its `CreateIndex` is 0: the FSM sets it when
//! the allocation is first committed.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet};

use rsmad_scheduler::verify::node_takes;
use rsmad_state::State;
use rsmad_structs::Allocation;

use crate::leader::NODE_READY;
use crate::plan_request::PlanRequest;

/// Rejection reason: the node is not in the state.
pub const REJECT_NO_NODE: &str = "node not found";
/// Rejection reason: the node is not `ready`.
pub const REJECT_NOT_READY: &str = "node is not ready";

/// A submitted plan's place in the queue and its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ticket(pub u64);

/// What the applier lets through.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlanResult {
    /// The part of the plan to commit.
    pub committed: PlanRequest,
    /// Rejected nodes and why.
    pub rejected: Vec<(String, String)>,
    /// When something was rejected: the state index it was checked at.
    pub refresh_index: Option<u64>,
}

/// Checks `plan` against `state`. See the module docs.
#[must_use]
pub fn apply(state: &State, mut plan: PlanRequest) -> PlanResult {
    for list in plan.stop.values_mut() {
        list.retain(|a| state.alloc(&a.id).is_some());
    }
    for list in plan.upsert.values_mut() {
        list.retain(|a| is_new(a) || state.alloc(&a.id).is_some());
    }
    let mut rejected = Vec::new();
    for (node_id, list) in &plan.upsert {
        let adding: Vec<&Allocation> = list.iter().filter(|a| is_new(a)).collect();
        if adding.is_empty() {
            continue;
        }
        let reason = match state.node(node_id) {
            None => Some(REJECT_NO_NODE.to_owned()),
            Some(n) if n.status != NODE_READY => Some(REJECT_NOT_READY.to_owned()),
            Some(n) => {
                let stopping: HashSet<&str> = plan
                    .stop
                    .get(node_id)
                    .into_iter()
                    .flatten()
                    .map(|a| a.id.as_str())
                    .collect();
                let live: Vec<&Allocation> = state
                    .allocs_by_node(node_id)
                    .filter(|a| !stopping.contains(a.id.as_str()))
                    .map(AsRef::as_ref)
                    .collect();
                node_takes(n, &live, &adding).err()
            }
        };
        if let Some(reason) = reason {
            rejected.push((node_id.clone(), reason));
        }
    }
    if !rejected.is_empty() {
        if plan.all_at_once {
            plan.upsert.clear();
            plan.stop.clear();
            plan.deployment = None;
            plan.cancel_deployment = None;
        } else {
            for (node_id, _) in &rejected {
                if let Some(list) = plan.upsert.get_mut(node_id) {
                    list.retain(|a| !is_new(a));
                }
            }
        }
    }
    plan.stop.retain(|_, l| !l.is_empty());
    plan.upsert.retain(|_, l| !l.is_empty());
    let refresh_index = (!rejected.is_empty()).then(|| state.index());
    PlanResult {
        committed: plan,
        rejected,
        refresh_index,
    }
}

fn is_new(a: &Allocation) -> bool {
    a.create_index == 0
}

/// Plans waiting for the applier. See the module docs.
#[derive(Debug, Default)]
pub struct PlanQueue {
    heap: BinaryHeap<Queued>,
    next: u64,
}

#[derive(Debug)]
struct Queued {
    priority: i64,
    ticket: Ticket,
    plan: PlanRequest,
}

impl Queued {
    fn key(&self) -> (i64, Reverse<Ticket>) {
        (self.priority, Reverse(self.ticket))
    }
}

impl PartialEq for Queued {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Queued {}

impl PartialOrd for Queued {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Queued {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

impl PlanQueue {
    /// A new ticket, for a write that does not queue (never reused, also
    /// after [`Self::clear`]).
    pub fn ticket(&mut self) -> Ticket {
        self.next += 1;
        Ticket(self.next)
    }

    /// Queues `plan`; its ticket names it until its commit.
    pub fn push(&mut self, plan: PlanRequest) -> Ticket {
        let ticket = self.ticket();
        self.heap.push(Queued {
            priority: plan.priority,
            ticket,
            plan,
        });
        ticket
    }

    /// The next plan: highest priority, then oldest.
    pub fn pop(&mut self) -> Option<(Ticket, PlanRequest)> {
        self.heap.pop().map(|q| (q.ticket, q.plan))
    }

    /// Plans waiting.
    #[must_use]
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// Whether no plan waits.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Whether the plan of `ticket` waits here.
    #[must_use]
    pub fn contains(&self, ticket: Ticket) -> bool {
        self.heap.iter().any(|q| q.ticket == ticket)
    }

    /// Drops every waiting plan.
    pub fn clear(&mut self) {
        self.heap.clear();
    }
}
