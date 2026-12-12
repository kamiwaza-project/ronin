//! What a write does to the state (spec 05 §2; jobs HTTP API plan Q23,
//! Task 18).
//!
//! Each [`Write`] is applied by [`apply`], a pure function over a state
//! transaction at the write's Raft index. The local log applies writes
//! with it today; the FSM handlers call the same function once the FSM
//! message types are documented (FSM-1). [`report`] then tells the leader
//! what was committed.
//!
//! Index stamping (from the recordings, plan Q23): every object a write
//! creates or changes gets `ModifyIndex` = the write's index; a new one
//! also gets `CreateIndex`. An allocation's `AllocModifyIndex` is set on
//! creation and whenever its desired status, description or transition
//! changes; client updates leave it.

use std::sync::Arc;

use ronin_state::{State, Txn};
use ronin_structs::{Allocation, Deployment, Evaluation, Job, Node};

use crate::Leader;
use crate::applier::{PlanResult, Ticket};
use crate::eval_writes::EvalWrites;
use crate::leader::Outbox;
use crate::summary::refresh;

/// Evaluation status: replaced by a newer one of its job.
pub const EVAL_CANCELED: &str = "canceled";
/// Evaluation status: could not be processed.
pub const EVAL_FAILED: &str = "failed";
/// Deployment status of a cancelled deployment (as the scheduler's
/// terminal statuses spell it).
pub const DEPLOYMENT_CANCELLED: &str = "cancelled";
/// Description of a deployment the scheduler cancelled (provisional;
/// scheduler plan Q41).
pub const DESC_DEPLOYMENT_CANCELLED: &str = "Cancelled by the scheduler";

/// One write: the unit the log applies at one index.
#[derive(Debug, Clone, PartialEq)]
pub enum Write {
    /// An applied plan.
    Plan(Ticket, PlanResult),
    /// A scheduler run's evaluation writes.
    Evals(Ticket, EvalWrites),
    /// Blocked evaluations replaced by a newer one: written as canceled.
    Cancel(Vec<Arc<Evaluation>>),
    /// Evaluations that reached the delivery limit: written as failed.
    Failed(Vec<Arc<Evaluation>>),
}

/// What a write changed, for [`report`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Applied {
    /// The leader's tickets this write commits.
    pub tickets: Vec<Ticket>,
    /// Evaluations written.
    pub evals: Vec<Arc<Evaluation>>,
    /// Jobs written.
    pub jobs: Vec<Arc<Job>>,
    /// Jobs removed, as `(namespace, id)`.
    pub removed_jobs: Vec<(String, String)>,
    /// Nodes written.
    pub nodes: Vec<Arc<Node>>,
}

/// Why a write could not be applied.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommitError {
    /// The write names an object the state does not have.
    #[error("{what} {id} not found")]
    NotFound {
        /// The kind of object.
        what: &'static str,
        /// Its ID.
        id: String,
    },
}

/// Applies `write` to `txn` at its index, at `now` (Unix nanoseconds).
///
/// # Errors
/// [`CommitError`] when the write cannot be applied; the transaction must
/// then not be committed.
pub fn apply(txn: &mut Txn<'_>, write: Write, now: i64) -> Result<Applied, CommitError> {
    let index = txn.index();
    let mut applied = Applied::default();
    let mut allocs_written: Vec<(String, String)> = Vec::new();
    match write {
        Write::Plan(ticket, result) => {
            plan(txn, result, &mut applied, &mut allocs_written);
            applied.tickets.push(ticket);
        }
        Write::Evals(ticket, writes) => {
            for e in std::iter::once(writes.update).chain(writes.create) {
                applied.evals.push(eval(txn, e));
            }
            applied.tickets.push(ticket);
        }
        Write::Cancel(evals) => end(txn, &evals, EVAL_CANCELED, now, &mut applied),
        Write::Failed(evals) => end(txn, &evals, EVAL_FAILED, now, &mut applied),
    }
    debug_assert_eq!(txn.index(), index);
    // Every job whose allocations or evaluations changed gets its summary
    // and status refreshed (plan Q29, Q30).
    let mut touched: Vec<(String, String)> = applied
        .evals
        .iter()
        .map(|e| (e.namespace.clone(), e.job_id.clone()))
        .chain(allocs_written)
        .collect();
    touched.sort();
    touched.dedup();
    for (namespace, id) in touched {
        applied.jobs.extend(refresh(txn, &namespace, &id));
    }
    Ok(applied)
}

fn plan(
    txn: &mut Txn<'_>,
    result: PlanResult,
    applied: &mut Applied,
    allocs_written: &mut Vec<(String, String)>,
) {
    let request = result.committed;
    for a in request
        .upsert
        .into_values()
        .flatten()
        .chain(request.stop.into_values().flatten())
    {
        allocs_written.push((a.namespace.clone(), a.job_id.clone()));
        alloc(txn, a);
    }
    if let Some(d) = request.deployment {
        deployment(txn, d);
    }
    if let Some(id) = request.cancel_deployment
        && let Some(d) = txn.state().deployment(&id).map(|d| d.as_ref().clone())
    {
        deployment(
            txn,
            Deployment {
                status: DEPLOYMENT_CANCELLED.to_owned(),
                status_description: DESC_DEPLOYMENT_CANCELLED.to_owned(),
                ..d
            },
        );
    }
    for e in request.evals {
        applied.evals.push(eval(txn, e));
    }
}

/// Writes `a` with its indexes stamped.
fn alloc(txn: &mut Txn<'_>, mut a: Allocation) {
    let index = txn.index();
    match txn.state().alloc(&a.id) {
        None => {
            a.create_index = index;
            a.alloc_modify_index = index;
        }
        Some(old) => {
            a.create_index = old.create_index;
            a.alloc_modify_index = if desired_changed(old, &a) {
                index
            } else {
                old.alloc_modify_index
            };
        }
    }
    a.modify_index = index;
    txn.upsert_alloc(a);
}

fn desired_changed(old: &Allocation, new: &Allocation) -> bool {
    old.desired_status != new.desired_status
        || old.desired_description != new.desired_description
        || old.desired_transition != new.desired_transition
}

/// Writes `e` with its indexes stamped; returns it as written.
fn eval(txn: &mut Txn<'_>, mut e: Evaluation) -> Arc<Evaluation> {
    let index = txn.index();
    e.create_index = created(txn.state().eval(&e.id).map(|o| o.create_index), index);
    e.modify_index = index;
    let e = Arc::new(e);
    txn.upsert_eval(Arc::clone(&e));
    e
}

fn deployment(txn: &mut Txn<'_>, mut d: Deployment) {
    let index = txn.index();
    d.create_index = created(txn.state().deployment(&d.id).map(|o| o.create_index), index);
    d.modify_index = index;
    txn.upsert_deployment(d);
}

/// An object's `CreateIndex`: kept if it exists, else `index`.
fn created(existing: Option<u64>, index: u64) -> u64 {
    existing.unwrap_or(index)
}

/// Writes `evals` with `status`, as the state has them.
fn end(
    txn: &mut Txn<'_>,
    evals: &[Arc<Evaluation>],
    status: &str,
    now: i64,
    applied: &mut Applied,
) {
    for e in evals {
        let current = latest(txn.state(), e);
        let ended = Evaluation {
            status: status.to_owned(),
            modify_time: now,
            ..current
        };
        applied.evals.push(eval(txn, ended));
    }
}

/// The state's copy of `e`, or `e` itself.
fn latest(state: &State, e: &Evaluation) -> Evaluation {
    state
        .eval(&e.id)
        .map_or_else(|| e.clone(), |c| c.as_ref().clone())
}

/// Tells `leader` what a write committed at `index` changed: the tickets'
/// outcomes, then the evaluations, jobs and nodes. Tickets the leader no
/// longer waits for are ignored.
pub fn report(leader: &mut Leader, applied: &Applied, index: u64) {
    for &t in &applied.tickets {
        leader.committed(t, index);
    }
    for e in &applied.evals {
        leader.eval_committed(Arc::clone(e), index);
    }
    for j in &applied.jobs {
        leader.job_committed(Arc::clone(j), index);
    }
    for (namespace, id) in &applied.removed_jobs {
        leader.job_removed(namespace, id, index);
    }
    for n in &applied.nodes {
        leader.node_committed(n, index);
    }
}

/// The writes of `outbox`, in the order of its fields.
#[must_use]
pub fn writes_of(outbox: Outbox) -> Vec<Write> {
    let mut writes = Vec::new();
    if !outbox.cancel.is_empty() {
        writes.push(Write::Cancel(outbox.cancel));
    }
    if !outbox.failed.is_empty() {
        writes.push(Write::Failed(outbox.failed));
    }
    writes.extend(outbox.plans.into_iter().map(|(t, r)| Write::Plan(t, r)));
    writes.extend(outbox.evals.into_iter().map(|(t, w)| Write::Evals(t, w)));
    writes
}
