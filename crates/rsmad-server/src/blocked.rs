//! Blocked evaluations (spec 05 §3).
//!
//! A scheduler that cannot place everything creates a blocked evaluation.
//! The leader tracks it here until capacity may have appeared: a node of a
//! class the evaluation could use changed. Then it is released, and the
//! leader puts it back in the [`Broker`](crate::Broker).
//!
//! An evaluation lists the computed node classes it found eligible or
//! ineligible (`ClassEligibility`). A change to a class it marked eligible,
//! or to a class it never saw, releases it; a class it marked ineligible
//! does not. An evaluation that escaped computed classes
//! (`EscapedComputedClass`) depends on more than the class, so any change
//! releases it.
//!
//! No unblock is lost: the tracker remembers the Raft index of the last
//! change per class. An evaluation computed against a state older than a
//! relevant change (`SnapshotIndex`) is released as soon as it is blocked.
//!
//! Each job has at most one blocked evaluation. A newer one (higher
//! `SnapshotIndex`, or the later one on a tie) replaces the older, which goes
//! to the duplicates list for the leader to cancel.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use rsmad_structs::Evaluation;

type JobKey = (String, String);

/// Counts for metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockedStats {
    /// Blocked evaluations.
    pub total_blocked: usize,
    /// Of those, the ones that escaped computed classes.
    pub total_escaped: usize,
}

/// The blocked evaluations, at most one per job. See the module docs.
#[derive(Debug, Default)]
pub struct BlockedEvals {
    enabled: bool,
    blocked: HashMap<JobKey, Arc<Evaluation>>,
    /// Raft index of the last change per node class.
    class_changed: BTreeMap<String, u64>,
    /// Raft index of the last change to any class.
    any_changed: u64,
    duplicates: Vec<Arc<Evaluation>>,
}

fn job_key(eval: &Evaluation) -> JobKey {
    (eval.namespace.clone(), eval.job_id.clone())
}

/// Whether a change to `class` may let `eval` place more.
fn wants(eval: &Evaluation, class: &str) -> bool {
    eval.escaped_computed_class
        || eval
            .class_eligibility
            .as_ref()
            .and_then(|m| m.get(class))
            .is_none_or(|&eligible| eligible)
}

impl BlockedEvals {
    /// A disabled tracker. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the tracker accepts evaluations.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Enables or disables the tracker. Disabling (on losing leadership)
    /// drops everything; the next leader blocks them again from its state.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            *self = Self::default();
        }
    }

    /// Blocks `eval`. Returns it right away, to go back to the broker, if a
    /// class it can use changed after its snapshot. Returns `None` when it
    /// is tracked, replaced by a newer evaluation of its job, or the
    /// tracker is disabled.
    pub fn block(&mut self, eval: impl Into<Arc<Evaluation>>) -> Option<Arc<Evaluation>> {
        self.block_arc(eval.into())
    }

    fn block_arc(&mut self, eval: Arc<Evaluation>) -> Option<Arc<Evaluation>> {
        if !self.enabled {
            return None;
        }
        if self.missed_change(&eval) {
            return Some(eval);
        }
        let key = job_key(&eval);
        match self.blocked.get(&key) {
            Some(old) if old.snapshot_index > eval.snapshot_index => {
                self.duplicates.push(eval);
            }
            _ => {
                if let Some(old) = self.blocked.insert(key, eval) {
                    self.duplicates.push(old);
                }
            }
        }
        None
    }

    /// Whether something `eval` could use changed after its snapshot.
    fn missed_change(&self, eval: &Evaluation) -> bool {
        let after = |index: u64| index > eval.snapshot_index;
        if eval.escaped_computed_class {
            return after(self.any_changed);
        }
        self.class_changed
            .iter()
            .any(|(class, &index)| after(index) && wants(eval, class))
    }

    /// A node of `class` changed at Raft `index` (registered, became ready
    /// or eligible, or freed capacity). Returns the evaluations to put back
    /// in the broker.
    pub fn unblock(&mut self, class: &str, index: u64) -> Vec<Arc<Evaluation>> {
        if !self.enabled {
            return Vec::new();
        }
        let last = self.class_changed.entry(class.to_owned()).or_default();
        *last = (*last).max(index);
        self.any_changed = self.any_changed.max(index);

        let keys: Vec<JobKey> = self
            .blocked
            .iter()
            .filter(|(_, e)| wants(e, class))
            .map(|(k, _)| k.clone())
            .collect();
        keys.iter().filter_map(|k| self.blocked.remove(k)).collect()
    }

    /// Stops tracking the job's blocked evaluation (the job was
    /// deregistered, or a later evaluation placed it) and returns it.
    pub fn untrack(&mut self, namespace: &str, job_id: &str) -> Option<Arc<Evaluation>> {
        self.blocked
            .remove(&(namespace.to_owned(), job_id.to_owned()))
    }

    /// The job's blocked evaluation.
    #[must_use]
    pub fn get(&self, namespace: &str, job_id: &str) -> Option<&Arc<Evaluation>> {
        self.blocked.get(&(namespace.to_owned(), job_id.to_owned()))
    }

    /// Takes the evaluations replaced by a newer one of the same job. The
    /// leader cancels them.
    pub fn take_duplicates(&mut self) -> Vec<Arc<Evaluation>> {
        std::mem::take(&mut self.duplicates)
    }

    /// Counts for metrics.
    #[must_use]
    pub fn stats(&self) -> BlockedStats {
        BlockedStats {
            total_blocked: self.blocked.len(),
            total_escaped: self
                .blocked
                .values()
                .filter(|e| e.escaped_computed_class)
                .count(),
        }
    }
}
