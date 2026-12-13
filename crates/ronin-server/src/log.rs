//! The log writes go through (spec 05 §2; jobs HTTP API plan Q31).
//!
//! [`Log`] is what the API and the leader write through. [`LocalLog`] is
//! the in-memory log of a dev agent: it owns the state store, applies each
//! write with [`commit::apply`] at the state's index + 1, one at a time, and
//! reports it to the leader with [`commit::report`] before the next write,
//! so the leader sees commits in index order. It plays the roles the
//! runtime gives the Raft writer (taking the leader's outbox,
//! [`LocalLog::run_outbox`]) and the FSM hook (reporting commits). A Raft
//! log replaces it once the FSM message types are documented.
//!
//! A write whose apply fails is not committed. The log halts (plan Q31,
//! FSM-2) when a write from the leader's outbox fails, or when a server
//! task it serves ends while the server is not stopping
//! ([`LocalLog::halt_when_done`]): every later write is refused with the
//! first reason, and the agent exits.

use std::fmt::Debug;
use std::sync::{Arc, Mutex, PoisonError};

use ronin_core::{Clock, IdGen};
use ronin_state::{StateReader, StateStore};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::LeaderHandle;
use crate::commit::{self, Applied, CommitError, Write};
use crate::worker::BoxFuture;

/// Why a write was not committed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LogError {
    /// The log takes no writes (a read-only log, or a halted one).
    #[error("the log halted: {0}")]
    Halted(String),
    /// This write failed.
    #[error("the write failed: {0}")]
    Commit(#[from] CommitError),
}

/// Where writes go.
pub trait Log: Send + Sync + Debug {
    /// Commits `write`; returns its index and what it changed.
    fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>>;
    /// The committed state.
    fn reader(&self) -> StateReader;
}

/// The in-memory log of a dev agent. See the module docs.
#[derive(Debug)]
pub struct LocalLog {
    store: Mutex<StateStore>,
    reader: StateReader,
    handle: LeaderHandle,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGen>,
    halt: watch::Sender<Option<String>>,
}

impl LocalLog {
    /// A log over `store`, reporting to the leader of `handle`, stamping
    /// times from `clock`, with evaluation IDs from `ids`.
    #[must_use]
    pub fn new(
        store: StateStore,
        handle: LeaderHandle,
        clock: Arc<dyn Clock>,
        ids: Arc<dyn IdGen>,
    ) -> Self {
        Self {
            reader: store.reader(),
            store: Mutex::new(store),
            handle,
            clock,
            ids,
            halt: watch::Sender::new(None),
        }
    }

    /// Halts the log for `reason`; the first reason stays.
    pub fn halt(&self, reason: impl Into<String>) {
        let reason = reason.into();
        self.halt.send_if_modified(|halted| {
            let first = halted.is_none();
            if first {
                *halted = Some(reason);
            }
            first
        });
    }

    /// Completes with the reason once the log halts.
    pub async fn halted(&self) -> String {
        let mut halted = self.halt.subscribe();
        loop {
            if let Some(reason) = halted.borrow_and_update().clone() {
                return reason;
            }
            // The sender lives as long as the log, which `self` holds.
            let _ = halted.changed().await;
        }
    }

    /// Waits for `task`, the server task `what`; if it ends while `stop`
    /// is not cancelled, the log halts.
    pub async fn halt_when_done<T: Send + 'static>(
        self: Arc<Self>,
        what: &'static str,
        task: JoinHandle<T>,
        stop: CancellationToken,
    ) {
        let ended = task.await;
        if !stop.is_cancelled() {
            self.halt(match ended {
                Ok(_) => format!("{what} ended"),
                Err(_) => format!("{what} panicked"),
            });
        }
    }

    /// Applies, commits and reports `write` (module docs).
    fn commit(&self, write: Write) -> Result<(u64, Applied), LogError> {
        let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(reason) = self.halt.borrow().clone() {
            return Err(LogError::Halted(reason));
        }
        let now = i64::try_from(self.clock.now().as_nanosecond()).unwrap_or(i64::MAX);
        let mut txn = store.next_txn();
        let index = txn.index();
        commit::apply(&mut txn, write, now)
            .map(|applied| {
                let state = txn.commit();
                self.handle.with(|leader| {
                    commit::report(leader, &applied, index);
                    // Deployments move on what the commit changed (H11
                    // Task 49); without one running this is a no-op.
                    leader.watch_deployments(&state);
                });
                (index, applied)
            })
            .map_err(LogError::from)
    }

    /// Takes the leader's writes and commits them until `stop` is
    /// cancelled or the log halts; a write that fails halts it.
    ///
    /// # Errors
    /// [`LogError::Halted`] once the log halted, or the write that failed.
    pub async fn run_outbox(self: Arc<Self>, stop: CancellationToken) -> Result<(), LogError> {
        loop {
            let outbox = tokio::select! {
                () = stop.cancelled() => return Ok(()),
                reason = self.halted() => return Err(LogError::Halted(reason)),
                outbox = self.handle.next_outbox() => outbox,
            };
            for write in commit::writes_of(outbox, &*self.ids) {
                self.commit(write)
                    .inspect_err(|e| self.halt(e.to_string()))?;
            }
        }
    }
}

impl Log for LocalLog {
    fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
        Box::pin(async move { self.commit(write) })
    }

    fn reader(&self) -> StateReader {
        self.reader.clone()
    }
}
