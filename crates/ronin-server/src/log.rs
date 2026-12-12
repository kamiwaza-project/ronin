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
//! A write whose apply fails is not committed.

use std::fmt::Debug;
use std::sync::{Arc, Mutex, PoisonError};

use ronin_core::{Clock, IdGen};
use ronin_state::{StateReader, StateStore};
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
        }
    }

    /// Applies, commits and reports `write` (module docs).
    fn commit(&self, write: Write) -> Result<(u64, Applied), LogError> {
        let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
        let now = i64::try_from(self.clock.now().as_nanosecond()).unwrap_or(i64::MAX);
        let mut txn = store.next_txn();
        let index = txn.index();
        commit::apply(&mut txn, write, now)
            .map(|applied| {
                txn.commit();
                self.handle
                    .with(|leader| commit::report(leader, &applied, index));
                (index, applied)
            })
            .map_err(LogError::from)
    }

    /// Takes the leader's writes and commits them until `stop` is
    /// cancelled.
    ///
    /// # Errors
    /// The first write that fails.
    pub async fn run_outbox(self: Arc<Self>, stop: CancellationToken) -> Result<(), LogError> {
        loop {
            let outbox = tokio::select! {
                () = stop.cancelled() => return Ok(()),
                outbox = self.handle.next_outbox() => outbox,
            };
            for write in commit::writes_of(outbox, &*self.ids) {
                self.commit(write)?;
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
