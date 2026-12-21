//! Applying committed Raft entries to the state store (spec 05 §2).
//!
//! Each message type has one handler, a pure function over a store
//! transaction and the msgpack payload (FSM-1). The [`Fsm`] looks the
//! handler up by type, runs it in a transaction at the entry's Raft index,
//! and commits only if the handler succeeds.
//!
//! An unknown type is skipped when the entry is marked ignorable, and
//! otherwise halts the FSM (FSM-2). Any failure halts it: a replica that
//! cannot apply an entry stops instead of silently diverging from the
//! others. Only a snapshot restore brings it back.
//!
//! The message type IDs, the log entry layout (where the type and the
//! ignore flag sit) and the payload structs come from
//! docs/protocol/snapshot.md, which does not list them yet; this module
//! registers no Nomad message types of its own.

use std::collections::BTreeMap;
use std::io::{Read, Write};

use kiyome_codec::Value;
use ronin_state::StateExt;
use ronin_state::{Snapshot, SnapshotError, StateReader, StateStore, Txn};
use serde::de::DeserializeOwned;

use crate::archive::{self, ArchiveError, SnapshotMeta};

/// What a handler returns to the submitter of the entry.
pub type Response = Value;

/// Applies one message type's payload in a transaction.
pub type Handler = fn(&mut Txn<'_>, &[u8]) -> Result<Response, ApplyError>;

/// One committed log entry, as far as the FSM is concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Message<'a> {
    /// The message type.
    pub kind: u8,
    /// Whether the entry may be skipped if `kind` is unknown (FSM-2).
    pub ignore_unknown: bool,
    /// The msgpack payload.
    pub payload: &'a [u8],
}

/// The result of applying one entry.
#[derive(Debug, Clone)]
pub enum Applied {
    /// The handler ran and its transaction was committed.
    Done {
        /// The handler's response.
        response: Response,
        /// The state after the entry.
        snapshot: Snapshot,
    },
    /// An unknown, ignorable message type: the state is unchanged.
    Skipped,
}

/// An entry that could not be applied. Every one halts the [`Fsm`].
#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    /// No handler for the type, and the entry is not ignorable.
    #[error("unknown message type {0}")]
    Unknown(u8),
    /// The payload does not decode as the type's struct.
    #[error("message type {kind}: payload: {source}")]
    Payload {
        /// The message type.
        kind: u8,
        /// The decoding failure.
        #[source]
        source: kiyome_codec::Error,
    },
    /// The handler refused the payload.
    #[error("message type {kind}: {reason}")]
    Rejected {
        /// The message type.
        kind: u8,
        /// Why.
        reason: String,
    },
    /// The entry's index does not move the store forward.
    #[error(transparent)]
    Index(#[from] ronin_state::Error),
    /// An earlier entry failed; nothing is applied until a restore.
    #[error("halted after entry {index} failed: {reason}")]
    Halted {
        /// Raft index of the entry that failed.
        index: u64,
        /// Its error.
        reason: String,
    },
}

/// Decodes a handler's payload as `T`.
///
/// # Errors
/// [`ApplyError::Payload`] if the payload is not a `T`.
pub fn decode<T: DeserializeOwned>(kind: u8, payload: &[u8]) -> Result<T, ApplyError> {
    kiyome_codec::from_slice(payload).map_err(|source| ApplyError::Payload { kind, source })
}

/// A snapshot archive that could not be saved or restored. A failed
/// restore leaves the FSM unchanged.
#[derive(Debug, thiserror::Error)]
pub enum ArchiveStateError {
    /// The archive is not valid.
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    /// Its `state.bin` is not valid, or the state cannot be encoded.
    #[error(transparent)]
    State(#[from] SnapshotError),
}

/// The handler of each message type.
#[derive(Debug, Clone, Default)]
pub struct Registry {
    handlers: BTreeMap<u8, Handler>,
}

impl Registry {
    /// No handlers.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the handler of `kind`, replacing any earlier one.
    #[must_use]
    pub fn with(mut self, kind: u8, handler: Handler) -> Self {
        self.handlers.insert(kind, handler);
        self
    }

    /// Whether `kind` has a handler.
    #[must_use]
    pub fn handles(&self, kind: u8) -> bool {
        self.handlers.contains_key(&kind)
    }
}

/// The replicated state machine: a [`StateStore`] driven by committed
/// entries and snapshots.
#[derive(Debug)]
pub struct Fsm {
    store: StateStore,
    registry: Registry,
    halted: Option<(u64, String)>,
}

impl Fsm {
    /// An FSM over an empty store.
    #[must_use]
    pub fn new(registry: Registry) -> Self {
        Self {
            store: StateStore::new(),
            registry,
            halted: None,
        }
    }

    /// The current state.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        self.store.snapshot()
    }

    /// A handle for blocking queries.
    #[must_use]
    pub fn reader(&self) -> StateReader {
        self.store.reader()
    }

    /// Applies the committed entry at Raft `index`.
    ///
    /// # Errors
    /// An [`ApplyError`]; after it, every later call fails with
    /// [`ApplyError::Halted`] until [`Fsm::restore`] succeeds.
    pub fn apply(&mut self, index: u64, msg: Message<'_>) -> Result<Applied, ApplyError> {
        if let Some((index, reason)) = &self.halted {
            return Err(ApplyError::Halted {
                index: *index,
                reason: reason.clone(),
            });
        }
        let result = self.run(index, msg);
        if let Err(e) = &result {
            self.halted = Some((index, e.to_string()));
        }
        result
    }

    fn run(&mut self, index: u64, msg: Message<'_>) -> Result<Applied, ApplyError> {
        let Some(&handler) = self.registry.handlers.get(&msg.kind) else {
            return if msg.ignore_unknown {
                Ok(Applied::Skipped)
            } else {
                Err(ApplyError::Unknown(msg.kind))
            };
        };
        let mut txn = self.store.txn(index)?;
        let response = handler(&mut txn, msg.payload)?;
        Ok(Applied::Done {
            response,
            snapshot: txn.commit(),
        })
    }

    /// Writes the current state as a snapshot archive with `meta` (its
    /// `Size` is filled in) and tar entry time `mtime`, and returns `out`.
    ///
    /// # Errors
    /// [`ArchiveStateError`] if encoding or writing fails.
    pub fn save<W: Write>(
        &self,
        out: W,
        meta: &SnapshotMeta,
        mtime: u64,
    ) -> Result<W, ArchiveStateError> {
        let mut state = Vec::new();
        self.store.snapshot().write_snapshot(&mut state)?;
        Ok(archive::write_archive(out, meta, &state, mtime)?)
    }

    /// Replaces the state with a snapshot archive at its `meta.json` index,
    /// and clears a halt.
    ///
    /// # Errors
    /// [`ArchiveStateError`] if the archive or its state is invalid; the FSM
    /// is then unchanged.
    pub fn restore<R: Read>(&mut self, input: R) -> Result<SnapshotMeta, ArchiveStateError> {
        let archive = archive::read_archive(input)?;
        self.store.restore(archive.meta.index, &archive.state_bin)?;
        self.halted = None;
        Ok(archive.meta)
    }
}
