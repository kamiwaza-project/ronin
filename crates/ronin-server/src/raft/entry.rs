//! A [`Write`] as a Raft log entry (spec 05 §2, FSM-1, FSM-2).
//!
//! The entry layout and the kind IDs are ronin's own and never shared with
//! Go Nomad servers (`docs/adr/0017-internal-raft-log.md`). The log store
//! encodes an [`Entry`] with postcard, so it holds only plain fields; the
//! [`Write`] itself is msgpack ([`kiyome_codec`]) in `payload`.
//!
//! Kinds, by [`Write`] variant. 0 is reserved. A new variant takes the
//! next free number; a removed variant's number is never reused.
//!
//! | kind | variant | kind | variant |
//! |---:|---|---:|---|
//! | 1 | `Plan` | 19 | `DeleteVariable` |
//! | 2 | `Evals` | 20 | `DeleteNamespace` |
//! | 3 | `Cancel` | 21 | `UpsertNodePool` |
//! | 4 | `Failed` | 22 | `DeleteNodePool` |
//! | 5 | `Expired` | 23 | `NodeDrain` |
//! | 6 | `Drain` | 24 | `NodePurge` |
//! | 7 | `Launches` | 25 | `Evaluations` |
//! | 8 | `Forced` | 26 | `Eligibility` |
//! | 9 | `Gc` | 27 | `StopAlloc` |
//! | 10 | `Deployments` | 28 | `Evaluate` |
//! | 11 | `Register` | 29 | `Revert` |
//! | 12 | `UpsertNode` | 30 | `Scale` |
//! | 13 | `Deregister` | 31 | `ScalingEval` |
//! | 14 | `UpsertNamespace` | 32 | `ScalingEvent` |
//! | 15 | `SetVariable` | 33 | `Dispatch` |
//! | 16 | `SchedulerConfig` | 34 | `ReconcileSummaries` |
//! | 17 | `AutopilotConfig` | 35 | `DeleteEvals` |
//! | 18 | `LapseLocks` | 36 | `Stability` |

use serde::{Deserialize, Serialize};

use crate::commit::Write;

/// The highest kind a [`Write`] has.
const LAST_KIND: u8 = 36;

/// One Raft log entry: a write, with what every server applies it with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// The write's kind (module docs).
    pub kind: u8,
    /// Whether a server that does not know `kind` skips the entry instead
    /// of halting (FSM-2).
    pub ignore_unknown: bool,
    /// The leader's time when it proposed the write, in Unix nanoseconds:
    /// every server applies the write with it.
    pub now: i64,
    /// Who proposed the write, so that server answers its writer.
    pub proposer: Option<Proposal>,
    /// The [`Write`], msgpack.
    pub payload: Vec<u8>,
}

/// A proposing server and its writer's number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    /// The server's Raft node ID.
    pub node: u64,
    /// The writer's number on that server.
    pub seq: u64,
}

/// Why a write has no entry.
#[derive(Debug, thiserror::Error)]
#[error("encoding a write: {0}")]
pub struct EncodeError(#[from] kiyome_codec::Error);

/// Why an entry has no write: each halts the log (FSM-2).
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// A kind this server does not know, without `ignore_unknown`.
    #[error("unknown log entry kind {0}")]
    UnknownKind(u8),
    /// A payload that is no write.
    #[error("decoding a log entry: {0}")]
    Codec(#[from] kiyome_codec::Error),
    /// A payload of another kind than the entry names.
    #[error("log entry of kind {entry} holds a write of kind {payload}")]
    KindMismatch {
        /// The entry's kind.
        entry: u8,
        /// The payload's kind.
        payload: u8,
    },
}

impl Write {
    /// The write's kind (module docs).
    #[must_use]
    pub fn kind(&self) -> u8 {
        match self {
            Write::Plan(..) => 1,
            Write::Evals(..) => 2,
            Write::Cancel(_) => 3,
            Write::Failed(_) => 4,
            Write::Expired(_) => 5,
            Write::Drain(_) => 6,
            Write::Launches(_) => 7,
            Write::Forced { .. } => 8,
            Write::Gc(_) => 9,
            Write::Deployments(_) => 10,
            Write::Register { .. } => 11,
            Write::UpsertNode(_) => 12,
            Write::Deregister { .. } => 13,
            Write::UpsertNamespace(_) => 14,
            Write::SetVariable { .. } => 15,
            Write::SchedulerConfig { .. } => 16,
            Write::AutopilotConfig { .. } => 17,
            Write::LapseLocks(_) => 18,
            Write::DeleteVariable { .. } => 19,
            Write::DeleteNamespace { .. } => 20,
            Write::UpsertNodePool(_) => 21,
            Write::DeleteNodePool { .. } => 22,
            Write::NodeDrain { .. } => 23,
            Write::NodePurge { .. } => 24,
            Write::Evaluations(_) => 25,
            Write::Eligibility { .. } => 26,
            Write::StopAlloc { .. } => 27,
            Write::Evaluate { .. } => 28,
            Write::Revert { .. } => 29,
            Write::Scale { .. } => 30,
            Write::ScalingEval { .. } => 31,
            Write::ScalingEvent { .. } => 32,
            Write::Dispatch { .. } => 33,
            Write::ReconcileSummaries => 34,
            Write::DeleteEvals { .. } => 35,
            Write::Stability { .. } => 36,
        }
    }
}

/// `write` as an entry the leader proposes at `now`.
///
/// # Errors
/// When the write has no msgpack form.
pub fn encode(write: &Write, now: i64, proposer: Option<Proposal>) -> Result<Entry, EncodeError> {
    Ok(Entry {
        kind: write.kind(),
        ignore_unknown: false,
        now,
        proposer,
        payload: kiyome_codec::to_vec(write)?,
    })
}

/// The write in `entry`; `None` for an unknown kind to skip (FSM-2).
///
/// # Errors
/// An unknown kind without `ignore_unknown`, a payload that is no write,
/// or a write of another kind than the entry's.
pub fn decode(entry: &Entry) -> Result<Option<Write>, DecodeError> {
    if !(1..=LAST_KIND).contains(&entry.kind) {
        return if entry.ignore_unknown {
            Ok(None)
        } else {
            Err(DecodeError::UnknownKind(entry.kind))
        };
    }
    let write: Write = kiyome_codec::from_slice(&entry.payload)?;
    if write.kind() != entry.kind {
        return Err(DecodeError::KindMismatch {
            entry: entry.kind,
            payload: write.kind(),
        });
    }
    Ok(Some(write))
}
