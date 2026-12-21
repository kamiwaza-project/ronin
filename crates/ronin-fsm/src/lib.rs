//! Replicated state machine: log apply and snapshot encoding (spec 05 §2).
//!
//! - [`apply`]: committed Raft entries → state store transactions, by
//!   message type (FSM-1, FSM-2).
//! - [`archive`]: the Nomad-compatible snapshot archive (SNAP-001, D-04),
//!   from the shared `kiyome-snapshot`, which bounds what a restore reads.

pub mod apply;
pub use kiyome_snapshot::archive;

pub use apply::{
    Applied, ApplyError, ArchiveStateError, Fsm, Handler, Message, Registry, Response, decode,
};
pub use archive::{
    Archive, ArchiveError, Configuration, Limits, Server, SnapshotMeta, read_archive,
    read_archive_with_limits, snapshot_id, write_archive,
};
