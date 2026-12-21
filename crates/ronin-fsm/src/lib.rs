//! Snapshot encoding of the replicated state (spec 05 §2): the
//! Nomad-compatible snapshot archive (SNAP-001, D-04), from the shared
//! `kiyome-snapshot`, which bounds what a restore reads. Committed Raft
//! entries are applied by `ronin_server::raft::Machine`.

pub use kiyome_snapshot::archive;

pub use archive::{
    Archive, ArchiveError, Configuration, Limits, Server, SnapshotMeta, read_archive,
    read_archive_with_limits, snapshot_id, write_archive,
};
use ronin_state::SnapshotError;

/// A snapshot archive that could not be saved or restored. A failed
/// restore leaves the state unchanged.
#[derive(Debug, thiserror::Error)]
pub enum ArchiveStateError {
    /// The archive is not valid.
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    /// Its `state.bin` is not valid, or the state cannot be encoded.
    #[error(transparent)]
    State(#[from] SnapshotError),
}
