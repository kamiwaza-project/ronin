//! Snapshots of the committed state (SNAP-001, SNAP-002; jobs HTTP API
//! plan H16, Q100, Q101): [`save`] writes the archive
//! `operator snapshot save` downloads, in the format
//! `docs/protocol/snapshot.md` describes. Restoring goes through the log
//! ([`crate::log::Log::restore`]), which owns the store.

use ronin_fsm::ArchiveStateError;

use crate::log::LogError;
use ronin_fsm::archive::{SnapshotMeta, write_archive};
use ronin_state::Snapshot;
use ronin_state::StateExt;

/// The snapshot archive of `state` with `meta` (its `Size` set) and tar
/// entry time `mtime` (unix seconds). Record kinds ronin does not model are
/// written back as they were restored (plan Q106).
///
/// # Errors
/// [`ArchiveStateError`] if the state or the archive cannot be encoded.
pub fn save(
    state: &Snapshot,
    meta: &SnapshotMeta,
    mtime: u64,
) -> Result<Vec<u8>, ArchiveStateError> {
    let mut bin = Vec::new();
    state.write_snapshot(&mut bin)?;
    Ok(write_archive(Vec::new(), meta, &bin, mtime)?)
}

/// Why a restore changed nothing.
#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    /// The archive, or the state in it, is not valid.
    #[error(transparent)]
    Archive(#[from] ArchiveStateError),
    /// The archive's index leaves the servers no room to count on.
    #[error("snapshot archive: its index {0} is out of range")]
    Index(u64),
    /// The log takes no restore (it halted, or takes no snapshots).
    #[error(transparent)]
    Log(#[from] LogError),
}
