//! The replicated state machine (spec 05 §1, §2; RFT-003, FSM-1, FSM-2).
//!
//! [`Machine`] applies each committed [`Entry`] the way
//! [`LocalLog`](crate::log::LocalLog) applies a write: [`commit::apply`]
//! in a transaction, the commit, then the commit's events. Every server
//! applies the decoded write with the entry's `now`, so all of them store
//! the same state.
//!
//! - **Index rule.** A write at Raft index `i` is applied at state index
//!   `i + base`. `base` changes only on a restore, and every server derives
//!   the same one: a snapshot's archive is at index `last_log_id + base`.
//!   Blank and membership entries change no state.
//! - **Results.** A [`CommitError`](crate::commit::CommitError) drops the
//!   transaction on every server alike, and the machine goes on. The result
//!   goes to the waiting writer only on the server that proposed the entry.
//! - **Leader.** Commits are reported to the leader only while the
//!   leadership watch reads `Some(term)`.
//! - **Halts (FSM-2).** An entry that does not decode, or that names an
//!   unknown kind without `ignore_unknown`, halts the machine: it applies
//!   nothing more, answers each later write of this server with the reason,
//!   and keeps its last applied ID, so a restart halts again.
//! - **Snapshots.** A snapshot is the Nomad archive of
//!   [`snapshot::save`](crate::snapshot::save), kept in the snapshot
//!   directory as `<n>.snap` with openraft's metadata in `<n>.json`; `n`
//!   counts up, and the two newest pairs are kept.

// openraft's storage traits are async; the state store is synchronous.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::HashMap;
use std::fmt::Display;
use std::fs;
use std::io::{self, Cursor, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use kiyome_raft::openraft::storage::{RaftStateMachine, Snapshot, SnapshotMeta};
use kiyome_raft::openraft::{
    AnyError, BasicNode, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, StorageError,
    StorageIOError, StoredMembership,
};
use ronin_fsm::archive::{self, Configuration};
use ronin_fsm::{ArchiveStateError, SnapshotMeta as ArchiveMeta};
use ronin_state::{Decoded, SnapshotError, StateReader, StateStore};
use tokio::sync::{oneshot, watch};

use super::entry::{Entry, decode};
use crate::commit::{self, Applied};
use crate::events::{self, EventBroker};
use crate::log::LogError;
use crate::{LeaderHandle, Leadership};

kiyome_raft::openraft::declare_raft_types!(
    /// The Raft types of ronin's log.
    pub TypeConfig:
        D = Entry,
        R = (),
);

/// What the writer of a proposed entry gets: its state index and what it
/// changed, or why it was not applied.
pub type Outcome = Result<(u64, Applied), LogError>;

/// A snapshot's openraft metadata and archive.
type Pair = (SnapshotMeta<u64, BasicNode>, Vec<u8>);

/// How many snapshot pairs are kept.
const KEEP: usize = 2;

/// The writers of this server waiting for their entries, by number.
#[derive(Debug, Clone)]
pub struct Waiters {
    next: Arc<AtomicU64>,
    waiting: Arc<Mutex<HashMap<u64, oneshot::Sender<Outcome>>>>,
}

impl Default for Waiters {
    /// Numbers start at the wall clock in nanoseconds, above those of an
    /// earlier run, whose entries a restart may apply again.
    fn default() -> Self {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let start = now.map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
        Self {
            next: Arc::new(AtomicU64::new(start)),
            waiting: Arc::default(),
        }
    }
}

impl Waiters {
    /// A fresh number to propose with, and where its outcome arrives.
    #[must_use]
    pub fn register(&self) -> (u64, oneshot::Receiver<Outcome>) {
        let seq = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        lock(&self.waiting).insert(seq, tx);
        (seq, rx)
    }

    /// Answers every waiting writer with `err`.
    pub fn fail_all(&self, err: &LogError) {
        for (_, tx) in lock(&self.waiting).drain() {
            // A writer that went away needs no answer.
            let _ = tx.send(Err(err.clone()));
        }
    }

    fn take(&self, seq: u64) -> Option<oneshot::Sender<Outcome>> {
        lock(&self.waiting).remove(&seq)
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why the machine could not load or keep a snapshot.
#[derive(Debug, thiserror::Error)]
pub enum MachineError {
    /// The snapshot directory.
    #[error("snapshot directory: {0}")]
    Io(#[from] io::Error),
    /// A snapshot's openraft metadata.
    #[error("snapshot metadata: {0}")]
    Meta(#[from] serde_json::Error),
    /// The archive, or the state in it.
    #[error(transparent)]
    Archive(#[from] ArchiveStateError),
    /// An archive at an index below its Raft log index.
    #[error("snapshot archive index {archive} is below its log index {log}")]
    Base {
        /// The archive's index.
        archive: u64,
        /// The Raft log index it was sent under.
        log: u64,
    },
}

#[derive(Debug)]
struct Inner {
    store: StateStore,
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    base: u64,
    halt: Option<String>,
    /// The number of the next snapshot pair.
    next_snapshot: u64,
}

/// The replicated state machine. Clones share it. See the module docs.
#[derive(Debug, Clone)]
pub struct Machine {
    inner: Arc<Mutex<Inner>>,
    reader: StateReader,
    /// Held while snapshot files are written, read or removed.
    files: Arc<Mutex<PathBuf>>,
    node: u64,
    waiters: Waiters,
    leader: LeaderHandle,
    leadership: watch::Receiver<Leadership>,
    events: Arc<EventBroker>,
}

impl Machine {
    /// The machine of Raft node `node` over `store`, keeping snapshots in
    /// `snapshot_dir`, from whose newest snapshot it starts.
    ///
    /// # Errors
    /// [`MachineError`] when the directory or its newest snapshot cannot be
    /// read.
    pub fn open(
        snapshot_dir: PathBuf,
        node: u64,
        store: StateStore,
        waiters: Waiters,
        leader: LeaderHandle,
        leadership: watch::Receiver<Leadership>,
        events: Arc<EventBroker>,
    ) -> Result<Self, MachineError> {
        fs::create_dir_all(&snapshot_dir)?;
        let pairs = pairs(&snapshot_dir)?;
        let machine = Self {
            reader: store.reader(),
            inner: Arc::new(Mutex::new(Inner {
                store,
                last_applied: None,
                last_membership: StoredMembership::default(),
                base: 0,
                halt: None,
                next_snapshot: 0,
            })),
            files: Arc::new(Mutex::new(snapshot_dir)),
            node,
            waiters,
            leader,
            leadership,
            events,
        };
        if let Some((meta, data)) = machine.newest()? {
            machine.install(&meta, &data)?;
        }
        // After the install: the pair it loaded is on disk already.
        lock(&machine.inner).next_snapshot = pairs.last().map_or(1, |n| n + 1);
        Ok(machine)
    }

    /// The committed state.
    #[must_use]
    pub fn reader(&self) -> StateReader {
        self.reader.clone()
    }

    /// Why the machine halted, if it did.
    #[must_use]
    pub fn halted(&self) -> Option<String> {
        lock(&self.inner).halt.clone()
    }

    /// What a Raft index is added to for its state index.
    #[must_use]
    pub fn base(&self) -> u64 {
        lock(&self.inner).base
    }

    /// Replaces the state with a restored one, `decoded` from an archive at
    /// `meta_index`, at an index above both the state's and the archive's;
    /// the next entry is applied above it (Q5). A leader starts over on it.
    /// Returns the restore's index.
    ///
    /// # Errors
    /// [`SnapshotError`] if the store refuses the state.
    pub fn install_restore(&self, decoded: Decoded, meta_index: u64) -> Result<u64, SnapshotError> {
        let mut inner = lock(&self.inner);
        let last = inner.last_applied.map_or(0, |id| id.index);
        let index = (last + inner.base).max(meta_index) + 1;
        let state = inner.store.install(index, decoded)?;
        inner.base = index - last;
        self.leader.with(|leader| {
            if leader.is_leader() {
                leader.establish(&state);
            }
        });
        Ok(index)
    }

    /// Applies one committed entry (module docs).
    fn apply_one(&self, inner: &mut Inner, entry: kiyome_raft::openraft::Entry<TypeConfig>) {
        let log_id = entry.log_id;
        let outcome = match entry.payload {
            EntryPayload::Normal(e) => {
                Some((e.proposer, self.apply_write(inner, log_id.index, &e)))
            }
            EntryPayload::Membership(m) if inner.halt.is_none() => {
                inner.last_membership = StoredMembership::new(Some(log_id), m);
                None
            }
            _ => None,
        };
        if inner.halt.is_none() {
            inner.last_applied = Some(log_id);
        }
        if let Some((Some(p), outcome)) = outcome
            && p.node == self.node
            && let Some(tx) = self.waiters.take(p.seq)
            && let Some(outcome) = outcome
        {
            // A writer that went away needs no answer.
            let _ = tx.send(outcome);
        }
    }

    /// Applies the write of `entry` at Raft index `index`; `None` for an
    /// entry skipped (FSM-2).
    fn apply_write(&self, inner: &mut Inner, index: u64, entry: &Entry) -> Option<Outcome> {
        if let Some(reason) = &inner.halt {
            return Some(Err(LogError::Halted(reason.clone())));
        }
        let write = match decode(entry) {
            Ok(write) => write?,
            Err(e) => return Some(Err(halt(inner, index, e))),
        };
        let state_index = index + inner.base;
        let mut txn = match inner.store.txn(state_index) {
            Ok(txn) => txn,
            Err(e) => return Some(Err(halt(inner, index, e))),
        };
        let tag = events::tag(&write);
        let outcome = commit::apply(&mut txn, write, entry.now)
            .map(|applied| {
                let changes = txn.changes();
                let state = txn.commit();
                // After the commit, under the machine's lock, so frames come
                // out in index order (as in `LocalLog`).
                self.events
                    .publish(events::frames(&tag, state_index, &changes));
                if self.leadership.borrow().is_some() {
                    self.leader.with(|leader| {
                        commit::report(leader, &applied, state_index);
                        leader.state_committed(&state);
                    });
                }
                (state_index, applied)
            })
            .map_err(LogError::from);
        Some(outcome)
    }

    /// Replaces the state with the archive `data` that `meta` describes;
    /// returns the number to keep it under.
    fn install(
        &self,
        meta: &SnapshotMeta<u64, BasicNode>,
        data: &[u8],
    ) -> Result<u64, MachineError> {
        let archive = archive::read_archive(data).map_err(ArchiveStateError::from)?;
        let decoded =
            StateStore::decode_snapshot(&archive.state_bin).map_err(ArchiveStateError::from)?;
        let log = meta.last_log_id.map_or(0, |id| id.index);
        let base = archive
            .meta
            .index
            .checked_sub(log)
            .ok_or(MachineError::Base {
                archive: archive.meta.index,
                log,
            })?;
        let mut inner = lock(&self.inner);
        inner
            .store
            .install(archive.meta.index, decoded)
            .map_err(ArchiveStateError::from)?;
        inner.last_applied = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.base = base;
        Ok(next_snapshot(&mut inner))
    }

    /// Writes the snapshot pair `n`, then removes all but the newest pairs.
    fn persist(
        &self,
        n: u64,
        meta: &SnapshotMeta<u64, BasicNode>,
        data: &[u8],
    ) -> Result<(), MachineError> {
        let dir = lock(&self.files);
        write_atomic(&dir, &path(&dir, n, "snap"), data)?;
        write_atomic(&dir, &path(&dir, n, "json"), &serde_json::to_vec(meta)?)?;
        let pairs = pairs(&dir)?;
        for old in pairs.iter().rev().skip(KEEP) {
            fs::remove_file(path(&dir, *old, "json"))?;
            fs::remove_file(path(&dir, *old, "snap"))?;
        }
        Ok(())
    }

    /// The newest snapshot pair on disk.
    fn newest(&self) -> Result<Option<Pair>, MachineError> {
        let dir = lock(&self.files);
        let Some(n) = pairs(&dir)?.pop() else {
            return Ok(None);
        };
        let meta = serde_json::from_slice(&fs::read(path(&dir, n, "json"))?)?;
        Ok(Some((meta, fs::read(path(&dir, n, "snap"))?)))
    }
}

/// Halts the machine at Raft index `index` for `e`; the error to answer.
fn halt(inner: &mut Inner, index: u64, e: impl Display) -> LogError {
    let reason = format!("log entry {index}: {e}");
    inner.halt = Some(reason.clone());
    LogError::Halted(reason)
}

fn next_snapshot(inner: &mut Inner) -> u64 {
    let n = inner.next_snapshot;
    inner.next_snapshot += 1;
    n
}

fn path(dir: &Path, n: u64, ext: &str) -> PathBuf {
    dir.join(format!("{n:020}.{ext}"))
}

/// The numbers of the snapshot pairs in `dir`, oldest first. A pair is
/// complete once its `.json` is there, which is written last.
fn pairs(dir: &Path) -> io::Result<Vec<u64>> {
    let mut pairs = Vec::new();
    for e in fs::read_dir(dir)? {
        let name = e?.file_name();
        let n = name.to_str().and_then(|n| n.strip_suffix(".json"));
        if let Some(n) = n.and_then(|n| n.parse().ok()) {
            pairs.push(n);
        }
    }
    pairs.sort_unstable();
    Ok(pairs)
}

/// Writes `data` to `to` through a synced temporary file and a rename.
fn write_atomic(dir: &Path, to: &Path, data: &[u8]) -> io::Result<()> {
    let tmp = to.with_extension("tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(data)?;
    file.sync_all()?;
    fs::rename(&tmp, to)?;
    fs::File::open(dir)?.sync_all()
}

fn write_error(e: &MachineError) -> StorageError<u64> {
    StorageIOError::write_snapshot(None, AnyError::new(e)).into()
}

fn read_error(e: &MachineError) -> StorageError<u64> {
    StorageIOError::read_snapshot(None, AnyError::new(e)).into()
}

impl RaftSnapshotBuilder<TypeConfig> for Machine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<u64>> {
        let (state, meta, index, n) = {
            let mut inner = lock(&self.inner);
            let meta = SnapshotMeta {
                last_log_id: inner.last_applied,
                last_membership: inner.last_membership.clone(),
                snapshot_id: format!("{:020}", inner.next_snapshot),
            };
            let index = inner.last_applied.map_or(0, |id| id.index) + inner.base;
            (
                inner.store.snapshot(),
                meta,
                index,
                next_snapshot(&mut inner),
            )
        };
        let term = meta.last_log_id.map_or(0, |id| id.leader_id.term);
        let archive_meta = ArchiveMeta::new(term, index, 0, Configuration::default(), 0);
        let data =
            crate::snapshot::save(&state, &archive_meta, 0).map_err(|e| write_error(&e.into()))?;
        self.persist(n, &meta, &data).map_err(|e| write_error(&e))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        let inner = lock(&self.inner);
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<()>, StorageError<u64>>
    where
        I: IntoIterator<Item = kiyome_raft::openraft::Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut inner = lock(&self.inner);
        Ok(entries
            .into_iter()
            .map(|e| self.apply_one(&mut inner, e))
            .collect())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let data = snapshot.into_inner();
        let n = self.install(meta, &data).map_err(|e| read_error(&e))?;
        self.persist(n, meta, &data).map_err(|e| write_error(&e))
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        let newest = self.newest().map_err(|e| read_error(&e))?;
        Ok(newest.map(|(meta, data)| Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        }))
    }
}
