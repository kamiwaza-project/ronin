//! The snapshot archives that restore entries name (raft restore plan Q2,
//! Q3; SNAP-001).
//!
//! An archive is kept as it was sent, in
//! `<data_dir>/server/restores/<sha256 in hex>.snap`. An entry that names it
//! is in this server's log only after its file is on disk (the gate of the
//! RPC listener), so nothing is
//! deleted while the server runs. Opening the log deletes what an
//! interrupted upload left, and each archive no entry in the log names, but
//! only when it starts from a stored snapshot: an entry leaves the log once a
//! snapshot covers it, so without one such an archive may be the last copy of
//! a state whose log was lost.
//!
//! The state decoded while the archive arrived is kept until the entry is
//! applied, for one archive at a time. Without it, after a restart for
//! example, the file is decoded again. One taken before any entry named it
//! ([`Pulls::pull`]) is kept for [`UNNAMED_FOR`] at most: its restore may never
//! be proposed, or its entry never be applied here.
//!
//! A server that lacks an archive takes it in parts from one that has it
//! ([`Pulls`]). It counts only once its size and its hash are those it was
//! asked for by.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Cursor, Read, Seek as _, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_rpc::{Pool, TokioNet};
use ronin_fsm::archive::{Archive, ArchiveError, read_archive_with_limits};
use ronin_fsm::{ArchiveStateError, Limits};
use ronin_rpc::{
    ArchivePart, ArchiveRequest, Group, METHOD_ARCHIVE, decode as body, encode, pool_config,
};
use ronin_state::{Decoded, StateStore};
use sha2::{Digest as _, Sha256};
use tokio::runtime::Handle;
use tokio::sync::OwnedMutexGuard;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use super::entry::ArchiveId;
use super::listener::REPLY_WRITE_DEADLINE;
use super::log::{SPREAD_WAIT, stderr};
use super::machine::{largest_archive, lock};
use crate::log::RESTORE_PANICKED;
use crate::snapshot::RestoreError;

/// A decoded archive.
#[derive(Debug)]
pub(crate) struct Staged {
    id: ArchiveId,
    /// The index of the log's entry it was taken for, if there was one.
    entry: Option<u64>,
    index: u64,
    state: Decoded,
    since: Instant,
}

/// The state decoded last, until it is applied.
#[derive(Debug, Default)]
struct Staging {
    held: Option<Staged>,
    /// The last entry of the log that is applied, or covered by a snapshot.
    applied: Option<u64>,
}

/// The archives of a server. Clones share them. See the module docs.
///
/// shortcut: each restore costs the disk space of its archive until the next
/// start; delete archives while the server runs once that is too much.
#[derive(Debug, Clone)]
pub(crate) struct Archives {
    dir: PathBuf,
    limits: Limits,
    staging: Arc<Mutex<Staging>>,
    /// The archives the log's entries name, by their index; also of entries
    /// it lost since.
    named: Arc<Mutex<BTreeMap<u64, ArchiveId>>>,
    /// Whether a file may have got its name without `dir` being synced since.
    renamed: Arc<Mutex<bool>>,
}

impl Archives {
    /// The archives in `server_dir`; later ones are held within `limits`.
    pub(crate) fn open(server_dir: &Path, limits: Limits) -> io::Result<Self> {
        let dir = server_dir.join("restores");
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            limits,
            staging: Arc::default(),
            named: Arc::default(),
            // By a server that crashed.
            renamed: Arc::new(Mutex::new(true)),
        })
    }

    /// Notes that the log's entry at `index` names the archive `id`.
    pub(crate) fn name(&self, index: u64, id: ArchiveId) {
        lock(&self.named).insert(index, id);
    }

    /// The archives named from the log's entry `first` on.
    pub(crate) fn named(&self, first: u64) -> Vec<ArchiveId> {
        lock(&self.named)
            .range(first..)
            .map(|(_, id)| *id)
            .collect()
    }

    /// Deletes what interrupted uploads left, and the archives that are not
    /// named by the log. Those stay on a server that did not start from a
    /// `snapshot` (module docs); returns what to tell the operator then.
    pub(crate) fn tidy(&self, snapshot: bool) -> io::Result<Option<String>> {
        let named = self.named(0);
        let named: Vec<_> = named.iter().map(|id| self.path(&id.sha256)).collect();
        let mut unnamed = kept(&self.dir)?;
        unnamed.retain(|path| !named.contains(path));
        let mut line = None;
        if !snapshot && !unnamed.is_empty() {
            unnamed.clear();
            line = Some(format!(
                "raft: keeping archives in {} that the log does not name: a restore that failed \
                 leaves one, but if this server lost its log, one may be the last copy of its \
                 state: then copy them elsewhere, as the first start with a stored snapshot \
                 deletes them",
                self.dir.display()
            ));
        }
        for path in unnamed.into_iter().chain(files(&self.dir, 32, "tmp")?) {
            fs::remove_file(path)?;
        }
        Ok(line)
    }

    /// Where the archive `sha256` is kept.
    pub(crate) fn path(&self, sha256: &[u8; 32]) -> PathBuf {
        self.dir.join(hex(sha256) + ".snap")
    }

    /// Reads, checks and decodes `archive`, and keeps it, on disk for good;
    /// its state is staged. One that is refused leaves nothing behind; only
    /// when the last sync fails its file stays, as an earlier entry may name
    /// it too, but does not count before a sync succeeds. Blocks for as long
    /// as the archive takes to arrive and to decode.
    ///
    /// # Errors
    /// [`RestoreError`] for an archive that is not valid or over the limits,
    /// one no server could apply, and a file that cannot be written.
    pub(crate) fn hold(&self, archive: Box<dyn Read + Send>) -> Result<ArchiveId, RestoreError> {
        self.keep(archive, None)
    }

    /// Keeps the archive `id` that `archive` reads from another server, as
    /// [`Archives::hold`] does; never writes more than its size. With the
    /// index of the log's `entry` that needs it, its state is staged only
    /// until that one is applied.
    ///
    /// # Errors
    /// Those of [`Archives::hold`], and when it is not the archive `id`.
    /// Nothing is read of one larger than any archive within the default
    /// limits.
    pub(crate) fn fetch(
        &self,
        id: &ArchiveId,
        entry: Option<u64>,
        archive: impl Read,
    ) -> Result<(), RestoreError> {
        let limit = largest_archive(Limits::DEFAULT);
        if id.size > limit {
            let member = "archive";
            return Err(refused(ArchiveError::TooLarge { member, limit }));
        }
        self.keep(archive, Some((id, entry))).map(drop)
    }

    fn keep(
        &self,
        archive: impl Read,
        want: Option<(&ArchiveId, Option<u64>)>,
    ) -> Result<ArchiveId, RestoreError> {
        // At most one state beside the one in use.
        drop(self.unstage());
        let tmp = self.dir.join(format!("{}.tmp", Uuid::new_v4().simple()));
        let held = self.receive(archive, want, &tmp);
        if held.is_err() {
            // The next start deletes it otherwise.
            let _ = fs::remove_file(&tmp);
        }
        held
    }

    /// [`Archives::keep`] by way of the temporary file `tmp`.
    fn receive(
        &self,
        archive: impl Read,
        want: Option<(&ArchiveId, Option<u64>)>,
        tmp: &Path,
    ) -> Result<ArchiveId, RestoreError> {
        let mut file = File::create_new(tmp).map_err(failed)?;
        // One that another server took is read as `take` will: no server
        // refuses it for its own limits.
        let (cap, limits) = match want {
            Some((id, _)) => (id.size, Limits::DEFAULT),
            None => (largest_archive(self.limits), self.limits),
        };
        let (id, archive) = read(archive, &mut file, cap, limits)?;
        if want.is_some_and(|(want, _)| *want != id) {
            return Err(refused(ArchiveError::Checksum("archive")));
        }
        let index = archive.meta.index;
        // An index this high would halt every server that applies the entry,
        // or the next one.
        if index > u64::MAX / 2 {
            return Err(RestoreError::Index(index));
        }
        let state = decode(&archive)?;
        file.sync_all().map_err(failed)?;
        {
            // Under one lock: a sync between the two would not cover the name,
            // and would clear the flag.
            let mut renamed = lock(&self.renamed);
            *renamed = true;
            fs::rename(tmp, self.path(&id.sha256)).map_err(failed)?;
        }
        self.sync().map_err(failed)?;
        let entry = want.and_then(|(_, entry)| entry);
        let mut staging = lock(&self.staging);
        // One that is applied already takes no state any more.
        if entry.is_none() || entry > staging.applied {
            staging.held = Some(Staged {
                id,
                entry,
                index,
                state,
                since: Instant::now(),
            });
        }
        Ok(id)
    }

    /// Syncs the directory if a file got its name since the last time.
    fn sync(&self) -> io::Result<()> {
        let mut renamed = lock(&self.renamed);
        if *renamed {
            File::open(&self.dir)?.sync_all()?;
            *renamed = false;
        }
        Ok(())
    }

    /// Whether the archive `id` is on this server's disk for good, so the log
    /// may name it.
    pub(crate) fn has(&self, id: &ArchiveId) -> bool {
        let file = fs::metadata(self.path(&id.sha256));
        file.is_ok_and(|m| m.len() == id.size) && self.sync().is_ok()
    }

    /// Up to `len` bytes of the archive `sha256` from `offset`; none from
    /// its end on.
    pub(crate) fn part(&self, sha256: &[u8; 32], offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut file = File::open(self.path(sha256))?;
        file.seek(SeekFrom::Start(offset))?;
        let mut part = Vec::new();
        file.take(u64::try_from(len).unwrap_or(u64::MAX))
            .read_to_end(&mut part)?;
        Ok(part)
    }

    /// The index and the state of the archive `id`: the staged one, or its
    /// file decoded, which blocks for as long as that takes.
    ///
    /// # Errors
    /// [`RestoreError`] when the file is missing or not the archive `id`.
    pub(crate) fn take(&self, id: &ArchiveId) -> Result<(u64, Decoded), RestoreError> {
        let staged = lock(&self.staging).held.take_if(|s| s.id == *id);
        if let Some(staged) = staged {
            return Ok((staged.index, staged.state));
        }
        let file = File::open(self.path(&id.sha256)).map_err(failed)?;
        // It was within the limits this server had when it took it.
        let (found, archive) = read(file, io::sink(), id.size, Limits::DEFAULT)?;
        if found != *id {
            return Err(refused(ArchiveError::Checksum("archive")));
        }
        Ok((archive.meta.index, decode(&archive)?))
    }

    /// Has the state of the archive `id`, which this server holds, staged for a
    /// restore that is about to be proposed: applying it then decodes nothing.
    /// Blocks for as long as decoding the file takes, if it is not staged.
    ///
    /// # Errors
    /// Those of [`Archives::take`].
    pub(crate) fn stage(&self, id: &ArchiveId) -> Result<(), RestoreError> {
        // At most one state beside the one in use.
        let other = lock(&self.staging).held.take_if(|s| s.id != *id);
        drop(other);
        let (index, state) = self.take(id)?;
        lock(&self.staging).held = Some(Staged {
            id: *id,
            entry: None,
            index,
            state,
            since: Instant::now(),
        });
        Ok(())
    }

    /// Takes the staged state away, for the caller to drop; its file stays.
    pub(crate) fn unstage(&self) -> Option<Staged> {
        lock(&self.staging).held.take()
    }

    /// Drops, [`UNNAMED_FOR`] from now, a state that is staged for no entry and
    /// was before; applying its restore after that decodes the file again.
    pub(crate) async fn expire(self) {
        tokio::time::sleep(UNNAMED_FOR).await;
        let old = |s: &mut Staged| s.entry.is_none() && s.since.elapsed() >= UNNAMED_FOR;
        let expired = lock(&self.staging).held.take_if(old);
        drop(expired);
    }

    /// Notes that the log is applied up to its entry `index`, and takes a
    /// state staged for an entry up to there away, for the caller to drop: a
    /// snapshot covered it, or another leader's entry took its place.
    #[must_use]
    pub(crate) fn applied(&self, index: u64) -> Option<Staged> {
        let mut staging = lock(&self.staging);
        staging.applied = Some(index);
        let past = |s: &mut Staged| s.entry.is_some_and(|entry| entry <= index);
        staging.held.take_if(past)
    }
}

/// The hash `sha256` as an archive's file is named by it.
pub(crate) fn hex(sha256: &[u8; 32]) -> String {
    let mut hex = String::with_capacity(64);
    for byte in sha256 {
        // Writing to a string never fails.
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// The most bytes of an archive one [`METHOD_ARCHIVE`] answer carries.
pub(super) const PART: usize = 4 << 20;

/// How long a decoded state is kept for an entry that may never come
/// (provisional): longer than a restore waits before it proposes one.
const UNNAMED_FOR: Duration = SPREAD_WAIT.saturating_add(Duration::from_mins(1));

/// How long a pull that failed is not begun again from the same server
/// (provisional): a full disk must not keep the link busy.
const PULL_PAUSE: Duration = Duration::from_secs(5);

/// How long one call for a part may take: the time the other server has to
/// write its answer.
const PART_TIMEOUT: Duration = REPLY_WRITE_DEADLINE;

/// A pull that failed: the archive, the server's address, why and when.
#[derive(Debug)]
struct Failure {
    id: ArchiveId,
    from: String,
    why: String,
    at: Instant,
}

/// Takes archives from other servers (raft restore plan Q5, Q6), one at a
/// time. Clones share the turn.
#[derive(Debug, Clone)]
pub(crate) struct Pulls {
    pub(super) archives: Archives,
    /// This server's group, which its requests name.
    group: Group,
    pool: Arc<Pool<TokioNet>>,
    /// Held by the pull that runs; the last one, if it failed.
    turn: Arc<tokio::sync::Mutex<Option<Failure>>>,
}

impl Pulls {
    pub(crate) fn new(archives: Archives, group: Group) -> Self {
        Self {
            archives,
            group,
            pool: Arc::new(Pool::new(TokioNet, pool_config(PART_TIMEOUT))),
            turn: Arc::default(),
        }
    }

    /// Takes the archive `id` from the server at `from`, unless it is here
    /// already, or once a pull that runs has ended without it. Goes on when
    /// its caller goes away.
    ///
    /// # Errors
    /// Why it is not here.
    pub(crate) async fn pull(&self, id: ArchiveId, from: &str) -> Result<(), String> {
        // Without a turn, which a pull of another archive may have for long.
        if self.archives.has(&id) {
            return Ok(());
        }
        let turn = Arc::clone(&self.turn).lock_owned().await;
        let pulled = self.begin(turn, (id, None), from).await;
        pulled.unwrap_or_else(|_| Err(RESTORE_PANICKED.into()))
    }

    /// Begins [`Pulls::pull`] for the log's entry at `entry`, unless a pull
    /// runs.
    pub(crate) fn start(&self, id: ArchiveId, entry: u64, from: &str) {
        if let Ok(turn) = Arc::clone(&self.turn).try_lock_owned() {
            drop(self.begin(turn, (id, Some(entry)), from));
        }
    }

    /// Pulls in a task of its own, which holds the turn.
    fn begin(
        &self,
        mut failed: OwnedMutexGuard<Option<Failure>>,
        (id, entry): (ArchiveId, Option<u64>),
        from: &str,
    ) -> JoinHandle<Result<(), String>> {
        let (this, from) = (self.clone(), from.to_owned());
        tokio::spawn(async move {
            if let Some(f) = failed.as_ref().filter(|f| f.id == id && f.from == from) {
                tokio::time::sleep(PULL_PAUSE.saturating_sub(f.at.elapsed())).await;
            }
            if this.archives.has(&id) {
                return Ok(());
            }
            let pulled = this.fetch(id, entry, from.clone()).await;
            if entry.is_none() {
                tokio::spawn(this.archives.expire());
            }
            if let Some(line) = note(&mut failed, id, from, pulled.clone().err()) {
                stderr(&line);
            }
            pulled
        })
    }

    async fn fetch(&self, id: ArchiveId, entry: Option<u64>, from: String) -> Result<(), String> {
        let parts = Parts {
            runtime: Handle::current(),
            pool: Arc::clone(&self.pool),
            from,
            next: ArchiveRequest {
                group: self.group.get(),
                sha256: id.sha256,
                offset: 0,
            },
            part: Cursor::default(),
        };
        let archives = self.archives.clone();
        let fetch = move || archives.fetch(&id, entry, parts).map_err(|e| e.to_string());
        let panicked = Err(RESTORE_PANICKED.into());
        let fetched = tokio::task::spawn_blocking(fetch).await;
        fetched.unwrap_or(panicked)
    }
}

/// Notes in `failed` that a pull of `id` from `from` ended, `why` if it
/// failed; the line that says so, once for the same failure in a row.
fn note(
    failed: &mut Option<Failure>,
    id: ArchiveId,
    from: String,
    why: Option<String>,
) -> Option<String> {
    let last = failed.take();
    let why = why?;
    let said = last.is_some_and(|l| (l.id, &l.from, &l.why) == (id, &from, &why));
    let hash = hex(&id.sha256);
    let line = format!("raft: cannot take the archive {hash} of a restore from {from}: {why}");
    *failed = Some(Failure {
        id,
        from,
        why,
        at: Instant::now(),
    });
    (!said).then_some(line)
}

/// Reads an archive from the server at `from`, part after part. Only on a
/// blocking thread.
struct Parts {
    runtime: Handle,
    pool: Arc<Pool<TokioNet>>,
    from: String,
    /// What it asks for next.
    next: ArchiveRequest,
    part: Cursor<Vec<u8>>,
}

impl Read for Parts {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.part.read(buf)?;
        if n > 0 {
            return Ok(n);
        }
        let request = encode(&self.next).map_err(io::Error::other)?;
        let call = self.pool.call(&self.from, METHOD_ARCHIVE, &request);
        let reply = self.runtime.block_on(call).map_err(io::Error::other)?;
        let ArchivePart(part) = body(&reply).map_err(io::Error::other)?;
        self.next.offset += u64::try_from(part.len()).unwrap_or(u64::MAX);
        self.part = Cursor::new(part);
        self.part.read(buf)
    }
}

/// The archives in `dir`, a server's `restores`.
pub(crate) fn kept(dir: &Path) -> io::Result<Vec<PathBuf>> {
    files(dir, 64, "snap")
}

/// The files in `dir` that ronin named: `digits` hex digits and `extension`.
/// Others are the operator's.
fn files(dir: &Path, digits: usize, extension: &str) -> io::Result<Vec<PathBuf>> {
    let ours = |path: &PathBuf| {
        let stem = path.file_stem().unwrap_or_default().as_encoded_bytes();
        path.extension().is_some_and(|e| e == extension)
            && stem.len() == digits
            && stem.iter().all(u8::is_ascii_hexdigit)
    };
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        files.push(entry?.path());
    }
    files.retain(ours);
    Ok(files)
}

fn refused(e: ArchiveError) -> RestoreError {
    ArchiveStateError::from(e).into()
}

fn failed(e: io::Error) -> RestoreError {
    refused(e.into())
}

/// The state in `archive`.
fn decode(archive: &Archive) -> Result<Decoded, RestoreError> {
    let state = StateStore::decode_snapshot(&archive.state_bin);
    Ok(state.map_err(ArchiveStateError::from)?)
}

/// Reads all of `from`, at most `cap` bytes, as an archive within `limits`,
/// and copies it to `to`. It stops at the first thing that is wrong.
fn read(
    from: impl Read,
    to: impl Write,
    cap: u64,
    limits: Limits,
) -> Result<(ArchiveId, Archive), RestoreError> {
    let mut copy = Tee {
        from,
        to,
        cap,
        hash: Sha256::new(),
        size: 0,
        failed: None,
    };
    let archive = read_archive_with_limits(&mut copy, limits).and_then(|archive| {
        // What follows the gzip stream belongs to the file, and its hash.
        io::copy(&mut copy, &mut io::sink()).map_err(ArchiveError::Gzip)?;
        Ok(archive)
    });
    // The archive reader takes any error for a broken gzip stream.
    if let Some(e) = copy.failed {
        return Err(refused(e));
    }
    let id = ArchiveId {
        sha256: copy.hash.finalize().into(),
        size: copy.size,
    };
    Ok((id, archive.map_err(refused)?))
}

/// Reads `from`, and hashes and copies to `to` what it read, up to `cap`
/// bytes.
struct Tee<R, W> {
    from: R,
    to: W,
    cap: u64,
    hash: Sha256,
    size: u64,
    /// Why it stopped, unless reading `from` failed.
    failed: Option<ArchiveError>,
}

impl<R: Read, W: Write> Read for Tee<R, W> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.from.read(buf)?;
        let read = buf.get(..n).unwrap_or_default();
        self.size += u64::try_from(n).unwrap_or(u64::MAX);
        let copied = if self.size > self.cap {
            Err(ArchiveError::TooLarge {
                member: "archive",
                limit: self.cap,
            })
        } else {
            self.to.write_all(read).map_err(ArchiveError::Io)
        };
        if let Err(e) = copied {
            self.failed = Some(e);
            return Err(io::Error::other("the archive is not copied further"));
        }
        self.hash.update(read);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only

    use std::sync::atomic::{AtomicUsize, Ordering};

    use kiyome_rpc::{Reply, Router, SessionConfig, serve_session};
    use ronin_fsm::archive::{Configuration, SnapshotMeta, write_archive};
    use ronin_state::StateExt as _;

    use super::body as body_of;
    use super::*;

    const LIMITS: Limits = Limits {
        state_bin: 4096,
        small_member: 1024,
    };

    /// An archive at `index` of an empty state.
    fn archive(index: u64) -> Vec<u8> {
        let mut bin = Vec::new();
        let state = StateStore::new().snapshot();
        state.write_snapshot(&mut bin).unwrap();
        let meta = SnapshotMeta::new(1, index, 0, Configuration::default(), 1);
        write_archive(Vec::new(), &meta, &bin, 0).unwrap()
    }

    /// An upload that is cut off.
    struct Cut;

    impl Read for Cut {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::UnexpectedEof.into())
        }
    }

    fn count(archives: &Archives) -> usize {
        fs::read_dir(&archives.dir).unwrap().count()
    }

    // req: SNAP-001 (raft restore Q3: an archive is held once, whole, and
    // served in parts)
    #[test]
    fn a_held_archive_is_there_in_parts() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = [archive(5), vec![7; 100]].concat();
        let hold = || archives.hold(Box::new(io::Cursor::new(sent.clone())));
        let id = hold().unwrap();
        assert_eq!(hold().unwrap(), id);
        assert_eq!(count(&archives), 1);
        assert!(archives.has(&id));
        let size = id.size + 1;
        assert!(!archives.has(&ArchiveId { size, ..id }));
        let sha256 = [0; 32];
        assert!(!archives.has(&ArchiveId { sha256, ..id }));

        let (first, rest) = sent.split_at(60);
        assert_eq!(archives.part(&id.sha256, 0, 60).unwrap(), first);
        assert_eq!(archives.part(&id.sha256, 60, 1 << 20).unwrap(), rest);
        assert_eq!(archives.part(&id.sha256, id.size, 60).unwrap(), b"");
        assert!(archives.part(&sha256, 0, 60).is_err());
    }

    // req: SNAP-001, FSM-2 (raft restore Q3, Q5: an archive another server
    // sends is kept only as the one that was asked for, and no byte more is
    // written; this server's own limits do not count)
    #[test]
    fn a_fetched_archive_is_the_one_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let none = Limits {
            state_bin: 0,
            small_member: 0,
        };
        let archives = Archives::open(dir.path(), none).unwrap();
        let sent = [archive(5), vec![7; 100]].concat();
        let size = u64::try_from(sent.len()).unwrap();
        let sha256 = Sha256::digest(&sent).into();
        let id = ArchiveId { sha256, size };
        let other = ArchiveId {
            sha256: [0; 32],
            size,
        };
        let longer = ArchiveId {
            size: size + 1,
            ..id
        };
        let shorter = ArchiveId {
            size: size - 1,
            ..id
        };
        let sum = "snapshot archive does not match its SHA-256 checksum";
        for (want, why) in [
            (other, sum.to_owned()),
            (longer, sum.to_owned()),
            (
                shorter,
                format!(
                    "snapshot archive is larger than the limit of {} bytes",
                    size - 1
                ),
            ),
        ] {
            let refused = archives.fetch(&want, None, sent.as_slice()).unwrap_err();
            assert_eq!(refused.to_string(), why);
            assert_eq!(count(&archives), 0);
        }
        archives.fetch(&id, None, sent.as_slice()).unwrap();
        assert!(archives.has(&id));
        assert!(lock(&archives.staging).held.is_some());

        // No archive is that large: it is refused before anything is read.
        let limit = largest_archive(Limits::DEFAULT);
        let read = |size| {
            let refused = archives.fetch(&ArchiveId { size, ..id }, None, Cut);
            refused.unwrap_err().to_string()
        };
        let large = format!("snapshot archive is larger than the limit of {limit} bytes");
        assert_eq!(read(limit + 1), large);
        assert_ne!(read(limit), large);
    }

    // req: SNAP-001 (raft restore Q4: a state decoded for an entry that is
    // applied meanwhile, or covered by a snapshot, does not stay in memory)
    #[test]
    fn a_state_is_staged_only_for_an_entry_ahead() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = archive(5);
        let id = ArchiveId {
            sha256: Sha256::digest(&sent).into(),
            size: u64::try_from(sent.len()).unwrap(),
        };
        let fetch = |entry| archives.fetch(&id, entry, sent.as_slice()).unwrap();
        let staged = || lock(&archives.staging).held.is_some();
        fetch(Some(7));
        assert!(staged());
        assert!(archives.applied(6).is_none());
        assert!(staged());
        assert!(archives.applied(7).is_some());
        assert!(!staged());
        fetch(Some(7));
        assert!(!staged(), "applied while it arrived");
        fetch(Some(8));
        assert!(staged());
        // One that no entry names yet.
        fetch(None);
        assert!(archives.applied(8).is_none());
        assert!(staged());
    }

    // req: SNAP-001 (raft restore Q4, Q6: an archive that is here is decoded
    // before its restore is proposed, once; one that cannot be is refused)
    #[test]
    fn an_archive_that_is_here_is_staged_again() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let hold = |n| {
            archives
                .hold(Box::new(io::Cursor::new(archive(n))))
                .unwrap()
        };
        let [one, two] = [1, 2].map(hold);
        archives.stage(&one).unwrap();
        for id in [one, two] {
            fs::remove_file(archives.path(&id.sha256)).unwrap();
        }
        archives.stage(&one).unwrap();
        assert_eq!(archives.take(&one).unwrap().0, 1, "without its file");
        assert!(archives.stage(&two).is_err());
    }

    /// Serves [`METHOD_ARCHIVE`] with all of one archive.
    #[derive(Clone)]
    struct Source(Arc<Vec<u8>>);

    impl Router for Source {
        fn call(
            &self,
            _: String,
            body: Vec<u8>,
            _: std::net::SocketAddr,
        ) -> impl Future<Output = Reply> + Send {
            let req: ArchiveRequest = body_of(&body).unwrap();
            let from = usize::try_from(req.offset).unwrap();
            let part = encode(&ArchivePart(self.0[from..].to_vec())).unwrap();
            std::future::ready(Ok(part))
        }
    }

    // req: SNAP-001 (raft restore Q4: a state taken for a restore that is never
    // proposed, or whose entry is never applied here, does not stay in memory;
    // the restore, should it still come, reads the file)
    #[tokio::test]
    async fn a_state_without_an_entry_is_dropped_after_a_while() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = archive(5);
        let id = ArchiveId {
            sha256: Sha256::digest(&sent).into(),
            size: u64::try_from(sent.len()).unwrap(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let source = Source(Arc::new(sent.clone()));
        tokio::spawn(async move {
            let (mut io, peer) = listener.accept().await.unwrap();
            tokio::io::AsyncReadExt::read_u8(&mut io).await.unwrap();
            serve_session(Box::new(io), peer, source, SessionConfig::default()).await
        });
        let pulls = Pulls::new(archives.clone(), Group::default());
        pulls.pull(id, &addr).await.unwrap();
        let staged = || lock(&archives.staging).held.is_some();
        assert!(staged());

        tokio::time::pause();
        tokio::time::sleep(SPREAD_WAIT).await;
        assert!(staged(), "its restore may still be proposed");
        tokio::time::sleep(UNNAMED_FOR).await;
        assert!(!staged());
        assert_eq!(archives.take(&id).unwrap().0, 5);

        // One that came later, or for an entry, is not what expired.
        archives.fetch(&id, None, sent.as_slice()).unwrap();
        let first = tokio::spawn(archives.clone().expire());
        tokio::time::sleep(SPREAD_WAIT).await;
        archives.fetch(&id, None, sent.as_slice()).unwrap();
        first.await.unwrap();
        assert!(staged());
        archives.fetch(&id, Some(7), sent.as_slice()).unwrap();
        archives.clone().expire().await;
        assert!(staged());
    }

    // req: SNAP-001, RFT-003 (raft restore Q3: whoever syncs the directory
    // syncs every name that is noted as new)
    #[test]
    fn a_name_is_there_once_it_is_noted() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        archives.sync().unwrap();
        let sent: Vec<_> = (1..=300).map(archive).collect();
        let arriving = AtomicUsize::new(0);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                for (at, sent) in sent.iter().enumerate() {
                    arriving.store(at, Ordering::Relaxed);
                    archives
                        .hold(Box::new(io::Cursor::new(sent.clone())))
                        .unwrap();
                }
                arriving.store(sent.len(), Ordering::Relaxed);
            });
            // Another caller, that would sync now.
            while arriving.load(Ordering::Relaxed) < sent.len() {
                let renamed = lock(&archives.renamed);
                let at = arriving.load(Ordering::Relaxed);
                let there = sent.get(at).is_none_or(|sent| {
                    let sha256 = Sha256::digest(sent).into();
                    archives.path(&sha256).exists()
                });
                assert!((there, *renamed) != (false, true), "noted, but not there");
                drop(renamed);
                std::thread::yield_now();
            }
        });
    }

    // req: SNAP-001, RFT-003 (raft restore Q3: a file counts only once its name
    // is synced too; a server that crashed may have left one that is not)
    #[test]
    fn an_archive_counts_once_its_name_is_synced() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        assert!(*lock(&archives.renamed));
        let hold = |index| archives.hold(Box::new(io::Cursor::new(archive(index))));
        let id = hold(1).unwrap();
        assert!(!*lock(&archives.renamed));
        let again = Archives::open(dir.path(), LIMITS).unwrap();
        assert!(again.has(&id));
        assert!(!*lock(&again.renamed));
    }

    // req: SNAP-001 (raft restore Q5: the archives are those of the entries
    // not purged yet)
    #[test]
    fn archives_are_named_by_index() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let [one, two] = [1, 2].map(|n| ArchiveId {
            sha256: [n; 32],
            size: 1,
        });
        archives.name(7, two);
        archives.name(5, one);
        assert_eq!(archives.named(0), [one, two]);
        assert_eq!(archives.named(5), [one, two]);
        assert_eq!(archives.named(6), [two]);
        assert_eq!(archives.named(8), []);
    }

    // req: SNAP-001 (raft restore Q5: a server that fails to take an archive
    // again and again says so once)
    #[test]
    fn a_failing_pull_is_reported_once() {
        let id = ArchiveId {
            sha256: [0xab; 32],
            size: 1,
        };
        let mut failed = None;
        let mut note = |id, from: &str, why: Option<&str>| {
            note(&mut failed, id, from.into(), why.map(str::to_owned))
        };
        let hash = "ab".repeat(32);
        let line = |from: &str, why: &str| {
            Some(format!(
                "raft: cannot take the archive {hash} of a restore from {from}: {why}"
            ))
        };
        assert_eq!(note(id, "a:1", Some("full")), line("a:1", "full"));
        assert_eq!(note(id, "a:1", Some("full")), None);
        assert_eq!(note(id, "a:1", Some("gone")), line("a:1", "gone"));
        assert_eq!(note(id, "b:1", Some("gone")), line("b:1", "gone"));
        assert_eq!(note(id, "b:1", None), None);
        assert_eq!(note(id, "b:1", Some("gone")), line("b:1", "gone"));
        let sha256 = [0xcd; 32];
        assert!(note(ArchiveId { sha256, ..id }, "b:1", Some("gone")).is_some());
    }

    // req: SNAP-001 (raft restore Q4: the state decoded on arrival is used
    // once, for its own archive only; after that the file is read)
    #[test]
    fn a_staged_state_is_taken_once() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let hold = |index| archives.hold(Box::new(io::Cursor::new(archive(index))));
        let (one, two) = (hold(1).unwrap(), hold(2).unwrap());
        // Only the last one is staged: the first is read from its file.
        assert_eq!(archives.take(&one).unwrap().0, 1);
        fs::remove_file(archives.path(&two.sha256)).unwrap();
        assert_eq!(archives.take(&two).unwrap().0, 2);
        assert!(archives.take(&two).is_err());

        let two = hold(2).unwrap();
        assert!(archives.unstage().is_some());
        assert_eq!(archives.take(&two).unwrap().0, 2);
        // One that is refused leaves no older state behind.
        let two = hold(2).unwrap();
        archives.hold(Box::new(io::empty())).unwrap_err();
        fs::remove_file(archives.path(&two.sha256)).unwrap();
        assert!(archives.take(&two).is_err());
    }

    // req: SNAP-001 (restore hardening: an upload fills neither the disk nor
    // the memory, also with what follows its gzip stream)
    #[test]
    fn an_upload_over_the_limits_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let cap = largest_archive(LIMITS);
        let good = archive(5);
        let padded = |len: u64| {
            let zeros = io::repeat(0).take(len - u64::try_from(good.len()).unwrap());
            Box::new(io::Cursor::new(good.clone()).chain(zeros))
        };
        assert_eq!(archives.hold(padded(cap)).unwrap().size, cap);
        let refused = archives.hold(padded(cap + 1)).unwrap_err();
        let want = format!("snapshot archive is larger than the limit of {cap} bytes");
        assert_eq!(refused.to_string(), want);

        let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
        let large = write_archive(Vec::new(), &meta, &[0; 4097], 0).unwrap();
        let refused = archives.hold(Box::new(io::Cursor::new(large)));
        assert_eq!(
            refused.unwrap_err().to_string(),
            "snapshot state.bin is larger than the limit of 4096 bytes"
        );
        assert_eq!(count(&archives), 1, "the first one");
    }

    // req: SNAP-001 (raft restore Q3: only files ronin named are deleted,
    // and without a snapshot no archive, which the operator is told)
    #[test]
    fn tidying_deletes_only_what_is_ronins_and_unnamed() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        assert_eq!(archives.tidy(false).unwrap(), None);
        let id = archives
            .hold(Box::new(io::Cursor::new(archive(5))))
            .unwrap();
        let hex = "0123456789abcdef".repeat(4);
        let others = [
            "backup.snap",
            &format!("{hex}0.snap"),
            &format!("{}g.snap", &hex[1..]),
            &format!("{hex}.tmp"),
            &format!("{}.snap", &hex[32..]),
            &hex,
        ];
        let ours: [&str; 2] = [&format!("{hex}.snap"), &format!("{}.tmp", &hex[32..])];
        for name in others.iter().chain(&ours) {
            fs::write(archives.dir.join(name), b"x").unwrap();
        }
        let there = |name: &str| archives.dir.join(name).exists();

        archives.name(3, id);
        let line = archives.tidy(false).unwrap().unwrap();
        assert!(line.contains(archives.dir.to_str().unwrap()), "{line}");
        assert!(!line.contains('\n'), "{line}");
        assert_eq!(ours.map(there), [true, false]);

        assert_eq!(archives.tidy(true).unwrap(), None);
        assert!(!there(ours[0]));
        assert!(archives.has(&id));
        assert_eq!(archives.tidy(false).unwrap(), None);
        assert!(others.iter().all(|name| there(name)));
        // Another entry took its place in the log.
        archives.name(
            3,
            ArchiveId {
                size: 0,
                sha256: [0; 32],
            },
        );
        archives.tidy(true).unwrap();
        assert!(!archives.has(&id));
    }

    // req: SNAP-001, FSM-2 (an archive no server could apply is refused
    // before it is in the log, where it would halt them all; so is one cut
    // off behind its gzip stream)
    #[test]
    fn an_archive_that_cannot_be_applied_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let highest = u64::MAX / 2;
        let refused = archives.hold(Box::new(io::Cursor::new(archive(highest + 1))));
        assert_eq!(
            refused.unwrap_err().to_string(),
            "snapshot archive: its index 9223372036854775808 is out of range"
        );
        // A state.bin that is none.
        let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
        let bad = write_archive(Vec::new(), &meta, b"\xc1", 0).unwrap();
        let refused = archives.hold(Box::new(io::Cursor::new(bad)));
        assert!(matches!(
            refused,
            Err(RestoreError::Archive(ArchiveStateError::State(_)))
        ));
        let refused = archives.hold(Box::new(io::Cursor::new(archive(5)).chain(Cut)));
        // ronin-http words this kind as the reference does.
        let why = format!("{:?}", refused.unwrap_err());
        assert!(why.contains("Gzip(Kind(UnexpectedEof))"), "{why}");
        assert_eq!(count(&archives), 0);
        let held = archives.hold(Box::new(io::Cursor::new(archive(highest))));
        assert_eq!(count(&archives), 1, "{held:?}");
    }
}
