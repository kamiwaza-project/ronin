//! The snapshot archives that restore entries name (raft restore plan Q2,
//! Q3; SNAP-001).
//!
//! An archive is kept as it was sent, in
//! `<data_dir>/server/restores/<sha256 in hex>.snap`. An entry that names it
//! is in this server's log only after its file is on disk, so nothing is
//! deleted while the server runs. Opening the log deletes what an
//! interrupted upload left, and each archive no entry in the log names, but
//! only when it starts from a stored snapshot: an entry leaves the log once a
//! snapshot covers it, so without one such an archive may be the last copy of
//! a state whose log was lost.
//!
//! The state decoded while the archive arrived is kept until the entry is
//! applied, for one archive at a time. Without it, after a restart for
//! example, the file is decoded again.

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read, Seek as _, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ronin_fsm::archive::{Archive, ArchiveError, read_archive_with_limits};
use ronin_fsm::{ArchiveStateError, Limits};
use ronin_state::{Decoded, StateStore};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::entry::ArchiveId;
use super::machine::largest_archive;
use crate::snapshot::RestoreError;

/// A decoded archive: its ID, its index and its state.
type Staged = (ArchiveId, u64, Decoded);

/// The archives of a server. Clones share them. See the module docs.
///
/// shortcut: each restore costs the disk space of its archive until the next
/// start; delete archives while the server runs once that is too much.
#[derive(Debug, Clone)]
pub(crate) struct Archives {
    dir: PathBuf,
    limits: Limits,
    staged: Arc<Mutex<Option<Staged>>>,
}

impl Archives {
    /// The archives in `server_dir`; later ones are held within `limits`.
    pub(crate) fn open(server_dir: &Path, limits: Limits) -> io::Result<Self> {
        let dir = server_dir.join("restores");
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            limits,
            staged: Arc::default(),
        })
    }

    /// Deletes what interrupted uploads left, and the archives that are not
    /// `named` by the log. Those stay on a server that did not start from a
    /// `snapshot` (module docs); returns what to tell the operator then.
    pub(crate) fn tidy(&self, named: &[ArchiveId], snapshot: bool) -> io::Result<Option<String>> {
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
        let mut name = String::with_capacity(69);
        for byte in sha256 {
            // Writing to a string never fails.
            let _ = write!(name, "{byte:02x}");
        }
        self.dir.join(name + ".snap")
    }

    /// Reads, checks and decodes `archive`, and keeps it, on disk for good;
    /// its state is staged. One that is refused leaves nothing behind; only
    /// when the last sync fails its file stays, as an earlier entry may name
    /// it too. Blocks for as long as the archive takes to arrive and to
    /// decode.
    ///
    /// # Errors
    /// [`RestoreError`] for an archive that is not valid or over the limits,
    /// one no server could apply, and a file that cannot be written.
    pub(crate) fn hold(&self, archive: Box<dyn Read + Send>) -> Result<ArchiveId, RestoreError> {
        // At most one state beside the one in use.
        self.unstage();
        let tmp = self.dir.join(format!("{}.tmp", Uuid::new_v4().simple()));
        let held = self.receive(archive, &tmp);
        if held.is_err() {
            // The next start deletes it otherwise.
            let _ = fs::remove_file(&tmp);
        }
        held
    }

    /// [`Archives::hold`] by way of the temporary file `tmp`.
    fn receive(&self, archive: impl Read, tmp: &Path) -> Result<ArchiveId, RestoreError> {
        let mut file = File::create_new(tmp).map_err(failed)?;
        let cap = largest_archive(self.limits);
        let (id, archive) = read(archive, &mut file, cap, self.limits)?;
        let index = archive.meta.index;
        // An index this high would halt every server that applies the entry,
        // or the next one.
        if index > u64::MAX / 2 {
            return Err(RestoreError::Index(index));
        }
        let state = decode(&archive)?;
        file.sync_all().map_err(failed)?;
        fs::rename(tmp, self.path(&id.sha256)).map_err(failed)?;
        let dir = File::open(&self.dir).map_err(failed)?;
        dir.sync_all().map_err(failed)?;
        *self.staged() = Some((id, index, state));
        Ok(id)
    }

    /// Whether the archive `id` is on this server's disk.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "for servers that pull archives")
    )]
    pub(crate) fn has(&self, id: &ArchiveId) -> bool {
        fs::metadata(self.path(&id.sha256)).is_ok_and(|m| m.len() == id.size)
    }

    /// Up to `len` bytes of the archive `sha256` from `offset`; none from
    /// its end on.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "for servers that pull archives")
    )]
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
        let staged = self.staged().take_if(|(held, ..)| held == id);
        if let Some((_, index, state)) = staged {
            return Ok((index, state));
        }
        let file = File::open(self.path(&id.sha256)).map_err(failed)?;
        // It was within the limits this server had when it took it.
        let (found, archive) = read(file, io::sink(), id.size, Limits::DEFAULT)?;
        if found != *id {
            return Err(refused(ArchiveError::Checksum("archive")));
        }
        Ok((archive.meta.index, decode(&archive)?))
    }

    /// Drops the staged state; its file stays.
    pub(crate) fn unstage(&self) {
        *self.staged() = None;
    }

    fn staged(&self) -> MutexGuard<'_, Option<Staged>> {
        self.staged.lock().unwrap_or_else(PoisonError::into_inner)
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
    #![allow(clippy::unwrap_used)] // test-only

    use ronin_fsm::archive::{Configuration, SnapshotMeta, write_archive};
    use ronin_state::StateExt as _;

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
        archives.unstage();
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
        assert_eq!(archives.tidy(&[], false).unwrap(), None);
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

        let line = archives.tidy(&[id], false).unwrap().unwrap();
        assert!(line.contains(archives.dir.to_str().unwrap()), "{line}");
        assert!(!line.contains('\n'), "{line}");
        assert_eq!(ours.map(there), [true, false]);

        assert_eq!(archives.tidy(&[id], true).unwrap(), None);
        assert!(!there(ours[0]));
        assert!(archives.has(&id));
        assert_eq!(archives.tidy(&[id], false).unwrap(), None);
        assert!(others.iter().all(|name| there(name)));
        archives.tidy(&[], true).unwrap();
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
