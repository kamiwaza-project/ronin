//! Watch sets for blocking queries (STS-3, BQ-1).
//!
//! A blocking query runs against a [`Snapshot`](crate::Snapshot), notes what
//! it read in a [`WatchSet`], and if its result is not newer than the
//! client's index, waits with [`StateReader::watch`](crate::StateReader::watch)
//! until something it read changes after the snapshot. Then it runs again.
//!
//! Interest is tracked per table and per key. Keys are hashed into
//! [`KEY_BUCKETS`] buckets, and every [`State`](crate::State) records the
//! Raft index of each bucket's last change. Two keys in one bucket can wake
//! each other: a spurious wakeup, which costs one re-run of the query and is
//! never wrong. A missed wakeup cannot happen: a waiter registers before it
//! checks the latest state, and a commit publishes its state before it wakes
//! anybody.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use arc_swap::ArcSwap;

use crate::state::State;
use crate::table::Table;

/// Number of buckets keys are hashed into.
pub const KEY_BUCKETS: u16 = 4096;

/// Something a query read and wants to hear about when it changes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[allow(missing_docs, reason = "each variant names the read it stands for")]
pub enum WatchKey {
    Node(String),
    NodesByPool(String),
    /// `(namespace, job id)`
    Job(String, String),
    /// `(namespace, job id)`
    JobVersions(String, String),
    /// `(namespace, job id)`
    JobSummary(String, String),
    Eval(String),
    /// `(namespace, job id)`
    EvalsByJob(String, String),
    Alloc(String),
    AllocsByNode(String),
    /// `(namespace, job id)`
    AllocsByJob(String, String),
    AllocsByEval(String),
    AllocsByDeployment(String),
    Deployment(String),
    /// `(namespace, job id)`
    DeploymentsByJob(String, String),
    Namespace(String),
    NodePool(String),
    /// `(namespace, path)`
    Variable(String, String),
}

impl WatchKey {
    /// The bucket this key's changes are recorded in.
    #[must_use]
    pub fn bucket(&self) -> u16 {
        let mut h = DefaultHasher::new();
        self.hash(&mut h);
        let b = h.finish() % u64::from(KEY_BUCKETS);
        u16::try_from(b).unwrap_or_default()
    }
}

/// A unit of change notification: a whole table or one key bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Slot {
    Table(Table),
    Bucket(u16),
}

impl Slot {
    /// The Raft index of the slot's last change in `state`.
    fn index(self, state: &State) -> u64 {
        let changed = match self {
            Self::Table(t) => state.table_index(t),
            Self::Bucket(b) => state.bucket_index(b),
        };
        changed.max(state.restored_at)
    }
}

/// What a query read: tables and keys.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatchSet {
    slots: BTreeSet<Slot>,
}

impl WatchSet {
    /// An empty set. Watching it waits forever (until the caller's timeout).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Watches every change to `table`.
    pub fn table(&mut self, table: Table) -> &mut Self {
        self.slots.insert(Slot::Table(table));
        self
    }

    /// Watches changes to `key`.
    pub fn key(&mut self, key: &WatchKey) -> &mut Self {
        self.slots.insert(Slot::Bucket(key.bucket()));
        self
    }

    /// Whether nothing is watched.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Whether `state` has a change to any watched table or key after `index`.
    #[must_use]
    pub fn changed_after(&self, state: &State, index: u64) -> bool {
        self.slots.iter().any(|s| s.index(state) > index)
    }
}

/// One waiting [`Watch`]: fired once, then done.
#[derive(Debug, Default)]
struct Waiter {
    fired: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl Waiter {
    fn fire(&self) {
        self.fired.store(true, Ordering::Release);
        if let Some(w) = lock(&self.waker).take() {
            w.wake();
        }
    }

    fn is_fired(&self) -> bool {
        self.fired.load(Ordering::Acquire)
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing under these locks can be left half-updated by a panic.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waiters by slot. Shared by the store and its readers.
#[derive(Debug, Default)]
pub(crate) struct Hub {
    waiters: Mutex<HashMap<Slot, Vec<Weak<Waiter>>>>,
}

impl Hub {
    fn register(&self, slots: &BTreeSet<Slot>, waiter: &Arc<Waiter>) {
        let mut map = lock(&self.waiters);
        for &slot in slots {
            let list = map.entry(slot).or_default();
            // Drop waiters that went away (timed-out queries) once the list
            // has doubled since the last sweep.
            if list.len() == list.capacity() {
                list.retain(|w| w.strong_count() > 0);
            }
            list.push(Arc::downgrade(waiter));
        }
    }

    /// Wakes everybody waiting on `slots`. Call after publishing the state
    /// that changed them.
    pub(crate) fn fire(&self, slots: &BTreeSet<Slot>) {
        let fired: Vec<Weak<Waiter>> = {
            let mut map = lock(&self.waiters);
            slots
                .iter()
                .filter_map(|s| map.remove(s))
                .flatten()
                .collect()
        };
        for w in fired.iter().filter_map(Weak::upgrade) {
            w.fire();
        }
    }

    /// Wakes every waiter (after a restore replaced the whole state).
    pub(crate) fn fire_all(&self) {
        let all: Vec<Weak<Waiter>> = lock(&self.waiters).drain().flat_map(|(_, v)| v).collect();
        for w in all.iter().filter_map(Weak::upgrade) {
            w.fire();
        }
    }

    /// Registered waiters, including ones that went away and are not swept
    /// yet.
    pub(crate) fn registered(&self) -> usize {
        lock(&self.waiters).values().map(Vec::len).sum()
    }
}

/// A future that completes when a watched table or key changes after the
/// index it was created with. It has no timeout of its own: wrap it in the
/// runtime's timer (`wait`, BQ-1).
#[derive(Debug)]
#[must_use = "a watch does nothing unless awaited"]
pub struct Watch {
    waiter: Arc<Waiter>,
}

impl Watch {
    /// Registers `set` with `hub`, then checks the state in `root` for
    /// changes after `index` that happened before registration. Loading
    /// after registering means a commit either shows in the load or fires
    /// this waiter.
    pub(crate) fn new(hub: &Hub, set: &WatchSet, root: &ArcSwap<State>, index: u64) -> Self {
        let waiter = Arc::new(Waiter::default());
        hub.register(&set.slots, &waiter);
        if set.changed_after(&root.load(), index) {
            waiter.fire();
        }
        Self { waiter }
    }
}

impl Future for Watch {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // Store the waker before checking: `fire` sets the flag before it
        // takes the waker under the same lock, so either it finds this waker
        // or this check sees the flag.
        *lock(&self.waiter.waker) = Some(cx.waker().clone());
        if self.waiter.is_fired() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}
