//! The store, its readers and write transactions (STS-1, STS-3).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::Arc;

use arc_swap::ArcSwap;
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, JobSubmission, JobSummary, Namespace, Node, NodePool,
    SchedulerConfiguration, SnapshotIndexEntry,
};

use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::variable::Variable;

use crate::snapshot::{Record, Records, SnapshotError};
use crate::state::{Index, NsKey, State};
use crate::table::Table;
use crate::watch::{Hub, Slot, Watch, WatchKey, WatchSet};

/// A state store error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// A transaction must move the store forward: Raft applies each index once
    /// and in order.
    #[error("transaction index {index} is not after the store index {current}")]
    IndexNotAfter {
        /// The index the transaction was opened at.
        index: u64,
        /// The store's index.
        current: u64,
    },
}

/// A consistent, immutable view of the state at one Raft index.
///
/// Taking a snapshot is a single atomic load; it never blocks the writer or
/// other readers, and later writes never change it. Read through
/// [`State`]'s methods.
#[derive(Debug, Clone)]
pub struct Snapshot(Arc<State>);

impl Deref for Snapshot {
    type Target = State;

    fn deref(&self) -> &State {
        &self.0
    }
}

/// An object of a table the event stream reports (H18, plan Q112).
#[derive(Debug, Clone, PartialEq)]
pub enum Object {
    /// A job's current version.
    Job(Arc<Job>),
    /// An evaluation.
    Eval(Arc<Evaluation>),
    /// An allocation.
    Alloc(Arc<Allocation>),
    /// A deployment.
    Deployment(Arc<Deployment>),
    /// A node.
    Node(Arc<Node>),
    /// A node pool.
    NodePool(Arc<NodePool>),
    /// A variable.
    Variable(Arc<Variable>),
}

/// One object a transaction wrote: its last value, or the object it
/// deleted.
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    /// The object.
    pub object: Object,
    /// Whether the transaction deleted it.
    pub deleted: bool,
}

/// What identifies an object in the journal: its table and its key.
type ObjectKey = (u8, String, String);

impl Object {
    fn key(&self) -> ObjectKey {
        match self {
            Self::Job(j) => (0, j.namespace.clone(), j.id.clone()),
            Self::Eval(e) => (1, String::new(), e.id.clone()),
            Self::Alloc(a) => (2, String::new(), a.id.clone()),
            Self::Deployment(d) => (3, String::new(), d.id.clone()),
            Self::Node(n) => (4, String::new(), n.id.clone()),
            Self::NodePool(p) => (5, String::new(), p.name.clone()),
            Self::Variable(v) => (6, v.namespace.clone(), v.path.clone()),
        }
    }
}

/// The objects a transaction upserted or deleted: one entry per object,
/// with its last value, in the order of its first write.
#[derive(Debug, Default)]
struct Journal {
    changes: Vec<Change>,
    positions: BTreeMap<ObjectKey, usize>,
}

impl Journal {
    fn record(&mut self, object: Object, deleted: bool) {
        let key = object.key();
        let change = Change { object, deleted };
        if let Some(slot) = self
            .positions
            .get(&key)
            .and_then(|&i| self.changes.get_mut(i))
        {
            *slot = change;
        } else {
            self.positions.insert(key, self.changes.len());
            self.changes.push(change);
        }
    }
}

/// What the store and its readers share.
#[derive(Debug, Default)]
struct Shared {
    root: ArcSwap<State>,
    hub: Hub,
}

impl Shared {
    fn snapshot(&self) -> Snapshot {
        Snapshot(self.root.load_full())
    }

    fn watch(&self, set: &WatchSet, index: u64) -> Watch {
        Watch::new(&self.hub, set, &self.root.load(), index)
    }
}

/// The index a decoded snapshot's tables carry until
/// [`StateStore::install`] gives them the real one.
const UNINSTALLED: u64 = u64::MAX;

/// A snapshot's state, decoded by [`StateStore::decode_snapshot`] and not
/// yet installed.
#[derive(Debug, Clone)]
pub struct Decoded(State);

/// The state store: one writer (the FSM) and any number of [`StateReader`]s.
///
/// The store holds the current [`State`] behind an atomic pointer. A write
/// builds the next state from a cheap clone of the current one in a [`Txn`]
/// and publishes it on [`Txn::commit`]. The store is not `Clone`, and
/// [`txn`](Self::txn) takes `&mut self`, so there is exactly one writer.
#[derive(Debug, Default)]
pub struct StateStore {
    shared: Arc<Shared>,
}

/// A cloneable read handle on a [`StateStore`].
#[derive(Debug, Clone)]
pub struct StateReader {
    shared: Arc<Shared>,
}

impl StateReader {
    /// The latest committed state.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        self.shared.snapshot()
    }

    /// Waits until a table or key in `set` changes after Raft index `index`
    /// (normally the index of the snapshot the query ran on). Completes at
    /// once if that already happened. May complete spuriously; re-run the
    /// query and compare its index.
    pub fn watch(&self, set: &WatchSet, index: u64) -> Watch {
        self.shared.watch(set, index)
    }

    /// Registrations of pending watches, one per watched table or key
    /// bucket, for metrics. Watches dropped without a change (timed-out
    /// queries) count until their slot is swept or changes.
    #[must_use]
    pub fn watch_registrations(&self) -> usize {
        self.shared.hub.registered()
    }
}

impl StateStore {
    /// An empty store at index 0.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The latest committed state.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        self.shared.snapshot()
    }

    /// A read handle that sees every later commit.
    #[must_use]
    pub fn reader(&self) -> StateReader {
        StateReader {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Replaces the whole state with the `state.bin` of a snapshot taken at
    /// Raft index `index` (SNAP-001), and wakes every watch:
    /// [`StateStore::decode_snapshot`], then [`StateStore::install`].
    ///
    /// # Errors
    /// [`SnapshotError::ZeroIndex`] for index 0; [`SnapshotError::Header`] or
    /// [`SnapshotError::Record`] for malformed input. On error the store is
    /// unchanged.
    pub fn restore(&mut self, index: u64, state_bin: &[u8]) -> Result<Snapshot, SnapshotError> {
        self.install(index, Self::decode_snapshot(state_bin)?)
    }

    /// Decodes the `state.bin` of a snapshot without a store, so that a
    /// caller can do it off its locks (H16 review minor). Record types the
    /// store does not model are kept and written back by
    /// [`State::write_snapshot`]. Table indexes come from the snapshot's
    /// index records; a table with data but no index record takes the index
    /// [`StateStore::install`] is given.
    ///
    /// # Errors
    /// [`SnapshotError::Header`] or [`SnapshotError::Record`] for malformed
    /// input.
    pub fn decode_snapshot(state_bin: &[u8]) -> Result<Decoded, SnapshotError> {
        let mut scratch = StateStore::new();
        let mut txn = Txn {
            store: &mut scratch,
            state: State::default(),
            index: UNINSTALLED,
            touched: BTreeSet::new(),
            journal: Journal::default(),
        };
        let mut table_index = Vec::new();
        for rec in Records::new(state_bin)? {
            txn.apply(rec?, &mut table_index);
        }
        for e in table_index {
            match Table::from_name(&e.key) {
                Some(t) => {
                    txn.state.table_index.insert(t, e.value);
                }
                None => {
                    txn.state.other_table_index.insert(e.key, e.value);
                }
            }
        }
        Ok(Decoded(txn.state))
    }

    /// Replaces the whole state with `decoded` at Raft index `index`, and
    /// wakes every watch.
    ///
    /// # Errors
    /// [`SnapshotError::ZeroIndex`] for index 0; the store is then unchanged.
    pub fn install(&mut self, index: u64, decoded: Decoded) -> Result<Snapshot, SnapshotError> {
        if index == 0 {
            return Err(SnapshotError::ZeroIndex);
        }
        let mut state = decoded.0;
        let installed = |v: &u64| if *v == UNINSTALLED { index } else { *v };
        state.table_index = state
            .table_index
            .iter()
            .map(|(k, v)| (*k, installed(v)))
            .collect();
        state.bucket_index = state
            .bucket_index
            .iter()
            .map(|(k, v)| (*k, installed(v)))
            .collect();
        state.index = index;
        state.restored_at = index;
        let state = Arc::new(state);
        self.shared.root.store(Arc::clone(&state));
        self.shared.hub.fire_all();
        Ok(Snapshot(state))
    }

    /// Opens a write transaction for the Raft entry at `index`.
    ///
    /// Nothing is visible to readers until [`Txn::commit`]; dropping the
    /// transaction discards its writes and wakes nobody.
    ///
    /// # Errors
    /// [`Error::IndexNotAfter`] if `index` is not greater than the store's
    /// current index.
    pub fn txn(&mut self, index: u64) -> Result<Txn<'_>, Error> {
        let state = State::clone(&self.shared.root.load());
        if index <= state.index {
            return Err(Error::IndexNotAfter {
                index,
                current: state.index,
            });
        }
        Ok(Txn {
            store: self,
            state,
            index,
            touched: BTreeSet::new(),
            journal: Journal::default(),
        })
    }

    /// Opens a write transaction at the store's current index + 1: the
    /// next entry of a log that only this store's owner writes.
    pub fn next_txn(&mut self) -> Txn<'_> {
        let state = State::clone(&self.shared.root.load());
        let index = state.index + 1;
        Txn {
            store: self,
            state,
            index,
            touched: BTreeSet::new(),
            journal: Journal::default(),
        }
    }
}

/// A write transaction at one Raft index.
///
/// Every write sets the index of the changed table and of the watch keys it
/// affects to the transaction's index. A delete of a missing object changes
/// nothing.
///
/// The public writes of jobs, evaluations, allocations, deployments, nodes,
/// node pools and variables are journaled ([`Txn::changes`]); restoring a
/// snapshot is not.
#[derive(Debug)]
pub struct Txn<'a> {
    store: &'a mut StateStore,
    state: State,
    index: u64,
    touched: BTreeSet<Slot>,
    journal: Journal,
}

fn file<G: Ord + Clone>(index: &mut Index<G>, group: G, id: &str) {
    index.insert((group, id.to_owned()));
}

fn unfile<G: Ord + Clone>(index: &mut Index<G>, group: G, id: &str) {
    index.remove(&(group, id.to_owned()));
}

fn ns_key(namespace: &str, id: &str) -> NsKey {
    (namespace.to_owned(), id.to_owned())
}

impl Txn<'_> {
    /// The Raft index this transaction writes at.
    #[must_use]
    pub fn index(&self) -> u64 {
        self.index
    }

    /// The state including this transaction's writes so far.
    #[must_use]
    pub fn state(&self) -> &State {
        &self.state
    }

    /// The objects of the journaled tables this transaction upserted or
    /// deleted so far: one entry per object, with its last value, in the
    /// order of its first write. A deletion carries the deleted object; a
    /// delete of a missing object is no change.
    #[must_use]
    pub fn changes(&self) -> Vec<Change> {
        self.journal.changes.clone()
    }

    /// Publishes the writes to all readers, wakes the watches on what changed
    /// and returns the new state.
    #[allow(
        clippy::must_use_candidate,
        reason = "the FSM commits for the side effect; the snapshot is a convenience"
    )]
    pub fn commit(mut self) -> Snapshot {
        self.state.index = self.index;
        let state = Arc::new(self.state);
        let shared = &self.store.shared;
        // Publish first: a woken query must find the change (STS-3).
        shared.root.store(Arc::clone(&state));
        shared.hub.fire(&self.touched);
        Snapshot(state)
    }

    /// Sets a table's index directly, for restoring a snapshot's index records.
    pub fn set_table_index(&mut self, table: Table, index: u64) {
        self.state.table_index.insert(table, index);
        self.touched.insert(Slot::Table(table));
    }

    /// Moves `table`'s index to the transaction's index without writing an
    /// object in it, and wakes its watchers (a summary reconcile without
    /// jobs, jobs HTTP API plan Q127).
    pub fn touch_table(&mut self, table: Table) {
        self.touch(table, &[]);
    }

    /// Applies one restored record. Index records are collected into
    /// `table_index`: they apply after all data, which sets indexes too.
    fn apply(&mut self, rec: Record, table_index: &mut Vec<SnapshotIndexEntry>) {
        match rec {
            Record::Node(v) => self.upsert_node_arc(&Arc::new(v)),
            Record::Job(v) => self.upsert_job_arc(Arc::new(v)),
            Record::Eval(v) => self.upsert_eval_arc(&Arc::new(v)),
            Record::Alloc(v) => self.upsert_alloc_arc(&Arc::new(v)),
            Record::JobSummary(v) => self.upsert_job_summary(v),
            Record::JobVersion(v) => self.upsert_job_version(v),
            Record::JobSubmission(v) => self.upsert_job_submission(v),
            Record::Deployment(v) => self.upsert_deployment_arc(&Arc::new(v)),
            Record::NodePool(v) => self.upsert_node_pool_arc(Arc::new(v)),
            Record::Namespace(v) => self.upsert_namespace(v),
            Record::SchedulerConfig(v) => self.set_scheduler_config(v),
            Record::Opaque(kind, raw) => self.state.opaque.push_back((kind, raw)),
            Record::Index(e) => table_index.push(e),
        }
    }

    fn touch(&mut self, table: Table, keys: &[WatchKey]) {
        self.state.table_index.insert(table, self.index);
        self.touched.insert(Slot::Table(table));
        for key in keys {
            let b = key.bucket();
            self.state.bucket_index.insert(b, self.index);
            self.touched.insert(Slot::Bucket(b));
        }
    }

    // --- nodes ---

    /// Inserts or replaces a node.
    pub fn upsert_node(&mut self, node: impl Into<Arc<Node>>) {
        let node = node.into();
        self.upsert_node_arc(&node);
        self.journal.record(Object::Node(node), false);
    }

    fn upsert_node_arc(&mut self, node: &Arc<Node>) {
        let mut keys = vec![
            WatchKey::Node(node.id.clone()),
            WatchKey::NodesByPool(node.node_pool.clone()),
        ];
        if let Some(old) = self.state.nodes.insert(node.id.clone(), Arc::clone(node)) {
            unfile(
                &mut self.state.nodes_by_pool,
                old.node_pool.clone(),
                &old.id,
            );
            keys.push(WatchKey::NodesByPool(old.node_pool.clone()));
        }
        file(
            &mut self.state.nodes_by_pool,
            node.node_pool.clone(),
            &node.id,
        );
        self.touch(Table::Nodes, &keys);
    }

    /// Removes a node and returns it.
    pub fn delete_node(&mut self, id: &str) -> Option<Arc<Node>> {
        let old = self.state.nodes.remove(id)?;
        unfile(
            &mut self.state.nodes_by_pool,
            old.node_pool.clone(),
            &old.id,
        );
        self.touch(
            Table::Nodes,
            &[
                WatchKey::Node(old.id.clone()),
                WatchKey::NodesByPool(old.node_pool.clone()),
            ],
        );
        self.journal.record(Object::Node(Arc::clone(&old)), true);
        Some(old)
    }

    // --- jobs ---

    /// Inserts or replaces the current version of a job.
    pub fn upsert_job(&mut self, job: impl Into<Arc<Job>>) {
        let job = job.into();
        self.upsert_job_arc(Arc::clone(&job));
        self.journal.record(Object::Job(job), false);
    }

    fn upsert_job_arc(&mut self, job: Arc<Job>) {
        let key = WatchKey::Job(job.namespace.clone(), job.id.clone());
        if !job.parent_id.is_empty() {
            file(
                &mut self.state.jobs_by_parent,
                ns_key(&job.namespace, &job.parent_id),
                &job.id,
            );
        }
        let parent = job.parent_id.clone();
        if let Some(old) = self.state.jobs.insert(ns_key(&job.namespace, &job.id), job) {
            self.unfile_child(&old, &parent);
        }
        self.touch(Table::Jobs, &[key]);
    }

    /// Removes the current version of a job and returns it. Stored versions
    /// and the summary stay until deleted separately.
    pub fn delete_job(&mut self, namespace: &str, id: &str) -> Option<Arc<Job>> {
        let old = self.state.jobs.remove(&ns_key(namespace, id))?;
        self.unfile_child(&old, "");
        self.touch(
            Table::Jobs,
            &[WatchKey::Job(namespace.to_owned(), id.to_owned())],
        );
        self.journal.record(Object::Job(Arc::clone(&old)), true);
        Some(old)
    }

    /// Drops `old` from its parent's children unless its parent stays
    /// `kept`.
    fn unfile_child(&mut self, old: &Job, kept: &str) {
        if !old.parent_id.is_empty() && old.parent_id != kept {
            unfile(
                &mut self.state.jobs_by_parent,
                ns_key(&old.namespace, &old.parent_id),
                &old.id,
            );
        }
    }

    /// Inserts or replaces one stored version of a job (keyed by its
    /// `Version`).
    pub fn upsert_job_version(&mut self, job: impl Into<Arc<Job>>) {
        self.upsert_job_version_arc(job.into());
    }

    fn upsert_job_version_arc(&mut self, job: Arc<Job>) {
        let key = WatchKey::JobVersions(job.namespace.clone(), job.id.clone());
        self.state
            .job_versions
            .insert((job.namespace.clone(), job.id.clone(), job.version), job);
        self.touch(Table::JobVersion, &[key]);
    }

    /// Removes one stored version of a job and returns it.
    pub fn delete_job_version(
        &mut self,
        namespace: &str,
        id: &str,
        version: u64,
    ) -> Option<Arc<Job>> {
        let old =
            self.state
                .job_versions
                .remove(&(namespace.to_owned(), id.to_owned(), version))?;
        self.touch(
            Table::JobVersion,
            &[WatchKey::JobVersions(namespace.to_owned(), id.to_owned())],
        );
        Some(old)
    }

    /// Inserts or replaces the submission of one job version (keyed by its
    /// `Namespace`, `JobID` and `Version`; plan Q124).
    pub fn upsert_job_submission(&mut self, submission: impl Into<Arc<JobSubmission>>) {
        let s: Arc<JobSubmission> = submission.into();
        self.state
            .job_submissions
            .insert((s.namespace.clone(), s.job_id.clone(), s.version), s);
        self.touch(Table::JobSubmission, &[]);
    }

    /// Removes the submission of one job version and returns it.
    pub fn delete_job_submission(
        &mut self,
        namespace: &str,
        id: &str,
        version: u64,
    ) -> Option<Arc<JobSubmission>> {
        let old =
            self.state
                .job_submissions
                .remove(&(namespace.to_owned(), id.to_owned(), version))?;
        self.touch(Table::JobSubmission, &[]);
        Some(old)
    }

    /// Inserts or replaces a job summary.
    pub fn upsert_job_summary(&mut self, summary: impl Into<Arc<JobSummary>>) {
        self.upsert_job_summary_arc(summary.into());
    }

    fn upsert_job_summary_arc(&mut self, summary: Arc<JobSummary>) {
        let key = WatchKey::JobSummary(summary.namespace.clone(), summary.job_id.clone());
        self.state
            .job_summaries
            .insert(ns_key(&summary.namespace, &summary.job_id), summary);
        self.touch(Table::JobSummary, &[key]);
    }

    /// Removes a job summary and returns it.
    pub fn delete_job_summary(&mut self, namespace: &str, job_id: &str) -> Option<Arc<JobSummary>> {
        let old = self
            .state
            .job_summaries
            .remove(&ns_key(namespace, job_id))?;
        self.touch(
            Table::JobSummary,
            &[WatchKey::JobSummary(
                namespace.to_owned(),
                job_id.to_owned(),
            )],
        );
        Some(old)
    }

    // --- evaluations ---

    /// Inserts or replaces an evaluation.
    pub fn upsert_eval(&mut self, eval: impl Into<Arc<Evaluation>>) {
        let eval = eval.into();
        self.upsert_eval_arc(&eval);
        self.journal.record(Object::Eval(eval), false);
    }

    fn upsert_eval_arc(&mut self, eval: &Arc<Evaluation>) {
        let mut keys = vec![
            WatchKey::Eval(eval.id.clone()),
            WatchKey::EvalsByJob(eval.namespace.clone(), eval.job_id.clone()),
        ];
        if let Some(old) = self.state.evals.insert(eval.id.clone(), Arc::clone(eval)) {
            unfile(
                &mut self.state.evals_by_job,
                ns_key(&old.namespace, &old.job_id),
                &old.id,
            );
            keys.push(WatchKey::EvalsByJob(
                old.namespace.clone(),
                old.job_id.clone(),
            ));
        }
        file(
            &mut self.state.evals_by_job,
            ns_key(&eval.namespace, &eval.job_id),
            &eval.id,
        );
        self.touch(Table::Evals, &keys);
    }

    /// Removes an evaluation and returns it.
    pub fn delete_eval(&mut self, id: &str) -> Option<Arc<Evaluation>> {
        let old = self.delete_eval_unindexed(id)?;
        self.touch(
            Table::Evals,
            &[
                WatchKey::Eval(old.id.clone()),
                WatchKey::EvalsByJob(old.namespace.clone(), old.job_id.clone()),
            ],
        );
        Some(old)
    }

    /// Removes an evaluation and returns it, without moving any index or
    /// waking a watcher: an evaluation delete by filter leaves the
    /// evaluations' index where it was (observed on the 2.0.7 reference,
    /// 2026-12-19 — `docs/protocol/http-api.md` (`DELETE
    /// /v1/evaluations`); jobs HTTP API plan Q128).
    pub fn delete_eval_unindexed(&mut self, id: &str) -> Option<Arc<Evaluation>> {
        let old = self.state.evals.remove(id)?;
        unfile(
            &mut self.state.evals_by_job,
            ns_key(&old.namespace, &old.job_id),
            &old.id,
        );
        self.journal.record(Object::Eval(Arc::clone(&old)), true);
        Some(old)
    }

    // --- allocations ---

    fn alloc_keys(a: &Allocation, keys: &mut Vec<WatchKey>) {
        keys.extend([
            WatchKey::AllocsByNode(a.node_id.clone()),
            WatchKey::AllocsByJob(a.namespace.clone(), a.job_id.clone()),
            WatchKey::AllocsByEval(a.eval_id.clone()),
            WatchKey::AllocsByDeployment(a.deployment_id.clone()),
        ]);
    }

    fn unfile_alloc(&mut self, a: &Allocation) {
        let s = &mut self.state;
        unfile(&mut s.allocs_by_node, a.node_id.clone(), &a.id);
        unfile(&mut s.allocs_by_job, ns_key(&a.namespace, &a.job_id), &a.id);
        unfile(&mut s.allocs_by_eval, a.eval_id.clone(), &a.id);
        unfile(&mut s.allocs_by_deployment, a.deployment_id.clone(), &a.id);
    }

    /// Inserts or replaces an allocation.
    pub fn upsert_alloc(&mut self, alloc: impl Into<Arc<Allocation>>) {
        let alloc = alloc.into();
        self.upsert_alloc_arc(&alloc);
        self.journal.record(Object::Alloc(alloc), false);
    }

    fn upsert_alloc_arc(&mut self, a: &Arc<Allocation>) {
        let mut keys = vec![WatchKey::Alloc(a.id.clone())];
        Self::alloc_keys(a, &mut keys);
        if let Some(old) = self.state.allocs.insert(a.id.clone(), Arc::clone(a)) {
            self.unfile_alloc(&old);
            Self::alloc_keys(&old, &mut keys);
        }
        let s = &mut self.state;
        file(&mut s.allocs_by_node, a.node_id.clone(), &a.id);
        file(&mut s.allocs_by_job, ns_key(&a.namespace, &a.job_id), &a.id);
        file(&mut s.allocs_by_eval, a.eval_id.clone(), &a.id);
        file(&mut s.allocs_by_deployment, a.deployment_id.clone(), &a.id);
        self.touch(Table::Allocs, &keys);
    }

    /// Removes an allocation and returns it.
    pub fn delete_alloc(&mut self, id: &str) -> Option<Arc<Allocation>> {
        let old = self.state.allocs.remove(id)?;
        self.unfile_alloc(&old);
        let mut keys = vec![WatchKey::Alloc(old.id.clone())];
        Self::alloc_keys(&old, &mut keys);
        self.touch(Table::Allocs, &keys);
        self.journal.record(Object::Alloc(Arc::clone(&old)), true);
        Some(old)
    }

    // --- deployments ---

    /// Inserts or replaces a deployment.
    pub fn upsert_deployment(&mut self, deployment: impl Into<Arc<Deployment>>) {
        let deployment = deployment.into();
        self.upsert_deployment_arc(&deployment);
        self.journal.record(Object::Deployment(deployment), false);
    }

    fn upsert_deployment_arc(&mut self, d: &Arc<Deployment>) {
        let mut keys = vec![
            WatchKey::Deployment(d.id.clone()),
            WatchKey::DeploymentsByJob(d.namespace.clone(), d.job_id.clone()),
        ];
        if let Some(old) = self.state.deployments.insert(d.id.clone(), Arc::clone(d)) {
            unfile(
                &mut self.state.deployments_by_job,
                ns_key(&old.namespace, &old.job_id),
                &old.id,
            );
            keys.push(WatchKey::DeploymentsByJob(
                old.namespace.clone(),
                old.job_id.clone(),
            ));
        }
        file(
            &mut self.state.deployments_by_job,
            ns_key(&d.namespace, &d.job_id),
            &d.id,
        );
        self.touch(Table::Deployment, &keys);
    }

    /// Removes a deployment and returns it.
    pub fn delete_deployment(&mut self, id: &str) -> Option<Arc<Deployment>> {
        let old = self.state.deployments.remove(id)?;
        unfile(
            &mut self.state.deployments_by_job,
            ns_key(&old.namespace, &old.job_id),
            &old.id,
        );
        self.touch(
            Table::Deployment,
            &[
                WatchKey::Deployment(old.id.clone()),
                WatchKey::DeploymentsByJob(old.namespace.clone(), old.job_id.clone()),
            ],
        );
        self.journal
            .record(Object::Deployment(Arc::clone(&old)), true);
        Some(old)
    }

    // --- namespaces and node pools ---

    /// Inserts or replaces a namespace.
    pub fn upsert_namespace(&mut self, namespace: impl Into<Arc<Namespace>>) {
        self.upsert_namespace_arc(namespace.into());
    }

    fn upsert_namespace_arc(&mut self, ns: Arc<Namespace>) {
        let key = WatchKey::Namespace(ns.name.clone());
        self.state.namespaces.insert(ns.name.clone(), ns);
        self.touch(Table::Namespaces, &[key]);
    }

    /// Removes a namespace and returns it.
    pub fn delete_namespace(&mut self, name: &str) -> Option<Arc<Namespace>> {
        let old = self.state.namespaces.remove(name)?;
        self.touch(Table::Namespaces, &[WatchKey::Namespace(name.to_owned())]);
        Some(old)
    }

    /// Inserts or replaces a node pool.
    pub fn upsert_node_pool(&mut self, pool: impl Into<Arc<NodePool>>) {
        let pool = pool.into();
        self.upsert_node_pool_arc(Arc::clone(&pool));
        self.journal.record(Object::NodePool(pool), false);
    }

    fn upsert_node_pool_arc(&mut self, pool: Arc<NodePool>) {
        let key = WatchKey::NodePool(pool.name.clone());
        self.state.node_pools.insert(pool.name.clone(), pool);
        self.touch(Table::NodePools, &[key]);
    }

    /// Removes a node pool and returns it.
    pub fn delete_node_pool(&mut self, name: &str) -> Option<Arc<NodePool>> {
        let old = self.state.node_pools.remove(name)?;
        self.touch(Table::NodePools, &[WatchKey::NodePool(name.to_owned())]);
        self.journal
            .record(Object::NodePool(Arc::clone(&old)), true);
        Some(old)
    }

    // --- the scheduler configuration ---

    /// Writes the scheduler configuration, replacing the stored one.
    pub fn set_scheduler_config(&mut self, config: impl Into<Arc<SchedulerConfiguration>>) {
        self.state.scheduler_config = Some(config.into());
        self.touch(Table::SchedulerConfig, &[]);
    }

    // --- the autopilot configuration ---

    /// Writes the autopilot configuration, replacing the stored one. It has
    /// no table, so no table index moves and no blocking query wakes (its
    /// read does not block; plan Q104).
    pub fn set_autopilot_config(&mut self, config: impl Into<Arc<AutopilotConfig>>) {
        self.state.autopilot_config = Some(config.into());
    }

    // --- variables ---

    /// Inserts or replaces a variable.
    pub fn upsert_variable(&mut self, variable: impl Into<Arc<Variable>>) {
        let v: Arc<Variable> = variable.into();
        let key = WatchKey::Variable(v.namespace.clone(), v.path.clone());
        self.state
            .variables
            .insert(ns_key(&v.namespace, &v.path), Arc::clone(&v));
        self.touch(Table::Variables, &[key]);
        self.journal.record(Object::Variable(v), false);
    }

    /// Removes a variable and returns it. Removing a missing one still
    /// counts as a write of the table (a delete answers a new index).
    pub fn delete_variable(&mut self, namespace: &str, path: &str) -> Option<Arc<Variable>> {
        let old = self.state.variables.remove(&ns_key(namespace, path));
        self.touch(
            Table::Variables,
            &[WatchKey::Variable(namespace.to_owned(), path.to_owned())],
        );
        if let Some(v) = &old {
            self.journal.record(Object::Variable(Arc::clone(v)), true);
        }
        old
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-007 (snapshot restores emit nothing: restored records are
    // not journaled)
    #[test]
    fn restored_records_are_not_journaled() {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        let mut table_index = Vec::new();
        for rec in [
            Record::Node(Node {
                id: "n".into(),
                ..Default::default()
            }),
            Record::Job(Job {
                id: "j".into(),
                ..Default::default()
            }),
            Record::Eval(Evaluation {
                id: "e".into(),
                ..Default::default()
            }),
            Record::Alloc(Allocation {
                id: "a".into(),
                ..Default::default()
            }),
            Record::Deployment(Deployment {
                id: "d".into(),
                ..Default::default()
            }),
            Record::NodePool(NodePool {
                name: "p".into(),
                ..Default::default()
            }),
        ] {
            txn.apply(rec, &mut table_index);
        }
        let s = txn.state();
        assert_eq!(
            (
                s.node("n").is_some(),
                s.job("", "j").is_some(),
                s.eval("e").is_some(),
                s.alloc("a").is_some(),
                s.deployment("d").is_some(),
                s.node_pool("p").is_some(),
            ),
            (true, true, true, true, true, true),
            "restored"
        );
        assert!(txn.changes().is_empty(), "{:?}", txn.changes());
    }
}
