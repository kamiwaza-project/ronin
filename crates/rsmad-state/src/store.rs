//! The store, its readers and write transactions (STS-1).

use std::ops::Deref;
use std::sync::Arc;

use arc_swap::ArcSwap;
use rsmad_structs::{
    Allocation, Deployment, Evaluation, Job, JobSummary, Namespace, Node, NodePool,
};

use crate::state::{Index, NsKey, State};
use crate::table::Table;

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

/// The state store: one writer (the FSM) and any number of [`StateReader`]s.
///
/// The store holds the current [`State`] behind an atomic pointer. A write
/// builds the next state from a cheap clone of the current one in a [`Txn`]
/// and publishes it on [`Txn::commit`]. The store is not `Clone`, and
/// [`txn`](Self::txn) takes `&mut self`, so there is exactly one writer.
#[derive(Debug, Default)]
pub struct StateStore {
    root: Arc<ArcSwap<State>>,
}

/// A cloneable read handle on a [`StateStore`].
#[derive(Debug, Clone)]
pub struct StateReader {
    root: Arc<ArcSwap<State>>,
}

impl StateReader {
    /// The latest committed state.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot(self.root.load_full())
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
        Snapshot(self.root.load_full())
    }

    /// A read handle that sees every later commit.
    #[must_use]
    pub fn reader(&self) -> StateReader {
        StateReader {
            root: Arc::clone(&self.root),
        }
    }

    /// Opens a write transaction for the Raft entry at `index`.
    ///
    /// Nothing is visible to readers until [`Txn::commit`]; dropping the
    /// transaction discards its writes.
    ///
    /// # Errors
    /// [`Error::IndexNotAfter`] if `index` is not greater than the store's
    /// current index.
    pub fn txn(&mut self, index: u64) -> Result<Txn<'_>, Error> {
        let state = State::clone(&self.root.load());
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
        })
    }
}

/// A write transaction at one Raft index.
///
/// Every write sets the changed table's index to the transaction's index. A
/// delete of a missing object changes nothing.
#[derive(Debug)]
pub struct Txn<'a> {
    store: &'a mut StateStore,
    state: State,
    index: u64,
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

    /// Publishes the writes to all readers and returns the new state.
    #[allow(
        clippy::must_use_candidate,
        reason = "the FSM commits for the side effect; the snapshot is a convenience"
    )]
    pub fn commit(mut self) -> Snapshot {
        self.state.index = self.index;
        let state = Arc::new(self.state);
        self.store.root.store(Arc::clone(&state));
        Snapshot(state)
    }

    /// Sets a table's index directly, for restoring a snapshot's index records.
    pub fn set_table_index(&mut self, table: Table, index: u64) {
        self.state.table_index.insert(table, index);
    }

    fn touch(&mut self, table: Table) {
        self.state.table_index.insert(table, self.index);
    }

    // --- nodes ---

    /// Inserts or replaces a node.
    pub fn upsert_node(&mut self, node: impl Into<Arc<Node>>) {
        let node = node.into();
        if let Some(old) = self.state.nodes.insert(node.id.clone(), Arc::clone(&node)) {
            unfile(
                &mut self.state.nodes_by_pool,
                old.node_pool.clone(),
                &old.id,
            );
        }
        file(
            &mut self.state.nodes_by_pool,
            node.node_pool.clone(),
            &node.id,
        );
        self.touch(Table::Nodes);
    }

    /// Removes a node and returns it.
    pub fn delete_node(&mut self, id: &str) -> Option<Arc<Node>> {
        let old = self.state.nodes.remove(id)?;
        unfile(
            &mut self.state.nodes_by_pool,
            old.node_pool.clone(),
            &old.id,
        );
        self.touch(Table::Nodes);
        Some(old)
    }

    // --- jobs ---

    /// Inserts or replaces the current version of a job.
    pub fn upsert_job(&mut self, job: impl Into<Arc<Job>>) {
        let job = job.into();
        self.state.jobs.insert(ns_key(&job.namespace, &job.id), job);
        self.touch(Table::Jobs);
    }

    /// Removes the current version of a job and returns it. Stored versions
    /// and the summary stay until deleted separately.
    pub fn delete_job(&mut self, namespace: &str, id: &str) -> Option<Arc<Job>> {
        let old = self.state.jobs.remove(&ns_key(namespace, id))?;
        self.touch(Table::Jobs);
        Some(old)
    }

    /// Inserts or replaces one stored version of a job (keyed by its
    /// `Version`).
    pub fn upsert_job_version(&mut self, job: impl Into<Arc<Job>>) {
        let job = job.into();
        self.state
            .job_versions
            .insert((job.namespace.clone(), job.id.clone(), job.version), job);
        self.touch(Table::JobVersion);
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
        self.touch(Table::JobVersion);
        Some(old)
    }

    /// Inserts or replaces a job summary.
    pub fn upsert_job_summary(&mut self, summary: impl Into<Arc<JobSummary>>) {
        let summary = summary.into();
        self.state
            .job_summaries
            .insert(ns_key(&summary.namespace, &summary.job_id), summary);
        self.touch(Table::JobSummary);
    }

    /// Removes a job summary and returns it.
    pub fn delete_job_summary(&mut self, namespace: &str, job_id: &str) -> Option<Arc<JobSummary>> {
        let old = self
            .state
            .job_summaries
            .remove(&ns_key(namespace, job_id))?;
        self.touch(Table::JobSummary);
        Some(old)
    }

    // --- evaluations ---

    /// Inserts or replaces an evaluation.
    pub fn upsert_eval(&mut self, eval: impl Into<Arc<Evaluation>>) {
        let eval = eval.into();
        if let Some(old) = self.state.evals.insert(eval.id.clone(), Arc::clone(&eval)) {
            unfile(
                &mut self.state.evals_by_job,
                ns_key(&old.namespace, &old.job_id),
                &old.id,
            );
        }
        file(
            &mut self.state.evals_by_job,
            ns_key(&eval.namespace, &eval.job_id),
            &eval.id,
        );
        self.touch(Table::Evals);
    }

    /// Removes an evaluation and returns it.
    pub fn delete_eval(&mut self, id: &str) -> Option<Arc<Evaluation>> {
        let old = self.state.evals.remove(id)?;
        unfile(
            &mut self.state.evals_by_job,
            ns_key(&old.namespace, &old.job_id),
            &old.id,
        );
        self.touch(Table::Evals);
        Some(old)
    }

    // --- allocations ---

    fn unfile_alloc(&mut self, a: &Allocation) {
        let s = &mut self.state;
        unfile(&mut s.allocs_by_node, a.node_id.clone(), &a.id);
        unfile(&mut s.allocs_by_job, ns_key(&a.namespace, &a.job_id), &a.id);
        unfile(&mut s.allocs_by_eval, a.eval_id.clone(), &a.id);
        unfile(&mut s.allocs_by_deployment, a.deployment_id.clone(), &a.id);
    }

    /// Inserts or replaces an allocation.
    pub fn upsert_alloc(&mut self, alloc: impl Into<Arc<Allocation>>) {
        let a = alloc.into();
        if let Some(old) = self.state.allocs.insert(a.id.clone(), Arc::clone(&a)) {
            self.unfile_alloc(&old);
        }
        let s = &mut self.state;
        file(&mut s.allocs_by_node, a.node_id.clone(), &a.id);
        file(&mut s.allocs_by_job, ns_key(&a.namespace, &a.job_id), &a.id);
        file(&mut s.allocs_by_eval, a.eval_id.clone(), &a.id);
        file(&mut s.allocs_by_deployment, a.deployment_id.clone(), &a.id);
        self.touch(Table::Allocs);
    }

    /// Removes an allocation and returns it.
    pub fn delete_alloc(&mut self, id: &str) -> Option<Arc<Allocation>> {
        let old = self.state.allocs.remove(id)?;
        self.unfile_alloc(&old);
        self.touch(Table::Allocs);
        Some(old)
    }

    // --- deployments ---

    /// Inserts or replaces a deployment.
    pub fn upsert_deployment(&mut self, deployment: impl Into<Arc<Deployment>>) {
        let d = deployment.into();
        if let Some(old) = self.state.deployments.insert(d.id.clone(), Arc::clone(&d)) {
            unfile(
                &mut self.state.deployments_by_job,
                ns_key(&old.namespace, &old.job_id),
                &old.id,
            );
        }
        file(
            &mut self.state.deployments_by_job,
            ns_key(&d.namespace, &d.job_id),
            &d.id,
        );
        self.touch(Table::Deployment);
    }

    /// Removes a deployment and returns it.
    pub fn delete_deployment(&mut self, id: &str) -> Option<Arc<Deployment>> {
        let old = self.state.deployments.remove(id)?;
        unfile(
            &mut self.state.deployments_by_job,
            ns_key(&old.namespace, &old.job_id),
            &old.id,
        );
        self.touch(Table::Deployment);
        Some(old)
    }

    // --- namespaces and node pools ---

    /// Inserts or replaces a namespace.
    pub fn upsert_namespace(&mut self, namespace: impl Into<Arc<Namespace>>) {
        let ns = namespace.into();
        self.state.namespaces.insert(ns.name.clone(), ns);
        self.touch(Table::Namespaces);
    }

    /// Removes a namespace and returns it.
    pub fn delete_namespace(&mut self, name: &str) -> Option<Arc<Namespace>> {
        let old = self.state.namespaces.remove(name)?;
        self.touch(Table::Namespaces);
        Some(old)
    }

    /// Inserts or replaces a node pool.
    pub fn upsert_node_pool(&mut self, pool: impl Into<Arc<NodePool>>) {
        let pool = pool.into();
        self.state.node_pools.insert(pool.name.clone(), pool);
        self.touch(Table::NodePools);
    }

    /// Removes a node pool and returns it.
    pub fn delete_node_pool(&mut self, name: &str) -> Option<Arc<NodePool>> {
        let old = self.state.node_pools.remove(name)?;
        self.touch(Table::NodePools);
        Some(old)
    }
}
