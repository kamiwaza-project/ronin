//! An in-memory [`ClusterView`] for tests (feature `testing`).

use std::sync::Arc;

use rsmad_structs::{Allocation, Job, Node};

use crate::view::ClusterView;

/// A [`ClusterView`] over plain lists, in insertion order.
#[derive(Debug, Clone, Default)]
pub struct MemView {
    /// The nodes.
    pub nodes: Vec<Arc<Node>>,
    /// The allocations.
    pub allocs: Vec<Arc<Allocation>>,
    /// The jobs.
    pub jobs: Vec<Arc<Job>>,
    /// The region.
    pub region: String,
}

impl MemView {
    /// An empty cluster in `region`.
    #[must_use]
    pub fn new(region: &str) -> Self {
        Self {
            region: region.to_owned(),
            ..Self::default()
        }
    }

    /// Adds a node.
    #[must_use]
    pub fn with_node(mut self, node: Node) -> Self {
        self.nodes.push(Arc::new(node));
        self
    }

    /// Adds an allocation.
    #[must_use]
    pub fn with_alloc(mut self, alloc: Allocation) -> Self {
        self.allocs.push(Arc::new(alloc));
        self
    }

    /// Adds a job.
    #[must_use]
    pub fn with_job(mut self, job: Job) -> Self {
        self.jobs.push(Arc::new(job));
        self
    }
}

impl ClusterView for MemView {
    fn nodes(&self) -> impl Iterator<Item = &Arc<Node>> {
        self.nodes.iter()
    }

    fn node(&self, id: &str) -> Option<&Arc<Node>> {
        self.nodes.iter().find(|n| n.id == id)
    }

    fn allocs_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Allocation>> {
        let node_id = node_id.to_owned();
        self.allocs.iter().filter(move |a| a.node_id == node_id)
    }

    fn allocs_by_job(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> impl Iterator<Item = &Arc<Allocation>> {
        let (namespace, job_id) = (namespace.to_owned(), job_id.to_owned());
        self.allocs
            .iter()
            .filter(move |a| a.namespace == namespace && a.job_id == job_id)
    }

    fn job(&self, namespace: &str, id: &str) -> Option<&Arc<Job>> {
        self.jobs
            .iter()
            .find(|j| j.namespace == namespace && j.id == id)
    }

    fn region(&self) -> &str {
        &self.region
    }
}
