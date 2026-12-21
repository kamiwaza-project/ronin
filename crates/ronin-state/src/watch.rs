//! The keys blocking queries watch (STS-3, BQ-1).
//!
//! A blocking query notes what it read in a [`WatchSet`](crate::WatchSet):
//! tables, and the [`WatchKey`]s of its lookups. kiyome-state hashes each key
//! into one of [`KEY_BUCKETS`](crate::KEY_BUCKETS) buckets and wakes the
//! query when one of them changes after the snapshot it ran on.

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
        kiyome_state::bucket(self)
    }
}
