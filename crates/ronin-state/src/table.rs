//! Table names and their Raft indexes.

/// A table of the state store.
///
/// Every table carries the Raft index of its last change. Blocking queries
/// report that index (`X-Nomad-Index`), and snapshots store it as record
/// type 2 under the table's [`name`](Table::name) (docs/protocol/snapshot.md §2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Table {
    /// Client nodes.
    Nodes,
    /// Current version of each job.
    Jobs,
    /// Every stored version of each job.
    JobVersion,
    /// Per-job allocation counts by task group.
    JobSummary,
    /// Evaluations.
    Evals,
    /// Allocations.
    Allocs,
    /// Deployments.
    Deployment,
    /// Namespaces.
    Namespaces,
    /// Node pools.
    NodePools,
}

impl Table {
    /// Every table, in declaration order.
    pub const ALL: [Self; 9] = [
        Self::Nodes,
        Self::Jobs,
        Self::JobVersion,
        Self::JobSummary,
        Self::Evals,
        Self::Allocs,
        Self::Deployment,
        Self::Namespaces,
        Self::NodePools,
    ];

    /// The table's name in snapshot index records (observed in the 2.0.7
    /// capture, docs/protocol/snapshot.md §2).
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes",
            Self::Jobs => "jobs",
            Self::JobVersion => "job_version",
            Self::JobSummary => "job_summary",
            Self::Evals => "evals",
            Self::Allocs => "allocs",
            Self::Deployment => "deployment",
            Self::Namespaces => "namespaces",
            Self::NodePools => "node_pools",
        }
    }

    /// The table with this snapshot name, if the store has it.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|t| t.name() == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: STS-2, SNAP-001
    #[test]
    fn names_round_trip() {
        for t in Table::ALL {
            assert_eq!(Table::from_name(t.name()), Some(t));
        }
        assert_eq!(Table::from_name("csi_plugins"), None);
    }

    #[test]
    fn names_match_the_capture() {
        let names: Vec<_> = Table::ALL.iter().map(|t| t.name()).collect();
        assert_eq!(
            names,
            [
                "nodes",
                "jobs",
                "job_version",
                "job_summary",
                "evals",
                "allocs",
                "deployment",
                "namespaces",
                "node_pools"
            ]
        );
    }
}
