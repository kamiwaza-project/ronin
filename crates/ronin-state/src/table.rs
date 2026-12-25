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
    /// The scheduler configuration. Nomad's snapshots carry no index
    /// record for it, so it is not in [`Table::ALL`] (plan Q93).
    SchedulerConfig,
    /// Variables: held decrypted until the keyring milestone, so not in
    /// [`Table::ALL`] (snapshots), plan Q85.
    Variables,
    /// Job submissions (the submitted sources) by job and version. Nomad's
    /// snapshots carry no index record for them, so they are not in
    /// [`Table::ALL`] (plan Q124).
    JobSubmission,
}

impl kiyome_state::Tables for Table {
    type Key = crate::WatchKey;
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

    /// The tables without an index record in Nomad's snapshots: only a Raft
    /// snapshot has their indexes.
    pub(crate) const UNSAVED: [Self; 3] =
        [Self::SchedulerConfig, Self::Variables, Self::JobSubmission];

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
            Self::SchedulerConfig => "scheduler_config",
            Self::Variables => "variables",
            Self::JobSubmission => "job_submission",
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

    // req: FSM-3 (raft restore Task 6: a table in neither list would lose its
    // index in every snapshot)
    #[test]
    fn every_table_is_saved_or_known_not_to_be() {
        // The next table in declaration order: a new one does not compile
        // until it is here.
        let next = |t| match t {
            Table::Nodes => Some(Table::Jobs),
            Table::Jobs => Some(Table::JobVersion),
            Table::JobVersion => Some(Table::JobSummary),
            Table::JobSummary => Some(Table::Evals),
            Table::Evals => Some(Table::Allocs),
            Table::Allocs => Some(Table::Deployment),
            Table::Deployment => Some(Table::Namespaces),
            Table::Namespaces => Some(Table::NodePools),
            Table::NodePools => Some(Table::SchedulerConfig),
            Table::SchedulerConfig => Some(Table::Variables),
            Table::Variables => Some(Table::JobSubmission),
            Table::JobSubmission => None,
        };
        let every: Vec<_> = std::iter::successors(Some(Table::Nodes), |&t| next(t)).collect();
        let mut listed = [Table::ALL.as_slice(), &Table::UNSAVED].concat();
        listed.sort_unstable();
        assert_eq!(listed, every);
    }

    /// Variables are not in snapshots yet (plan Q85): a snapshot's
    /// `variables` index record stays among the unmodelled ones.
    #[test]
    fn variables_are_not_restored_from_snapshots() {
        assert_eq!(Table::Variables.name(), "variables");
        assert_eq!(Table::SchedulerConfig.name(), "scheduler_config");
        assert!(!Table::ALL.contains(&Table::SchedulerConfig));
        assert!(!Table::ALL.contains(&Table::Variables));
        assert_eq!(Table::from_name("variables"), None);
        assert_eq!(Table::JobSubmission.name(), "job_submission");
        assert!(!Table::ALL.contains(&Table::JobSubmission));
        assert_eq!(Table::from_name("job_submission"), None);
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
