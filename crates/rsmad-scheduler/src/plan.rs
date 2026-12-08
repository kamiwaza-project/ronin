//! What a scheduler run produces: the plan to write and the evaluation's
//! outcome (public `nomad eval status` and `nomad job plan` docs).
//!
//! The plan is rsmad's own; the server (M7) turns it into allocations,
//! deployment changes and Raft writes. The outcome carries what the
//! evaluation reports: its status, failed placements per group
//! (`FailedTGAllocs`), unplaced allocations per group
//! (`QueuedAllocations`), the data for a blocked evaluation, and the
//! follow-up evaluations for delayed reschedules.

use indexmap::IndexMap;
use rsmad_structs::{AllocMetric, PlanAnnotations};

use crate::reconcile::{NewDeployment, Place, StopReason};
use crate::select::Placement;

/// An allocation to create.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedAlloc {
    /// What the reconciler asked for.
    pub place: Place,
    /// Where it goes and what it gets.
    pub placement: Placement,
    /// Its placement metrics (the allocation's `Metrics`).
    pub metric: AllocMetric,
    /// Whether the job's deployment tracks it.
    pub in_deployment: bool,
}

/// An allocation to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedStop {
    /// The allocation.
    pub alloc_id: String,
    /// Its node.
    pub node_id: String,
    /// Why.
    pub reason: StopReason,
    /// Whether its client status becomes `lost`.
    pub lost: bool,
    /// Its `DesiredDescription`.
    pub description: &'static str,
}

/// A follow-up evaluation, for failed allocations to replace later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowUp {
    /// When it runs (Unix nanoseconds).
    pub at: i64,
    /// The allocations it replaces.
    pub alloc_ids: Vec<String>,
}

/// What an evaluation changes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Plan {
    /// The evaluation.
    pub eval_id: String,
    /// The evaluation's priority.
    pub priority: i64,
    /// The job version the plan was made for; `None` once the job is gone.
    pub job_version: Option<u64>,
    /// The job's `all_at_once`.
    pub all_at_once: bool,
    /// Allocations to stop.
    pub stop: Vec<PlannedStop>,
    /// Allocations to create.
    pub place: Vec<PlannedAlloc>,
    /// Allocations to update in place.
    pub in_place: Vec<String>,
    /// Allocations whose client status becomes `unknown`.
    pub disconnect: Vec<String>,
    /// Allocations that reconnect and keep running.
    pub reconnect: Vec<String>,
    /// A deployment to create.
    pub deployment: Option<NewDeployment>,
    /// A deployment to cancel.
    pub cancel_deployment: Option<String>,
    /// `job plan` annotations, when the evaluation asks for them.
    pub annotations: Option<PlanAnnotations>,
}

impl Plan {
    /// Whether the plan writes nothing (annotations are not written).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.stop.is_empty()
            && self.place.is_empty()
            && self.in_place.is_empty()
            && self.disconnect.is_empty()
            && self.reconnect.is_empty()
            && self.deployment.is_none()
            && self.cancel_deployment.is_none()
    }
}

/// An evaluation's status after a scheduler run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalStatus {
    /// Done, failed placements or not.
    Complete,
    /// The scheduler could not run.
    Failed,
}

impl EvalStatus {
    /// The wire string.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Failed => "failed",
        }
    }
}

/// What a blocked evaluation needs to know (plan Q23).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Blocked {
    /// `ClassEligibility`: computed class → whether a node of it passed
    /// the class checks of a failed group.
    pub class_eligibility: IndexMap<String, bool>,
    /// `EscapedComputedClass`: a failed group's constraints name unique
    /// node values.
    pub escaped_computed_class: bool,
}

/// What the evaluation reports.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// Its status.
    pub status: EvalStatus,
    /// Its status description.
    pub status_description: String,
    /// `FailedTGAllocs`: the metrics of each group's failed placements.
    pub failed_tg_allocs: IndexMap<String, AllocMetric>,
    /// `QueuedAllocations`: unplaced allocations per group.
    pub queued: IndexMap<String, i64>,
    /// Set when placements failed: a blocked evaluation waits for capacity.
    pub blocked: Option<Blocked>,
    /// Follow-up evaluations, in time order.
    pub followups: Vec<FollowUp>,
}

/// The `DesiredDescription` of a stopped allocation (plan Q19:
/// provisional text until the protocol docs give the real strings).
#[must_use]
pub fn stop_description(reason: StopReason) -> &'static str {
    match reason {
        StopReason::JobStopped => "job stopped",
        StopReason::Shrink => "not needed by the task group count",
        StopReason::Destructive => "replaced by a new job version",
        StopReason::Migrate => "migrated off a draining node",
        StopReason::Lost => "node down or gone",
        StopReason::ReconnectLoser => "the other allocation of a reconnect stays",
        StopReason::Reschedule => "stopped to be rescheduled",
        StopReason::Canceled => "canceled",
        StopReason::NodeInfeasible => "node no longer meets the job's constraints",
    }
}
