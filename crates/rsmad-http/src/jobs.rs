//! The jobs routes (public jobs API docs; `docs/protocol/http-api.md`).

use rsmad_structs::Job;
use serde::Deserialize;

/// The body of `job plan` (public API docs: `Job`, `Diff`,
/// `PolicyOverride`); unknown fields are ignored.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct PlanBody {
    /// The job to plan.
    #[serde(rename = "Job")]
    pub job: Option<Job>,
    /// Whether to answer with the job diff.
    #[serde(rename = "Diff")]
    pub diff: bool,
    /// Sentinel override: accepted and ignored (Enterprise only).
    #[serde(rename = "PolicyOverride")]
    pub policy_override: bool,
}
