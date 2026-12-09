//! Recordings of the reference scheduler (scheduler plan M8, recording
//! schema): per step, the state before it, the job as stored, and what the
//! reference did in each run.

use std::path::Path;

use rsmad_scheduler::testing::MemView;
use rsmad_structs::{Allocation, Deployment, Evaluation, Job, Node};
use serde::Deserialize;

/// One recorded scenario.
#[derive(Debug, Clone, Deserialize)]
pub struct Recording {
    pub scenario: String,
    /// Whether node choice is fixed (compared exactly) or random
    /// (compared as a distribution).
    #[serde(default)]
    pub deterministic: bool,
    /// Runs per step.
    pub runs: usize,
    pub steps: Vec<Step>,
}

/// One job submission and what followed.
#[derive(Debug, Clone, Deserialize)]
pub struct Step {
    pub name: String,
    pub before: Before,
    /// The job as the reference stored it.
    pub job: Job,
    pub eval_type: String,
    pub runs: Vec<Run>,
}

/// The state before a step.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Before {
    pub nodes: Vec<Node>,
    pub allocations: Vec<Allocation>,
    pub jobs: Vec<Job>,
    pub deployments: Vec<Deployment>,
}

/// What the reference did in one run of a step.
#[derive(Debug, Clone, Deserialize)]
pub struct Run {
    pub evaluation: Evaluation,
    #[serde(default)]
    pub allocations: Vec<Allocation>,
}

/// Reads the recording at `path`.
pub fn load(path: &Path) -> Result<Recording, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

impl Before {
    /// The cluster before the step, with `job` submitted.
    pub fn view(&self, job: &Job) -> MemView {
        let mut v = MemView::new("global");
        for n in &self.nodes {
            v = v.with_node(n.clone());
        }
        for a in &self.allocations {
            v = v.with_alloc(a.clone());
        }
        for j in self
            .jobs
            .iter()
            .filter(|j| (&j.namespace, &j.id) != (&job.namespace, &job.id))
        {
            v = v.with_job(j.clone());
        }
        v.with_job(job.clone())
    }
}
