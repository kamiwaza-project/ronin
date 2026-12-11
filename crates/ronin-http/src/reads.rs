//! The jobs read routes (public jobs API docs; `docs/protocol/http-api.md`;
//! jobs HTTP API plan Q7–Q10).
//!
//! A read answers with `X-Nomad-Index` set to the index of the tables it
//! reads ([`read_index`]), as the recorded reads show. Blocking queries,
//! `filter` and pagination are not served yet; their parameters are
//! ignored.

use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_scheduler::diff::job_diff;
use ronin_state::Table;
use ronin_structs::{Job, JobVersionsResponse};
use serde::Deserialize;

use crate::Api;
use crate::response::{ApiError, json_read};

/// The query parameters of the jobs reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ReadQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace")]
    pub namespace: String,
    /// Only jobs whose ID starts with this.
    #[serde(default)]
    pub prefix: String,
    /// Whether job stubs carry the job's `Meta`.
    #[serde(default)]
    pub meta: bool,
    /// Whether to list the allocations of an earlier job with the same ID.
    #[serde(default)]
    pub all: bool,
    /// Whether to answer versions with their diffs.
    #[serde(default)]
    pub diffs: bool,
    /// The version every other one is diffed against.
    pub diff_version: Option<u64>,
}

fn default_namespace() -> String {
    "default".to_owned()
}

/// The index of a read of `tables` (plan Q7).
#[must_use]
pub fn read_index(state: &ronin_state::State, tables: &[Table]) -> u64 {
    state.max_index(tables)
}

/// `GET /v1/job/:job_id`: the job.
///
/// # Errors
/// [`ApiError::NotFound`] when the namespace has no such job.
pub async fn job(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
) -> Result<Response, ApiError> {
    let state = api.reader.snapshot();
    let index = read_index(&state, &[Table::Jobs]);
    let job = state
        .job(&q.namespace, &job_id)
        .ok_or(ApiError::NotFound { what: "job", index })?;
    Ok(json_read(index, job.as_ref()))
}

/// `GET /v1/job/:job_id/versions`: the stored versions, newest first, and
/// with `diffs` how each differs (plan Q10).
///
/// # Errors
/// [`ApiError::NotFound`] when no version is stored.
pub async fn versions(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
) -> Result<Response, ApiError> {
    let state = api.reader.snapshot();
    let index = read_index(&state, &[Table::JobVersion]);
    let mut versions: Vec<Job> = state
        .job_versions(&q.namespace, &job_id)
        .map(|j| j.as_ref().clone())
        .collect();
    if versions.is_empty() {
        return Err(ApiError::NotFound { what: "job", index });
    }
    versions.reverse();
    let diffs = q.diffs.then(|| match q.diff_version {
        Some(base) => {
            let base = versions.iter().find(|v| v.version == base);
            base.map(|base| {
                versions
                    .iter()
                    .filter(|v| v.version != base.version)
                    .map(|v| job_diff(Some(base), v, None))
                    .collect()
            })
            .unwrap_or_default()
        }
        None => versions
            .iter()
            .zip(versions.iter().skip(1))
            .map(|(new, old)| job_diff(Some(old), new, None))
            .collect(),
    });
    let body = JobVersionsResponse {
        versions: Some(versions),
        diffs,
        index,
        known_leader: true,
        ..Default::default()
    };
    Ok(json_read(index, &body))
}

/// `GET /v1/job/:job_id/summary`: the stored job summary.
///
/// # Errors
/// [`ApiError::NotFound`] when none is stored (plan Q9).
pub async fn summary(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<ReadQuery>,
) -> Result<Response, ApiError> {
    let state = api.reader.snapshot();
    let index = read_index(&state, &[Table::JobSummary]);
    let summary = state
        .job_summary(&q.namespace, &job_id)
        .ok_or(ApiError::NotFound { what: "job", index })?;
    Ok(json_read(index, summary.as_ref()))
}
