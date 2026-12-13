//! The deployment routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/deployments>; recorded
//! scenario `deployments.toml`; jobs HTTP API plan H11, Q66–Q70).
//!
//! The reads: `GET /v1/deployments` lists by `(CreateIndex, ID)` and takes
//! a UUID prefix ([`uuid_prefix`], no lead), a filter and pages;
//! `GET /v1/deployment/:id` is one deployment, a 404 `deployment not found`
//! when missing; `GET /v1/deployment/allocations/:id` is its allocations as
//! stubs, `[]` for a missing deployment; `GET /v1/job/:id/deployments` is a
//! job's deployments by ID.

use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_state::Table;
use ronin_structs::{AllocListStub, Allocation, Deployment};
use serde::Deserialize;

use crate::Api;
use crate::allocs::stub;
use crate::blocking::{BlockingQuery, blocking};
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{ListQuery, index_key, json_list, list_page, uuid_prefix};
use crate::reads::read_index;
use crate::response::{ApiError, default_namespace, json_read, namespace};

/// 500: a deployment read without an ID (recorded, plan Q65).
pub const ERR_NO_DEPLOYMENT_ID: &str = "missing deployment ID";

/// The query parameters of the deployment list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DeploymentQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
    /// Only deployments whose ID starts with this UUID prefix.
    #[serde(default)]
    pub prefix: String,
}

/// `GET /v1/deployments`: the deployments of the namespace, by
/// `(CreateIndex, ID)` (plan Q62).
///
/// # Errors
/// [`ApiError::Refused`] for a malformed UUID prefix (plan Q63);
/// [`ApiError::BadRequest`] for a bad `filter`.
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<DeploymentQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Deployment], |state| {
        let index = read_index(state, &[Table::Deployment]);
        let prefix = uuid_prefix(&q.prefix, "")?;
        let mut listed: Vec<&Deployment> = state
            .deployments_by_prefix(&prefix)
            .filter(|d| q.namespace == NAMESPACE_ANY || d.namespace == q.namespace)
            .map(AsRef::as_ref)
            .collect();
        listed.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
        let items = listed
            .into_iter()
            .map(|d| (index_key(d.create_index, &d.id), d))
            .collect();
        let (page, next) = list_page(items, &l)?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// `GET /v1/deployment/:deployment_id`: the deployment.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing; [`ApiError::Refused`] for the
/// ID "" (plan Q65).
pub async fn read(
    State(api): State<Api>,
    Path(deployment_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    if deployment_id.is_empty() {
        return Err(ApiError::Refused(ERR_NO_DEPLOYMENT_ID.to_owned()));
    }
    blocking(&api, &b, &[Table::Deployment], |state| {
        let index = read_index(state, &[Table::Deployment]);
        let deployment = state.deployment(&deployment_id).ok_or(ApiError::NotFound {
            what: "deployment",
            index,
            known_leader: api.known_leader(),
        })?;
        Ok(json_read(index, api.known_leader(), deployment.as_ref()))
    })
    .await
}

/// `GET /v1/deployment/allocations/:deployment_id`: the deployment's
/// allocations as stubs, by `(CreateIndex, ID)`; none for a missing one.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait`.
pub async fn allocations(
    State(api): State<Api>,
    Path(deployment_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let mut allocs: Vec<&Allocation> = state
            .allocs_by_deployment(&deployment_id)
            .map(AsRef::as_ref)
            .collect();
        allocs.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
        let stubs: Vec<AllocListStub> = allocs.into_iter().map(|a| stub(a, false)).collect();
        Ok(json_read(index, api.known_leader(), &stubs))
    })
    .await
}

/// The namespace of a job's reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct JobScope {
    /// The namespace; `default` when not given.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
}

/// `GET /v1/job/:job_id/deployments`: the job's deployments by ID (seen
/// with `curl`); none for a missing job (provisional).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait`.
pub async fn of_job(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(q): Query<JobScope>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Deployment], |state| {
        let index = read_index(state, &[Table::Deployment]);
        let listed: Vec<&Deployment> = state
            .deployments_by_job(&q.namespace, &job_id)
            .map(AsRef::as_ref)
            .collect();
        Ok(json_read(index, api.known_leader(), &listed))
    })
    .await
}
