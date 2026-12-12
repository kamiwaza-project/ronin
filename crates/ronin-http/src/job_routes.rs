//! The job routes the public Jobs and Validate API docs list beyond
//! register, stop, evaluate and plan (jobs HTTP API plan H9, Q39–Q47).
//! None is recorded; every rule beyond the docs is provisional.

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_server::commit::{VersionRef, Write};
use ronin_structs::JobRegisterResponse;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::Api;
use crate::jobs::{ERR_BAD_BODY, PLAN_ID_MISMATCH};
use crate::response::{ApiError, Scope, json_write};
use crate::writes::refused;

/// 400: a revert names both a version and a tag (provisional text, plan
/// Q39).
pub const ERR_REVERT_BOTH: &str = "specify either JobVersion or TaggedVersion";

/// `body` as JSON of `T`; malformed is a 400.
fn body_of<T: DeserializeOwned>(body: &Bytes) -> Result<T, ApiError> {
    serde_json::from_slice(body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))
}

/// A body's `JobID`, when set, must be the path's (plan Q39, Q40).
fn same_job(body_id: &str, path_id: &str) -> Result<(), ApiError> {
    if body_id.is_empty() || body_id == path_id {
        Ok(())
    } else {
        Err(ApiError::BadRequest(PLAN_ID_MISMATCH.to_owned()))
    }
}

/// The body of a revert (public API docs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct RevertBody {
    #[serde(rename = "JobID")]
    job_id: String,
    job_version: u64,
    tagged_version: String,
    enforce_prior_version: Option<u64>,
}

/// `POST`/`PUT /v1/job/:job_id/revert`: registers an earlier version's
/// spec as the next version (plan Q39), answered like register.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed or contradictory body, a
/// mismatched prior version or the current version as target;
/// [`ApiError::NotFound`] for a missing job or version.
pub async fn revert(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: RevertBody = body_of(&body)?;
    same_job(&request.job_id, &job_id)?;
    let target = match (request.tagged_version.is_empty(), request.job_version) {
        (true, version) => VersionRef::Number(version),
        (false, 0) => VersionRef::Tag(request.tagged_version),
        (false, _) => return Err(ApiError::BadRequest(ERR_REVERT_BOTH.to_owned())),
    };
    let eval_id = api.ids.generate().to_string();
    let (index, applied) = api
        .log
        .write(Write::Revert {
            namespace: scope.namespace,
            job_id,
            target,
            enforce_prior: request.enforce_prior_version,
            eval_id: eval_id.clone(),
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    let evaluated = applied.evals.iter().any(|e| e.id == eval_id);
    let body = JobRegisterResponse {
        eval_create_index: if evaluated { index } else { 0 },
        eval_id: if evaluated { eval_id } else { String::new() },
        index,
        job_modify_index: index,
        ..JobRegisterResponse::default()
    };
    Ok(json_write(index, &body))
}

/// The body of a stability update (public API docs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct StableBody {
    #[serde(rename = "JobID")]
    job_id: String,
    job_version: u64,
    stable: bool,
}

/// The answer to a stability update (plan Q40, Q46).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct JobStabilityResponse {
    /// The write's index.
    pub index: u64,
    /// The write's index (plan Q40).
    pub job_modify_index: u64,
    /// Always false, as in the recorded write answers.
    pub known_leader: bool,
    /// Always 0.
    pub last_contact: u64,
    /// Always empty.
    pub next_token: String,
}

/// `POST`/`PUT /v1/job/:job_id/stable`: marks a version stable or not
/// (plan Q40).
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body; [`ApiError::NotFound`]
/// for a missing job or version.
pub async fn stable(
    State(api): State<Api>,
    Path(job_id): Path<String>,
    Query(scope): Query<Scope>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: StableBody = body_of(&body)?;
    same_job(&request.job_id, &job_id)?;
    let (index, _) = api
        .log
        .write(Write::Stability {
            namespace: scope.namespace,
            job_id,
            version: request.job_version,
            stable: request.stable,
        })
        .await
        .map_err(|e| refused(&api, &e))?;
    let body = JobStabilityResponse {
        index,
        job_modify_index: index,
        ..JobStabilityResponse::default()
    };
    Ok(json_write(index, &body))
}
