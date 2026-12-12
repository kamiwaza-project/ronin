//! The job writes (public jobs API docs; recorded `jobs.toml`; jobs HTTP
//! API plan Q24–Q28).
//!
//! Each route builds one [`Write`] and commits it through the API's log; a
//! write's answer carries its index. Write answers say `KnownLeader: false`,
//! as recorded.

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::response::Response;
use ronin_jobspec::validate::validate;
use ronin_server::commit::Write;
use ronin_structs::JobRegisterResponse;
use serde::Deserialize;
use serde_json::Value;

use crate::Api;
use crate::jobs::{ERR_BAD_BODY, submitted_job};
use crate::response::{ApiError, Scope, json_write};

/// The body of a registration (public API docs: `Job`; the rest is
/// ignored).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default)]
struct RegisterBody {
    #[serde(rename = "Job")]
    job: Option<Value>,
}

/// `PUT`/`POST /v1/jobs`: registers the job (plan Q24). Periodic and
/// parameterized parents get no evaluation.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed body or no job;
/// [`ApiError::Invalid`] for a job that fails validation;
/// [`ApiError::Internal`] when the write fails.
pub async fn register(
    State(api): State<Api>,
    Query(scope): Query<Scope>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request: RegisterBody =
        serde_json::from_slice(&body).map_err(|_| ApiError::BadRequest(ERR_BAD_BODY.to_owned()))?;
    let job = submitted_job(request.job, scope, &api.region)?;
    let problems = validate(&job);
    if !problems.is_empty() {
        return Err(ApiError::Invalid(problems));
    }
    let parent = job.periodic.is_some() || job.parameterized_job.is_some();
    let eval_id = (!parent).then(|| api.ids.generate().to_string());
    let (index, _) = api
        .log
        .write(Write::Register {
            job: Box::new(job),
            eval_id: eval_id.clone(),
        })
        .await?;
    let body = JobRegisterResponse {
        eval_create_index: if eval_id.is_some() { index } else { 0 },
        eval_id: eval_id.unwrap_or_default(),
        index,
        job_modify_index: index,
        // KnownLeader stays false, as recorded.
        ..JobRegisterResponse::default()
    };
    Ok(json_write(index, &body))
}
