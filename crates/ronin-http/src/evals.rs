//! The evaluation reads (public evaluations API docs; jobs HTTP API plan
//! Q12, Q14–Q16).
//!
//! An evaluation is found by ID in any namespace; the list filters by the
//! query namespace (`*` for all) and the ID prefix, by ID. With `related`,
//! an evaluation lists the ones linked to it through `PreviousEval`,
//! `NextEval` and `BlockedEval`, transitively (provisional).

use std::collections::BTreeSet;

use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_state::Table;
use ronin_structs::{AllocListStub, Evaluation, EvaluationStub};
use serde::{Deserialize, Serialize};

use crate::Api;
use crate::allocs::stub;
use crate::jobs::NAMESPACE_ANY;
use crate::reads::read_index;
use crate::response::{ApiError, default_namespace, json_read, namespace};

/// 400: list filters (`filter`) are not supported yet (provisional, plan
/// Q16).
pub const ERR_NO_FILTER: &str = "filter expressions are not supported";

/// The query parameters of the evaluation reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EvalQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
    /// Only evaluations whose ID starts with this.
    #[serde(default)]
    pub prefix: String,
    /// Whether an evaluation lists its related ones.
    #[serde(default)]
    pub related: bool,
    /// A filter expression: refused until supported.
    pub filter: Option<String>,
}

/// Refuses a list `filter` (plan Q16); an empty one filters nothing.
///
/// # Errors
/// [`ApiError::BadRequest`] when there is a non-empty one.
pub fn no_filter(filter: Option<&String>) -> Result<(), ApiError> {
    match filter {
        Some(f) if !f.is_empty() => Err(ApiError::BadRequest(ERR_NO_FILTER.to_owned())),
        _ => Ok(()),
    }
}

/// The answer of `GET /v1/evaluations/count` (as recorded).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct EvalCount {
    /// How many evaluations.
    #[serde(rename = "Count")]
    pub count: u64,
    /// The read's index.
    #[serde(rename = "Index")]
    pub index: u64,
    /// Whether a leader is known.
    #[serde(rename = "KnownLeader")]
    pub known_leader: bool,
    /// Milliseconds since the leader was last heard of.
    #[serde(rename = "LastContact")]
    pub last_contact: i64,
    /// The next page's token.
    #[serde(rename = "NextToken")]
    pub next_token: String,
}

/// The stub of `eval`.
#[must_use]
pub fn eval_stub(eval: &Evaluation) -> EvaluationStub {
    EvaluationStub {
        blocked_eval: eval.blocked_eval.clone(),
        create_index: eval.create_index,
        create_time: eval.create_time,
        deployment_id: eval.deployment_id.clone(),
        id: eval.id.clone(),
        job_id: eval.job_id.clone(),
        modify_index: eval.modify_index,
        modify_time: eval.modify_time,
        namespace: eval.namespace.clone(),
        next_eval: eval.next_eval.clone(),
        node_id: eval.node_id.clone(),
        previous_eval: eval.previous_eval.clone(),
        priority: eval.priority,
        status: eval.status.clone(),
        status_description: eval.status_description.clone(),
        triggered_by: eval.triggered_by.clone(),
        r#type: eval.r#type.clone(),
        wait_until: eval.wait_until,
    }
}

/// The evaluations linked to `eval` through `PreviousEval`, `NextEval` and
/// `BlockedEval`, transitively, without `eval` itself, by ID (plan Q15).
#[must_use]
pub fn related(state: &ronin_state::State, eval: &Evaluation) -> Vec<EvaluationStub> {
    let mut seen: BTreeSet<String> = BTreeSet::from([eval.id.clone()]);
    let mut found: Vec<&Evaluation> = Vec::new();
    let mut next: Vec<&Evaluation> = vec![eval];
    while let Some(e) = next.pop() {
        for link in [&e.previous_eval, &e.next_eval, &e.blocked_eval] {
            if link.is_empty() || !seen.insert(link.clone()) {
                continue;
            }
            if let Some(linked) = state.eval(link) {
                found.push(linked);
                next.push(linked);
            }
        }
    }
    found.sort_by(|a, b| a.id.cmp(&b.id));
    found.into_iter().map(eval_stub).collect()
}

/// `GET /v1/evaluation/:eval_id`: the evaluation, with `related` its
/// related ones.
///
/// # Errors
/// [`ApiError::NotFound`] when there is none with that ID.
pub async fn read(
    State(api): State<Api>,
    Path(eval_id): Path<String>,
    Query(q): Query<EvalQuery>,
) -> Result<Response, ApiError> {
    let state = api.reader().snapshot();
    let index = read_index(&state, &[Table::Evals]);
    let eval = state.eval(&eval_id).ok_or(ApiError::NotFound {
        what: "eval",
        index,
        known_leader: api.known_leader(),
    })?;
    let mut eval = eval.as_ref().clone();
    if q.related {
        let list = related(&state, &eval);
        eval.related_evals = (!list.is_empty()).then_some(list);
    }
    Ok(json_read(index, api.known_leader(), &eval))
}

/// `GET /v1/evaluation/:eval_id/allocations`: the evaluation's
/// allocations, as stubs without resources.
pub async fn allocations(State(api): State<Api>, Path(eval_id): Path<String>) -> Response {
    let state = api.reader().snapshot();
    let index = read_index(&state, &[Table::Allocs]);
    let stubs: Vec<AllocListStub> = state
        .allocs_by_eval(&eval_id)
        .map(|a| stub(a, false))
        .collect();
    json_read(index, api.known_leader(), &stubs)
}

/// The evaluations a list or count covers.
fn listed<'a>(
    state: &'a ronin_state::State,
    q: &'a EvalQuery,
) -> impl Iterator<Item = &'a Evaluation> {
    state
        .evals_by_prefix(&q.prefix)
        .filter(|e| q.namespace == NAMESPACE_ANY || e.namespace == q.namespace)
        .map(AsRef::as_ref)
}

/// `GET /v1/evaluations`: the evaluations of the namespace whose ID starts
/// with `prefix`.
///
/// # Errors
/// [`ApiError::BadRequest`] for a `filter` (plan Q16).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<EvalQuery>,
) -> Result<Response, ApiError> {
    no_filter(q.filter.as_ref())?;
    let state = api.reader().snapshot();
    let index = read_index(&state, &[Table::Evals]);
    let evals: Vec<&Evaluation> = listed(&state, &q).collect();
    Ok(json_read(index, api.known_leader(), &evals))
}

/// `GET /v1/evaluations/count`: how many evaluations the list would hold.
///
/// # Errors
/// [`ApiError::BadRequest`] for a `filter` (plan Q16).
pub async fn count(
    State(api): State<Api>,
    Query(q): Query<EvalQuery>,
) -> Result<Response, ApiError> {
    no_filter(q.filter.as_ref())?;
    let state = api.reader().snapshot();
    let index = read_index(&state, &[Table::Evals]);
    let body = EvalCount {
        count: u64::try_from(listed(&state, &q).count()).unwrap_or(u64::MAX),
        index,
        known_leader: api.known_leader(),
        ..EvalCount::default()
    };
    Ok(json_read(index, api.known_leader(), &body))
}
