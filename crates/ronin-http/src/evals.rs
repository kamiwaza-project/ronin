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
use crate::blocking::{BlockingQuery, blocking};
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{ListQuery, count_matching, index_key, json_list, list_page, uuid_prefix};
use crate::reads::read_index;
use crate::response::{ApiError, default_namespace, json_read, namespace};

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
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    if eval_id.is_empty() {
        return Err(ApiError::Refused(ERR_EVAL_ID_LENGTH.to_owned()));
    }
    blocking(&api, &b, &[Table::Evals], |state| {
        let index = read_index(state, &[Table::Evals]);
        let eval = state.eval(&eval_id).ok_or(ApiError::NotFound {
            what: "eval",
            index,
            known_leader: api.known_leader(),
        })?;
        let mut eval = eval.as_ref().clone();
        if q.related {
            let list = related(state, &eval);
            eval.related_evals = (!list.is_empty()).then_some(list);
        }
        Ok(json_read(index, api.known_leader(), &eval))
    })
    .await
}

/// `GET /v1/evaluation/:eval_id/allocations`: the evaluation's
/// allocations, as stubs without resources.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait` (plan Q36).
pub async fn allocations(
    State(api): State<Api>,
    Path(eval_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let stubs: Vec<AllocListStub> = state
            .allocs_by_eval(&eval_id)
            .map(|a| stub(a, false))
            .collect();
        Ok(json_read(index, api.known_leader(), &stubs))
    })
    .await
}

/// 500: an evaluation read without an ID (recorded, plan Q65; other IDs
/// that are no UUID stay a 404).
pub const ERR_EVAL_ID_LENGTH: &str =
    "failed to lookup eval: eval lookup failed: index error: UUID must be 36 characters";

/// The lead of an evaluation prefix's error (recorded, plan Q63).
pub const PREFIX_LEAD: &str = "eval lookup failed: ";

/// The evaluations a list or count covers, by `(CreateIndex, ID)` (plan
/// Q62).
///
/// # Errors
/// [`ApiError::Refused`] for a malformed UUID prefix (plan Q63).
fn listed<'a>(
    state: &'a ronin_state::State,
    q: &'a EvalQuery,
) -> Result<Vec<&'a Evaluation>, ApiError> {
    let prefix = uuid_prefix(&q.prefix, PREFIX_LEAD)?;
    let mut evals: Vec<&Evaluation> = state
        .evals_by_prefix(&prefix)
        .filter(|e| q.namespace == NAMESPACE_ANY || e.namespace == q.namespace)
        .map(AsRef::as_ref)
        .collect();
    evals.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
    Ok(evals)
}

/// `GET /v1/evaluations`: the evaluations of the namespace whose ID starts
/// with `prefix`.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<EvalQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Evals], |state| {
        let index = read_index(state, &[Table::Evals]);
        let evals = listed(state, &q)?
            .into_iter()
            .map(|e| (index_key(e.create_index, &e.id), e))
            .collect();
        let (page, next) = list_page(evals, &l)?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// `GET /v1/evaluations/count`: how many evaluations the list would hold.
///
/// It counts what `filter` matches and ignores the page.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn count(
    State(api): State<Api>,
    Query(q): Query<EvalQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Evals], |state| {
        let index = read_index(state, &[Table::Evals]);
        let evals = listed(state, &q)?;
        let body = EvalCount {
            count: u64::try_from(count_matching(&evals, &l)?).unwrap_or(u64::MAX),
            index,
            known_leader: api.known_leader(),
            ..EvalCount::default()
        };
        Ok(json_read(index, api.known_leader(), &body))
    })
    .await
}
