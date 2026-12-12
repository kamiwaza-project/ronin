//! The allocation reads (public allocations API docs; jobs HTTP API plan
//! Q12–Q14).
//!
//! An allocation is found by ID in any namespace; lists filter by the
//! query namespace (`*` for all) and the ID prefix, by ID. Stubs carry the
//! allocation's own node name, and its resources only with `resources`.

use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_scheduler::plan::alloc_stub;
use ronin_state::Table;
use ronin_structs::{AllocListStub, Allocation};
use serde::Deserialize;

use crate::Api;
use crate::evals::no_filter;
use crate::jobs::NAMESPACE_ANY;
use crate::reads::read_index;
use crate::response::{ApiError, default_namespace, json_read, namespace};

/// The query parameters of the allocation list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AllocQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
    /// Only allocations whose ID starts with this.
    #[serde(default)]
    pub prefix: String,
    /// Whether stubs carry the allocated resources.
    #[serde(default)]
    pub resources: bool,
    /// A filter expression: refused until supported (plan Q16).
    pub filter: Option<String>,
}

/// The list stub of `alloc`: its own node name, and with `resources` its
/// allocated resources.
#[must_use]
pub fn stub(alloc: &Allocation, resources: bool) -> AllocListStub {
    let stub = alloc_stub(alloc, &alloc.node_name);
    if resources {
        stub
    } else {
        AllocListStub {
            allocated_resources: None,
            ..stub
        }
    }
}

/// `GET /v1/allocations`: the allocations of the namespace whose ID starts
/// with `prefix`, as stubs.
///
/// # Errors
/// [`ApiError::BadRequest`] for a `filter` (plan Q16).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<AllocQuery>,
) -> Result<Response, ApiError> {
    no_filter(q.filter.as_ref())?;
    let state = api.reader().snapshot();
    let index = read_index(&state, &[Table::Allocs]);
    let stubs: Vec<AllocListStub> = state
        .allocs_by_prefix(&q.prefix)
        .filter(|a| q.namespace == NAMESPACE_ANY || a.namespace == q.namespace)
        .map(|a| stub(a, q.resources))
        .collect();
    Ok(json_read(index, api.known_leader(), &stubs))
}

/// `GET /v1/allocation/:alloc_id`: the allocation.
///
/// # Errors
/// [`ApiError::NotFound`] when there is none with that ID.
pub async fn read(
    State(api): State<Api>,
    Path(alloc_id): Path<String>,
) -> Result<Response, ApiError> {
    let state = api.reader().snapshot();
    let index = read_index(&state, &[Table::Allocs]);
    let alloc = state.alloc(&alloc_id).ok_or(ApiError::NotFound {
        what: "alloc",
        index,
        known_leader: api.known_leader(),
    })?;
    Ok(json_read(index, api.known_leader(), alloc.as_ref()))
}
