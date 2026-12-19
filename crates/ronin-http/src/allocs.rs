//! The allocation reads (public allocations API docs; jobs HTTP API plan
//! Q12–Q14).
//!
//! An allocation is found by ID in any namespace; lists filter by the
//! query namespace (`*` for all) and the ID prefix, by ID. Stubs carry the
//! allocation's own node name, and its resources only with `resources`.

use axum::extract::{Path, State};
use axum::response::Response;
use ronin_scheduler::plan::alloc_stub;
use ronin_state::Table;
use ronin_structs::filter::fields_of;
use ronin_structs::{AllocListStub, Allocation};
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{Key, ListQuery, index_key, json_list, list_page, uuid_prefix};
use crate::query::{Query, Resources, go_bool_param};

/// 500: an allocation read without an ID (recorded, plan Q65; other IDs
/// that are no UUID stay a 404).
pub const ERR_ALLOC_ID_LENGTH: &str =
    "alloc lookup failed: index error: UUID must be 36 characters";

/// The lead of an allocation prefix's error (recorded, plan Q63).
pub const PREFIX_LEAD: &str = "alloc lookup failed: ";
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
    #[serde(default, deserialize_with = "go_bool_param::<Resources, _>")]
    pub resources: bool,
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
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<AllocQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let prefix = uuid_prefix(&q.prefix, PREFIX_LEAD)?;
        let mut allocs: Vec<&Allocation> = state
            .allocs_by_prefix(&prefix)
            .filter(|a| q.namespace == NAMESPACE_ANY || a.namespace == q.namespace)
            .map(AsRef::as_ref)
            .collect();
        // By `(CreateIndex, ID)` (plan Q62).
        allocs.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
        let stubs: Vec<(Key, AllocListStub)> = allocs
            .into_iter()
            .map(|a| (index_key(a.create_index, &a.id), stub(a, q.resources)))
            .collect();
        let (page, next) = list_page(stubs, &l, fields_of::<Allocation>())?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// `GET /v1/allocation/:alloc_id`: the allocation, at its own
/// `ModifyIndex` (recorded `backlog-client` `pa-allocation`, plan Q130);
/// a missing one at the allocations table's index.
///
/// # Errors
/// [`ApiError::NotFound`] when there is none with that ID.
pub async fn read(
    State(api): State<Api>,
    Path(alloc_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    if alloc_id.is_empty() {
        return Err(ApiError::Refused(ERR_ALLOC_ID_LENGTH.to_owned()));
    }
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let alloc = state.alloc(&alloc_id).ok_or(ApiError::NotFound {
            what: "alloc",
            index,
            known_leader: api.known_leader(),
        })?;
        Ok(json_read(
            alloc.modify_index,
            api.known_leader(),
            alloc.as_ref(),
        ))
    })
    .await
}
