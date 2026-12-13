//! The node reads (public nodes API docs; jobs HTTP API plan Q12, Q14,
//! Q16, Q17).
//!
//! Nodes have no namespace. The list filters by ID prefix, by ID; a stub's
//! `Address` is the host of the node's HTTP address (as recorded), and
//! with `resources` it carries the node's resources, with `os` its OS name.
//! A node's allocations are full allocations, as recorded.

use axum::extract::{Path, Query, State};
use axum::response::Response;
use indexmap::IndexMap;
use ronin_state::Table;
use ronin_structs::{Allocation, Node, NodeListStub};
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::listing::{Key, ListQuery, json_list, list_page, uuid_prefix};

/// 500: a node read without an ID (recorded, plan Q65).
pub const ERR_NO_NODE_ID: &str = "missing node ID";

/// The lead of a node prefix's error (recorded, plan Q63).
pub const PREFIX_LEAD: &str = "node lookup failed: ";
use crate::reads::read_index;
use crate::response::{ApiError, json_read};

/// The node attribute `os=true` adds to a stub (provisional, plan Q17).
pub const ATTR_OS_NAME: &str = "os.name";

/// The query parameters of the node list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NodeQuery {
    /// Only nodes whose ID starts with this.
    #[serde(default)]
    pub prefix: String,
    /// Whether stubs carry the node's resources.
    #[serde(default)]
    pub resources: bool,
    /// Whether stubs carry the node's OS name.
    #[serde(default)]
    pub os: bool,
}

/// The list stub of `node`.
#[must_use]
pub fn node_stub(node: &Node, resources: bool, os: bool) -> NodeListStub {
    let address = host(&node.http_addr);
    let os_name = node
        .attributes
        .as_ref()
        .and_then(|a| a.get(ATTR_OS_NAME))
        .filter(|_| os)
        .map(|name| IndexMap::from([(ATTR_OS_NAME.to_owned(), name.clone())]));
    NodeListStub {
        address: address.to_owned(),
        attributes: os_name,
        create_index: node.create_index,
        datacenter: node.datacenter.clone(),
        drain: node.drain,
        drivers: node.drivers.clone(),
        host_volumes: node.host_volumes.clone(),
        id: node.id.clone(),
        last_drain: node.last_drain.clone(),
        modify_index: node.modify_index,
        name: node.name.clone(),
        node_class: node.node_class.clone(),
        node_pool: node.node_pool.clone(),
        node_resources: node.node_resources.clone().filter(|_| resources),
        reserved_resources: node.reserved_resources.clone().filter(|_| resources),
        scheduling_eligibility: node.scheduling_eligibility.clone(),
        status: node.status.clone(),
        status_description: node.status_description.clone(),
        version: node
            .attributes
            .as_ref()
            .and_then(|a| a.get("nomad.version"))
            .cloned()
            .unwrap_or_default(),
    }
}

/// The host of an address: `[v6]:port` and `v4:port` lose the port (and
/// the brackets); a bare IPv6 or host name stays as it is.
fn host(addr: &str) -> &str {
    if let Some(rest) = addr.strip_prefix('[') {
        return rest.split_once(']').map_or(rest, |(h, _)| h);
    }
    match addr.split_once(':') {
        Some((h, port)) if !port.contains(':') => h,
        _ => addr,
    }
}

/// `GET /v1/nodes`: the nodes whose ID starts with `prefix`, as stubs.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter` (plan Q33).
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<NodeQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Nodes], |state| {
        let index = read_index(state, &[Table::Nodes]);
        let prefix = uuid_prefix(&q.prefix, PREFIX_LEAD)?;
        let stubs: Vec<(Key, NodeListStub)> = state
            .nodes_by_prefix(&prefix)
            .map(|n| {
                (
                    Key::Text(vec![n.id.clone()]),
                    node_stub(n, q.resources, q.os),
                )
            })
            .collect();
        let (page, next) = list_page(stubs, &l)?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// `GET /v1/node/:node_id`: the node.
///
/// # Errors
/// [`ApiError::NotFound`] when there is none with that ID.
pub async fn read(
    State(api): State<Api>,
    Path(node_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    if node_id.is_empty() {
        return Err(ApiError::Refused(ERR_NO_NODE_ID.to_owned()));
    }
    blocking(&api, &b, &[Table::Nodes], |state| {
        let index = read_index(state, &[Table::Nodes]);
        let node = state.node(&node_id).ok_or(ApiError::NotFound {
            what: "node",
            index,
            known_leader: api.known_leader(),
        })?;
        Ok(json_read(index, api.known_leader(), node.as_ref()))
    })
    .await
}

/// `GET /v1/node/:node_id/allocations`: the allocations placed on the
/// node, in full.
///
/// # Errors
/// [`ApiError::BadRequest`] for a malformed `index` or `wait` (plan Q36).
pub async fn allocations(
    State(api): State<Api>,
    Path(node_id): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Allocs], |state| {
        let index = read_index(state, &[Table::Allocs]);
        let allocs: Vec<&Allocation> = state.allocs_by_node(&node_id).map(AsRef::as_ref).collect();
        Ok(json_read(index, api.known_leader(), &allocs))
    })
    .await
}
