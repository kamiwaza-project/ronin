//! The node pool routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/node-pools>; recorded
//! scenario `node_pools.toml`; jobs HTTP API plan H12, Q71–Q73).
//!
//! `GET /v1/node/pools` lists by name (a plain `prefix`, name tokens);
//! `GET /v1/node/pool/:name` answers at the pool's own `ModifyIndex`, or
//! 404; `/nodes` and `/jobs` list the pool's nodes and jobs at the highest
//! index among them, 0 for none (recorded). The pool `all` has every node.

use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_server::node_pools::POOL_ALL;
use ronin_state::Table;
use ronin_structs::{Job, Node, NodePool};
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::jobs::NAMESPACE_ANY;
use crate::listing::{Key, ListQuery, json_list, list_page};
use crate::nodes::node_stub;
use crate::reads::{job_stub, read_index};
use crate::response::{ApiError, default_namespace, json_read, namespace};

/// The query parameters of the pool list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct PoolQuery {
    /// Only pools whose name starts with this.
    pub prefix: String,
}

/// `GET /v1/node/pools`: the pools by name.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<PoolQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::NodePools], |state| {
        let index = read_index(state, &[Table::NodePools]);
        let pools: Vec<(Key, &NodePool)> = state
            .node_pools()
            .filter(|p| p.name.starts_with(&q.prefix))
            .map(|p| (Key::Text(vec![p.name.clone()]), p.as_ref()))
            .collect();
        let (page, next) = list_page(pools, &l)?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// `GET /v1/node/pool/:name`: the pool, at its own `ModifyIndex`.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing.
pub async fn read(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::NodePools], |state| {
        let pool = state.node_pool(&name).ok_or(ApiError::NotFound {
            what: "node pool",
            index: read_index(state, &[Table::NodePools]),
            known_leader: api.known_leader(),
        })?;
        Ok(json_read(
            pool.modify_index,
            api.known_leader(),
            pool.as_ref(),
        ))
    })
    .await
}

/// `GET /v1/node/pool/:name/nodes`: the pool's nodes (every node for
/// `all`), as stubs.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn nodes(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Nodes], |state| {
        let nodes: Vec<&Node> = if name == POOL_ALL {
            state.nodes().map(AsRef::as_ref).collect()
        } else {
            state.nodes_by_pool(&name).map(AsRef::as_ref).collect()
        };
        let index = nodes.iter().map(|n| n.modify_index).max().unwrap_or(0);
        let stubs: Vec<_> = nodes
            .into_iter()
            .map(|n| (Key::Text(vec![n.id.clone()]), node_stub(n, false, false)))
            .collect();
        let (page, next) = list_page(stubs, &l)?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// The namespace of a pool's jobs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PoolJobsQuery {
    /// The namespace; `default` when not given, `*` for every namespace.
    #[serde(default = "default_namespace", deserialize_with = "namespace")]
    pub namespace: String,
}

/// `GET /v1/node/pool/:name/jobs`: the jobs whose pool is `name`, as
/// stubs, at the highest index among them and their summaries.
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn jobs(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(q): Query<PoolJobsQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    let tables = [Table::Jobs, Table::JobSummary];
    blocking(&api, &b, &tables, |state| {
        let jobs: Vec<&Job> = state
            .jobs()
            .filter(|j| j.node_pool == name)
            .filter(|j| q.namespace == NAMESPACE_ANY || j.namespace == q.namespace)
            .map(AsRef::as_ref)
            .collect();
        let mut index = 0;
        let stubs: Vec<_> = jobs
            .into_iter()
            .map(|j| {
                let summary = state.job_summary(&j.namespace, &j.id);
                index = index
                    .max(j.modify_index)
                    .max(summary.map_or(0, |s| s.modify_index));
                let key = Key::Text(vec![j.namespace.clone(), j.id.clone()]);
                (key, job_stub(j, summary.map(AsRef::as_ref), false))
            })
            .collect();
        let (page, next) = list_page(stubs, &l)?;
        json_list(index, api.known_leader(), &page, next.as_deref())
    })
    .await
}
