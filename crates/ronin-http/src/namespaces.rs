//! The namespace routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/namespaces>; recorded
//! scenario `namespaces.toml`; jobs HTTP API plan H13, Q79–Q84).
//!
//! `GET /v1/namespaces` lists by name with a plain `prefix`; `per_page` and
//! `next_token` are ignored (recorded). `GET /v1/namespace/:name` answers at
//! the namespace's own `ModifyIndex`, or 404 `Namespace not found`.

use axum::extract::{Path, Query, State};
use axum::response::Response;
use ronin_state::Table;
use ronin_structs::Namespace;
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::listing::{Key, ListQuery, json_list, list_page};
use crate::reads::read_index;
use crate::response::{ApiError, json_read};

/// The query parameters of the namespace list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct NamespaceQuery {
    /// Only namespaces whose name starts with this.
    pub prefix: String,
    /// A filter expression.
    pub filter: Option<String>,
}

/// `GET /v1/namespaces`: the namespaces by name, unpaged (recorded).
///
/// # Errors
/// [`ApiError::BadRequest`] for a bad `filter`, `index` or `wait`.
pub async fn list(
    State(api): State<Api>,
    Query(q): Query<NamespaceQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Namespaces], |state| {
        let index = read_index(state, &[Table::Namespaces]);
        let items: Vec<(Key, &Namespace)> = state
            .namespaces()
            .filter(|n| n.name.starts_with(&q.prefix))
            .map(|n| (Key::Text(vec![n.name.clone()]), n.as_ref()))
            .collect();
        // Only the filter: the reference pages no namespace list.
        let l = ListQuery {
            filter: q.filter.clone(),
            ..ListQuery::default()
        };
        let (page, _) = list_page(items, &l)?;
        json_list(index, api.known_leader(), &page, None)
    })
    .await
}

/// `GET /v1/namespace/:name`: the namespace, at its own `ModifyIndex`.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing.
pub async fn read(
    State(api): State<Api>,
    Path(name): Path<String>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    blocking(&api, &b, &[Table::Namespaces], |state| {
        let ns = state.namespace(&name).ok_or(ApiError::NotFound {
            what: "Namespace",
            index: read_index(state, &[Table::Namespaces]),
            known_leader: api.known_leader(),
        })?;
        Ok(json_read(ns.modify_index, api.known_leader(), ns.as_ref()))
    })
    .await
}
