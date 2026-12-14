//! The variable routes (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/variables>; recorded
//! scenario `variables.toml`; jobs HTTP API plan H14, Q85–Q92).
//!
//! `GET /v1/vars` lists metadata by namespace, then path, at the variables
//! table's index (at least 1, as a fresh agent answers); `per_page` tokens
//! are `<namespace>.<path>`. A `filter` that parses fails on every
//! selector while the page has entries, as the reference does (Q86).
//! `GET /v1/var/:path` answers the variable at its own `ModifyIndex`, or 404
//! `variable not found`. A path with `//` is a 307 to the path with the
//! runs of `/` collapsed (Q87).

use axum::extract::{Path, Query, Request, State};
use axum::response::Response;
use ronin_state::Table;
use ronin_structs::filter::{self, Expr};
use ronin_structs::variable::Variable;
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::conventions::redirect_to;
use crate::listing::{Key, ListQuery, json_list, list_page};
use crate::response::{ApiError, Scope, json_read};

/// 400: `GET /v1/var/` (recorded `read-no-path`).
pub const ERR_NO_PATH: &str = "missing variable path";

/// The lead of a filter that does not parse (recorded).
pub const ERR_FILTER_PARSE: &str =
    "failed to create result paginator: failed to read filter expression";

/// The namespace that lists every namespace.
const ALL_NAMESPACES: &str = "*";

/// The query parameters of the variable list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct VarsQuery {
    /// Only variables whose path starts with this.
    pub prefix: String,
}

/// The index of a variable read: the table's, at least 1 (recorded
/// `list-empty`, `read-missing`; plan Q86).
fn index(state: &ronin_state::State) -> u64 {
    state.table_index(Table::Variables).max(1)
}

/// The leftmost selector of `expr`: the first one Go's evaluator reads.
fn first_selector(expr: &Expr) -> &[String] {
    match expr {
        Expr::And(left, _) | Expr::Or(left, _) => first_selector(left),
        Expr::Not(inner) => first_selector(inner),
        Expr::Match { selector, .. } => selector,
    }
}

/// The reference's answer to a filter over a page with entries: its
/// evaluator finds no field (recorded `list-filter-*`).
fn unreadable(selector: &[String]) -> ApiError {
    let first = selector.first().map_or("", String::as_str);
    ApiError::BadRequest(format!(
        "failed to read result page: error finding value in datum: /{} at part 0: couldn't find key: struct field with name \"{first}\"",
        selector.join("/")
    ))
}

/// `GET /v1/vars`: the variables' metadata (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a filter, `index` or `wait` (module docs).
pub async fn list(
    State(api): State<Api>,
    Query(scope): Query<Scope>,
    Query(q): Query<VarsQuery>,
    Query(l): Query<ListQuery>,
    Query(b): Query<BlockingQuery>,
) -> Result<Response, ApiError> {
    let filter = l
        .filter
        .as_deref()
        .filter(|f| !f.is_empty())
        .map(filter::parse)
        .transpose()
        .map_err(|e| ApiError::BadRequest(format!("{ERR_FILTER_PARSE}: {e}")))?;
    let namespace = (scope.namespace != ALL_NAMESPACES).then_some(scope.namespace.as_str());
    blocking(&api, &b, &[Table::Variables], |state| {
        let items: Vec<(Key, _)> = state
            .variables(namespace, &q.prefix)
            .map(|v| {
                (
                    Key::Text(vec![v.namespace.clone(), v.path.clone()]),
                    v.metadata(),
                )
            })
            .collect();
        let paging = ListQuery {
            filter: None,
            ..l.clone()
        };
        let (page, next) = list_page(items, &paging)?;
        if let (Some(f), false) = (&filter, page.is_empty()) {
            return Err(unreadable(first_selector(f.expr())));
        }
        json_list(index(state), api.known_leader(), &page, next.as_deref())
    })
    .await
}

/// The path of a `/v1/var/` request with runs of `/` collapsed, and its
/// query, when it has any `//` (plan Q87).
fn collapsed(request: &Request) -> Option<String> {
    let uri = request.uri();
    if !uri.path().contains("//") {
        return None;
    }
    let mut path = String::with_capacity(uri.path().len());
    for c in uri.path().chars() {
        if !(c == '/' && path.ends_with('/')) {
            path.push(c);
        }
    }
    Some(match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path,
    })
}

/// `GET /v1/var/:path`: the variable, at its own `ModifyIndex`.
///
/// # Errors
/// [`ApiError::NotFound`] when it is missing.
pub async fn read(
    State(api): State<Api>,
    Path(path): Path<String>,
    Query(scope): Query<Scope>,
    Query(b): Query<BlockingQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    if let Some(location) = collapsed(&request) {
        return Ok(redirect_to(request.method(), &location));
    }
    blocking(&api, &b, &[Table::Variables], |state| {
        let v: &Variable = state
            .variable(&scope.namespace, &path)
            .ok_or(ApiError::NotFound {
                what: "variable",
                index: index(state),
                known_leader: api.known_leader(),
            })?;
        Ok(json_read(v.modify_index, api.known_leader(), v))
    })
    .await
}

/// `GET /v1/var/`: 400 [`ERR_NO_PATH`].
///
/// # Errors
/// Always.
pub async fn no_path() -> Result<Response, ApiError> {
    Err(ApiError::BadRequest(ERR_NO_PATH.to_owned()))
}
