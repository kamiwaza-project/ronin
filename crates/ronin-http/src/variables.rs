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
//!
//! `PUT /v1/var/:path` reads its body as Go's decoder does
//! ([`crate::gojson`]): its texts are the reference's (Q88). The body's
//! `Namespace` wins over the query's (observed). A write answers the
//! variable at the write's index; `DELETE` answers 204. A refused
//! check-and-set is 409 with the current variable, or the zero body at
//! index 0 when there is none (Q89).

use std::collections::BTreeMap;

use axum::body::to_bytes;
use axum::extract::{Path, Query, Request, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use ronin_server::commit::{CommitError, VarConflict, VarOp, Write};
use ronin_server::log::LogError;
use ronin_server::variables::{check_path, check_size};
use ronin_state::Table;
use ronin_structs::filter::{self, Expr};
use ronin_structs::variable::Variable;
use serde::Deserialize;

use crate::Api;
use crate::blocking::{BlockingQuery, blocking};
use crate::conventions::redirect_to;
use crate::gojson::{self, Node};
use crate::listing::{Key, ListQuery, json_list, list_page};
use crate::response::{ApiError, HEADER_INDEX, Scope, TEXT_PLAIN, json_read, json_write};
use crate::writes::refused;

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

/// 400: a set without items (recorded `no-items`, `empty-items`).
pub const ERR_NO_ITEMS: &str = "variable missing required Items object";

/// 400: `namespace=*` on a write (observed by `curl`).
pub const ERR_WILDCARD: &str = "can not target wildcard (\"*\")namespace";

/// 400: check-and-set with a lock operation (observed by `curl`).
pub const ERR_CAS_LOCK: &str = "CAS can't be used with lock operations";

/// The lead of the reference's errors from its RPC layer, answered at
/// index 0 (recorded `path-dot`).
const RPC_400: &str = "RPC Error:: 400,";

/// The Go type a variable body decodes into, as its type errors name it.
const GO_VARIABLE: &str = "structs.VariableDecrypted";

/// The Go type of a lock body, as its type error names it (observed).
const GO_LOCK: &str = "struct { TTL interface {}; LockDelay interface {}; *structs.Alias }";

/// A variable write's body, as far as the route reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct VarBody {
    /// The body's namespace, when it names one.
    namespace: Option<String>,
    /// The items; `None` when the body has none.
    items: Option<BTreeMap<String, String>>,
}

fn unmarshal(kind: &str, field: &str, go_type: &str) -> String {
    format!("json: cannot unmarshal {kind} into Go struct field .{field} of type {go_type}")
}

/// Checks a body field Go decodes into `go_type`; a number must fit it.
fn scalar(node: &Node, field: &str, go_type: &str) -> Result<(), String> {
    let fits = match (node, go_type) {
        (Node::Null, _) | (Node::String(_), "string") => true,
        (Node::Number(n), "uint64") => n.parse::<u64>().is_ok(),
        (Node::Number(n), "int64") => n.parse::<i64>().is_ok(),
        _ => false,
    };
    if fits {
        return Ok(());
    }
    Err(match node {
        Node::Number(n) if go_type != "string" => unmarshal(&format!("number {n}"), field, go_type),
        other => unmarshal(other.kind(), field, go_type),
    })
}

/// Reads a variable body (module docs): Go's field names, matched without
/// case; a repeated `Items` merges into the earlier one.
fn var_body(raw: &[u8]) -> Result<VarBody, String> {
    let members = match gojson::decode(raw)? {
        Node::Null => return Ok(VarBody::default()),
        Node::Object(members) => members,
        other => {
            return Err(format!(
                "json: cannot unmarshal {} into Go value of type {GO_VARIABLE}",
                other.kind()
            ));
        }
    };
    let mut body = VarBody::default();
    for (key, node) in members {
        let field = [
            "Namespace",
            "Path",
            "Items",
            "Lock",
            "CreateIndex",
            "ModifyIndex",
            "CreateTime",
            "ModifyTime",
        ]
        .into_iter()
        .find(|f| f.eq_ignore_ascii_case(&key));
        match (field, node) {
            (Some("Namespace"), Node::String(ns)) => body.namespace = Some(ns),
            (Some(f @ ("Namespace" | "Path")), node) => scalar(&node, f, "string")?,
            (Some(f @ ("CreateIndex" | "ModifyIndex")), node) => scalar(&node, f, "uint64")?,
            (Some(f @ ("CreateTime" | "ModifyTime")), node) => scalar(&node, f, "int64")?,
            (Some("Items"), Node::Null) => body.items = None,
            (Some("Items"), Node::Object(items)) => {
                let map = body.items.get_or_insert_with(BTreeMap::new);
                for (k, v) in items {
                    let value = match v {
                        Node::String(s) => s,
                        Node::Null => String::new(),
                        other => {
                            return Err(unmarshal(other.kind(), &format!("Items.{k}"), "string"));
                        }
                    };
                    map.insert(k, value);
                }
            }
            (Some("Items"), other) => {
                return Err(unmarshal(other.kind(), "Items", "structs.VariableItems"));
            }
            (
                Some("Lock"),
                other @ (Node::Bool(_) | Node::Number(_) | Node::String(_) | Node::Array(_)),
            ) => {
                return Err(format!(
                    "json: cannot unmarshal {} into Go value of type {GO_LOCK}",
                    other.kind()
                ));
            }
            // A lock is read by the lock operations; other fields are
            // ignored.
            _ => {}
        }
    }
    Ok(body)
}

/// A text answer with `status`, at `index` when given.
fn text(status: StatusCode, body: String, index: Option<u64>) -> Response {
    let mut r = (status, body).into_response();
    r.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_PLAIN));
    if let Some(index) = index {
        r.headers_mut()
            .insert(HEADER_INDEX, HeaderValue::from(index));
    }
    r
}

/// 400 with no index: the HTTP layer refused the request.
/// A refusal: the answer a write gives instead of writing.
struct Refusal(Box<Response>);

fn bad_request(body: impl Into<String>) -> Refusal {
    Refusal(Box::new(text(StatusCode::BAD_REQUEST, body.into(), None)))
}

/// 400 at index 0: the reference's RPC layer refused the request.
fn rpc_refused(reason: &str) -> Refusal {
    Refusal(Box::new(text(
        StatusCode::BAD_REQUEST,
        format!("{RPC_400}{reason}"),
        Some(0),
    )))
}

/// 409 with the variable a refused write names (plan Q89).
fn conflict(c: &VarConflict) -> Response {
    let (body, index) = match c {
        VarConflict::Changed(v) => (v.as_ref().clone(), Some(v.modify_index)),
        VarConflict::Missing { namespace, path } => (Variable::zero(namespace, path), Some(0)),
    };
    // A stored variable always serializes.
    let json = serde_json::to_string(&body).unwrap_or_default();
    text(StatusCode::CONFLICT, json, index)
}

/// A write's failure: a conflict as 409, the rest as every route answers.
fn write_failed(api: &Api, e: &LogError) -> Refusal {
    Refusal(Box::new(match e {
        LogError::Commit(CommitError::Variable(c)) => conflict(c),
        other => refused(api, other).into_response(),
    }))
}

/// The query of a variable write.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct VarWriteQuery {
    /// The namespace, when the body names none.
    pub namespace: Option<String>,
    /// The `ModifyIndex` the writer saw.
    pub cas: Option<String>,
}

/// The `cas` parameter (Go's `strconv.ParseUint` texts, observed).
fn parse_cas(cas: Option<&str>) -> Result<Option<u64>, Refusal> {
    let Some(cas) = cas else {
        return Ok(None);
    };
    let digits = !cas.is_empty() && cas.bytes().all(|b| b.is_ascii_digit());
    let reason = if digits {
        "value out of range"
    } else {
        "invalid syntax"
    };
    match cas.parse::<u64>() {
        Ok(n) if digits => Ok(Some(n)),
        _ => Err(bad_request(format!(
            "can not parse cas: strconv.ParseUint: parsing {cas:?}: {reason}"
        ))),
    }
}

/// The namespace a write names: the body's, else the query's, else
/// `default`; `*` is refused (observed).
fn write_namespace(body: Option<String>, query: Option<String>) -> Result<String, Refusal> {
    let ns = body
        .filter(|ns| !ns.is_empty())
        .or(query.filter(|ns| !ns.is_empty()))
        .unwrap_or_else(|| crate::response::DEFAULT_NAMESPACE.to_owned());
    if ns == ALL_NAMESPACES {
        return Err(rpc_refused(ERR_WILDCARD));
    }
    Ok(ns)
}

/// `PUT /v1/var/:path`: writes the variable (module docs).
///
/// # Errors
/// None of its own: every refusal is an answer.
pub async fn put(
    State(api): State<Api>,
    Path(path): Path<String>,
    Query(q): Query<VarWriteQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    if let Some(location) = collapsed(&request) {
        return Ok(redirect_to(request.method(), &location));
    }
    // A body that cannot be read counts as empty.
    let raw = to_bytes(request.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    Ok(set(&api, path, q, &raw).await.unwrap_or_else(|r| *r.0))
}

async fn set(api: &Api, path: String, q: VarWriteQuery, raw: &[u8]) -> Result<Response, Refusal> {
    let body = var_body(raw).map_err(bad_request)?;
    let cas = parse_cas(q.cas.as_deref())?;
    let items = body
        .items
        .filter(|items| !items.is_empty())
        .ok_or_else(|| bad_request(ERR_NO_ITEMS))?;
    let namespace = write_namespace(body.namespace, q.namespace)?;
    check_path(&path).map_err(|e| rpc_refused(&e))?;
    let sized = Variable {
        items,
        ..Variable::default()
    };
    check_size(&sized).map_err(rpc_refused)?;
    let (index, applied) = api
        .log
        .write(Write::SetVariable {
            namespace,
            path,
            items: sized.items,
            cas,
            op: VarOp::Set,
        })
        .await
        .map_err(|e| write_failed(api, &e))?;
    // A set always writes its variable.
    let v = applied.variable.unwrap_or_default();
    Ok(json_write(index, v.as_ref()))
}

/// `DELETE /v1/var/:path`: deletes the variable; 204 with the index.
///
/// # Errors
/// None of its own: every refusal is an answer.
pub async fn delete(
    State(api): State<Api>,
    Path(path): Path<String>,
    Query(q): Query<VarWriteQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    if let Some(location) = collapsed(&request) {
        return Ok(redirect_to(request.method(), &location));
    }
    Ok(remove(&api, path, q).await.unwrap_or_else(|r| *r.0))
}

async fn remove(api: &Api, path: String, q: VarWriteQuery) -> Result<Response, Refusal> {
    let cas = parse_cas(q.cas.as_deref())?;
    let namespace = write_namespace(None, q.namespace)?;
    check_path(&path).map_err(|e| rpc_refused(&e))?;
    let (index, _) = api
        .log
        .write(Write::DeleteVariable {
            namespace,
            path,
            cas,
        })
        .await
        .map_err(|e| write_failed(api, &e))?;
    let mut r = StatusCode::NO_CONTENT.into_response();
    r.headers_mut()
        .insert(HEADER_INDEX, HeaderValue::from(index));
    Ok(r)
}
