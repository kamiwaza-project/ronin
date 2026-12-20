//! Search, `PUT|POST /v1/search` (public search API docs
//! <https://developer.hashicorp.com/nomad/api-docs/search>; recorded
//! `search.toml`, `docs/protocol/http-api.md` "Search"; jobs HTTP API plan
//! Q138, Q139, Q141).
//!
//! A request names a [`Context`], or `all` for every one. Its body is read
//! as Go's decoder reads it ([`crate::gojson`]): an empty body is 400
//! `Request body is empty`, a broken one 400 with Go's text
//! (`prefix-no-body`, `prefix-broken-body`). A context outside the list is
//! the 500 of [`context_error`] (`context-bogus`, `context-variables`,
//! `context-missing`).
//!
//! The namespace is the query's `namespace`, else the body's `Namespace`,
//! else `default`; `*` searches every namespace (`prefix-al-apps`,
//! `prefix-al-body-apps`, `prefix-al-any`). The query wins when both are
//! given, and under `*` an ID in two namespaces is listed twice (observed
//! on the 2.0.7 reference, 2026-12-20, `docs/protocol/http-api.md`
//! "Search"). Nodes, node pools and namespaces belong to no namespace.
//!
//! The answer's `Index` is the searched context's table index, for `all`
//! the highest of them; a context ronin does not store answers 0 (Q138).
//! `plugins`, `volumes`, `scaling_policy` and `host_volumes` always match
//! nothing (Q141).
//!
//! Prefix search ([`prefix`], Q139) matches IDs by string prefix, never as
//! a pattern (`prefix-dot-star`, `prefix-bracket`), and answers them
//! sorted, at most [`LIMIT`] per context:
//!
//! - A single context looks the prefix up and is truncated when more than
//!   [`LIMIT`] IDs match (`prefix-t`).
//! - Under `all`, a context scans its first [`LIMIT`] objects in ID order
//!   and keeps those with the prefix; it is truncated when it holds more
//!   (`prefix-t-all-late`, `prefix-x-all-late`, `prefix-g-all-late`).
//! - The UUID contexts (allocations, nodes, evaluations, deployments) read
//!   the prefix as hex digits, hyphens aside. An even number of them that
//!   are not all hex drops the context from both maps (`zz`:
//!   `prefix-zz-deployment`, `prefix-zz-all`). An odd number scans as
//!   under `all`, also in a single context (`g`: `prefix-g-evals-late`;
//!   for a prefix of hex digits this is provisional).

use std::collections::BTreeMap;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderValue;
use axum::response::Response;
use ronin_state::Table;
use serde::Serialize;

use crate::Api;
use crate::blocking::HEADER_LAST_CONTACT;
use crate::gojson::{self, Node, fold_eq, unmarshal, value_unmarshal};
use crate::jobs::{GivenNamespace, NAMESPACE_ANY};
use crate::query::Query;
use crate::response::{ApiError, DEFAULT_NAMESPACE, json_read};

/// The most IDs a context answers, and the most objects a scan looks at
/// (the `search` block's documented `limit_query`; recorded `prefix-t`).
pub const LIMIT: usize = 20;

/// The shortest fuzzy search text, in characters (the documented
/// `min_term_length`).
pub const MIN_TERM: usize = 2;

/// The Go type a prefix search body decodes into, named in the error for a
/// body that is no object (observed on the 2.0.7 reference, 2026-12-20,
/// `docs/protocol/http-api.md` "Search").
pub const GO_SEARCH_REQUEST: &str = "structs.SearchRequest";

/// The Go type a fuzzy search body decodes into (observed as
/// [`GO_SEARCH_REQUEST`]).
pub const GO_FUZZY_SEARCH_REQUEST: &str = "structs.FuzzySearchRequest";

/// The Go type of a body's `Context`, named in its type error (observed as
/// [`GO_SEARCH_REQUEST`]).
pub const GO_CONTEXT: &str = "structs.Context";

/// What a search looks in (recorded, Q138).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Context {
    /// Allocations, by ID.
    Allocs,
    /// Jobs, by ID.
    Jobs,
    /// Nodes, by ID.
    Nodes,
    /// Node pools, by name.
    NodePools,
    /// Evaluations, by ID.
    Evals,
    /// Deployments, by ID.
    Deployment,
    /// CSI plugins: ronin stores none (Q141).
    Plugins,
    /// CSI volumes: ronin stores none (Q141).
    Volumes,
    /// Scaling policies: ronin stores none (Q141).
    ScalingPolicy,
    /// Variables, by path.
    Vars,
    /// Namespaces, by name.
    Namespaces,
    /// Host volumes: ronin stores none (Q141).
    HostVolumes,
}

impl Context {
    /// Every context, in the order of the error text (recorded).
    pub const ALL: [Self; 12] = [
        Self::Allocs,
        Self::Jobs,
        Self::Nodes,
        Self::NodePools,
        Self::Evals,
        Self::Deployment,
        Self::Plugins,
        Self::Volumes,
        Self::ScalingPolicy,
        Self::Vars,
        Self::Namespaces,
        Self::HostVolumes,
    ];

    /// The context's name, in requests and as the answer's key.
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            Self::Allocs => "allocs",
            Self::Jobs => "jobs",
            Self::Nodes => "nodes",
            Self::NodePools => "node_pools",
            Self::Evals => "evals",
            Self::Deployment => "deployment",
            Self::Plugins => "plugins",
            Self::Volumes => "volumes",
            Self::ScalingPolicy => "scaling_policy",
            Self::Vars => "vars",
            Self::Namespaces => "namespaces",
            Self::HostVolumes => "host_volumes",
        }
    }

    /// The table the context reads, if ronin stores it.
    #[must_use]
    pub const fn table(self) -> Option<Table> {
        match self {
            Self::Allocs => Some(Table::Allocs),
            Self::Jobs => Some(Table::Jobs),
            Self::Nodes => Some(Table::Nodes),
            Self::NodePools => Some(Table::NodePools),
            Self::Evals => Some(Table::Evals),
            Self::Deployment => Some(Table::Deployment),
            Self::Vars => Some(Table::Variables),
            Self::Namespaces => Some(Table::Namespaces),
            Self::Plugins | Self::Volumes | Self::ScalingPolicy | Self::HostVolumes => None,
        }
    }

    /// Whether its IDs are UUIDs, which a prefix searches as hex (Q139).
    #[must_use]
    pub const fn is_uuid(self) -> bool {
        matches!(
            self,
            Self::Allocs | Self::Nodes | Self::Evals | Self::Deployment
        )
    }
}

/// The contexts a request searches: `all` or one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Contexts {
    /// Every context (`all`).
    All,
    /// One context.
    One(Context),
}

impl Contexts {
    /// The request's `Context`.
    ///
    /// # Errors
    /// [`ApiError::Refused`] with [`context_error`] for any other name,
    /// the empty one included (recorded).
    pub fn parse(name: &str) -> Result<Self, ApiError> {
        if name == "all" {
            return Ok(Self::All);
        }
        Context::ALL
            .into_iter()
            .find(|c| c.key() == name)
            .map(Self::One)
            .ok_or_else(|| ApiError::Refused(context_error(name)))
    }

    /// The contexts, in [`Context::ALL`]'s order.
    #[must_use]
    pub fn list(self) -> Vec<Context> {
        match self {
            Self::All => Context::ALL.to_vec(),
            Self::One(c) => vec![c],
        }
    }

    /// The answer's index: the highest index of the contexts' tables, 0
    /// for those ronin does not store (Q138).
    #[must_use]
    pub fn index(self, state: &ronin_state::State) -> u64 {
        let tables: Vec<Table> = self.list().into_iter().filter_map(Context::table).collect();
        state.max_index(&tables)
    }
}

/// The 500 text for the context `got` (recorded `context-bogus`).
#[must_use]
pub fn context_error(got: &str) -> String {
    let names: Vec<&str> = Context::ALL.iter().map(|c| c.key()).collect();
    format!(
        "context must be one of [{}] or 'all' for all contexts; got {}",
        names.join(" "),
        ronin_structs::go::quote(got)
    )
}

/// The namespaces a search covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// Every namespace (`*`).
    Any,
    /// One namespace.
    Namespace(String),
}

impl Scope {
    /// The scope of a request: the query's namespace, else the body's,
    /// else `default`; `*` is every one (module docs).
    #[must_use]
    pub fn of(query: Option<&str>, body: &str) -> Self {
        let name = query
            .filter(|ns| !ns.is_empty())
            .or(Some(body).filter(|ns| !ns.is_empty()))
            .unwrap_or(DEFAULT_NAMESPACE);
        if name == NAMESPACE_ANY {
            Self::Any
        } else {
            Self::Namespace(name.to_owned())
        }
    }

    /// Whether it covers `namespace`.
    #[must_use]
    pub fn covers(&self, namespace: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Namespace(ns) => ns == namespace,
        }
    }
}

/// The two search requests, as Go decodes them (observed on the 2.0.7
/// reference, 2026-12-20, `docs/protocol/http-api.md` "Search").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `/v1/search`: `Prefix`, `Context`, `Namespace`; a `Text` is ignored.
    Prefix,
    /// `/v1/search/fuzzy`: `Text`, and also `Prefix`, `Context`,
    /// `Namespace`.
    Fuzzy,
}

impl Kind {
    /// The Go type the body decodes into.
    #[must_use]
    pub const fn go_type(self) -> &'static str {
        match self {
            Self::Prefix => GO_SEARCH_REQUEST,
            Self::Fuzzy => GO_FUZZY_SEARCH_REQUEST,
        }
    }
}

/// A search request's body: `Prefix`, `Text` (fuzzy only), `Context` and
/// `Namespace`; empty means not given.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Request {
    /// The prefix.
    pub prefix: String,
    /// The fuzzy search text.
    pub text: String,
    /// The context's name.
    pub context: String,
    /// The namespace.
    pub namespace: String,
}

/// Reads a search body of `kind` as Go's decoder reads it: field names
/// without case, a later duplicate replacing an earlier one, `null` an
/// empty value, other fields ignored (observed, [`Kind`]).
///
/// # Errors
/// Go's text for a body it cannot decode, or a field of the wrong type.
pub fn request(raw: &[u8], kind: Kind) -> Result<Request, String> {
    let members = match gojson::decode(raw)? {
        Node::Null => return Ok(Request::default()),
        Node::Object(members) => members,
        other => return Err(value_unmarshal(other.kind(), kind.go_type())),
    };
    let mut request = Request::default();
    for (key, node) in members {
        let (field, go_type, slot) = if fold_eq(&key, "Prefix") {
            ("Prefix", "string", &mut request.prefix)
        } else if kind == Kind::Fuzzy && fold_eq(&key, "Text") {
            ("Text", "string", &mut request.text)
        } else if fold_eq(&key, "Context") {
            ("Context", GO_CONTEXT, &mut request.context)
        } else if fold_eq(&key, "Namespace") {
            ("Namespace", "string", &mut request.namespace)
        } else {
            continue;
        };
        match node {
            Node::String(s) => *slot = s,
            Node::Null => slot.clear(),
            other => return Err(unmarshal(other.kind(), field, go_type)),
        }
    }
    Ok(request)
}

/// A prefix search's result.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchAnswer {
    /// The answer's index (Q138).
    pub index: u64,
    /// The matching IDs by context, `None` when none match.
    pub matches: BTreeMap<&'static str, Option<Vec<String>>>,
    /// Whether a context's IDs were cut short.
    pub truncations: BTreeMap<&'static str, bool>,
}

/// The first `bound` IDs of `context` in `scope` that start with
/// `prefix`, in ID order. Each table is read in its own order; only the
/// IDs of several namespaces are merged and sorted (by ID, a duplicate in
/// namespace order).
fn ordered(
    state: &ronin_state::State,
    scope: &Scope,
    context: Context,
    prefix: &str,
    bound: usize,
) -> Vec<String> {
    let first = |ids: &mut dyn Iterator<Item = String>| ids.take(bound).collect();
    let merged = |ids: &mut dyn Iterator<Item = String>| {
        let mut ids: Vec<String> = ids.collect();
        ids.sort();
        ids.truncate(bound);
        ids
    };
    let named = |name: &String| name.starts_with(prefix);
    match (context, scope) {
        (Context::Jobs, Scope::Namespace(ns)) => {
            first(&mut state.jobs_by_prefix(ns, prefix).map(|j| j.id.clone()))
        }
        (Context::Jobs, Scope::Any) => merged(
            &mut state
                .jobs()
                .filter(|j| j.id.starts_with(prefix))
                .map(|j| j.id.clone()),
        ),
        (Context::Vars, Scope::Namespace(ns)) => {
            first(&mut state.variables(Some(ns), prefix).map(|v| v.path.clone()))
        }
        (Context::Vars, Scope::Any) => {
            merged(&mut state.variables(None, prefix).map(|v| v.path.clone()))
        }
        (Context::Allocs, _) => first(
            &mut state
                .allocs_by_prefix(prefix)
                .filter(|a| scope.covers(&a.namespace))
                .map(|a| a.id.clone()),
        ),
        (Context::Evals, _) => first(
            &mut state
                .evals_by_prefix(prefix)
                .filter(|e| scope.covers(&e.namespace))
                .map(|e| e.id.clone()),
        ),
        (Context::Deployment, _) => first(
            &mut state
                .deployments_by_prefix(prefix)
                .filter(|d| scope.covers(&d.namespace))
                .map(|d| d.id.clone()),
        ),
        (Context::Nodes, _) => first(&mut state.nodes_by_prefix(prefix).map(|n| n.id.clone())),
        (Context::NodePools, _) => {
            first(&mut state.node_pools().map(|p| p.name.clone()).filter(named))
        }
        (Context::Namespaces, _) => {
            first(&mut state.namespaces().map(|n| n.name.clone()).filter(named))
        }
        (
            Context::Plugins | Context::Volumes | Context::ScalingPolicy | Context::HostVolumes,
            _,
        ) => Vec::new(),
    }
}

/// How a context searches a prefix (module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    /// Every ID with the prefix.
    Lookup,
    /// The first [`LIMIT`] IDs with the prefix.
    Scan,
    /// Not at all: the context leaves the answer.
    Dropped,
}

/// How `context` searches `prefix`, under `all` or alone (module docs).
fn way(context: Context, prefix: &str, all: bool) -> Way {
    if context.is_uuid() {
        let digits: Vec<char> = prefix.chars().filter(|&c| c != '-').collect();
        if digits.len() % 2 == 1 {
            return Way::Scan;
        }
        if !digits.iter().all(char::is_ascii_hexdigit) {
            return Way::Dropped;
        }
    }
    if all { Way::Scan } else { Way::Lookup }
}

/// Prefix search: the IDs of `contexts` in `scope` that start with
/// `prefix` (module docs).
#[must_use]
pub fn prefix(
    state: &ronin_state::State,
    scope: &Scope,
    prefix: &str,
    contexts: Contexts,
) -> SearchAnswer {
    let mut answer = SearchAnswer {
        index: contexts.index(state),
        ..SearchAnswer::default()
    };
    for context in contexts.list() {
        // One more than the limit tells whether there are more.
        let (mut found, truncated) = match way(context, prefix, contexts == Contexts::All) {
            Way::Dropped => continue,
            Way::Scan => {
                let first = ordered(state, scope, context, "", LIMIT + 1);
                let truncated = first.len() > LIMIT;
                let found = first
                    .into_iter()
                    .take(LIMIT)
                    .filter(|id| id.starts_with(prefix))
                    .collect();
                (found, truncated)
            }
            Way::Lookup => {
                let found = ordered(state, scope, context, prefix, LIMIT + 1);
                let truncated = found.len() > LIMIT;
                (found, truncated)
            }
        };
        found.truncate(LIMIT);
        answer
            .matches
            .insert(context.key(), (!found.is_empty()).then_some(found));
        answer.truncations.insert(context.key(), truncated);
    }
    answer
}

/// A search's answer body (recorded shape).
#[derive(Debug, Serialize)]
struct Body<'a, M: Serialize> {
    #[serde(rename = "Index")]
    index: u64,
    #[serde(rename = "KnownLeader")]
    known_leader: bool,
    #[serde(rename = "LastContact")]
    last_contact: i64,
    #[serde(rename = "Matches")]
    matches: &'a M,
    #[serde(rename = "NextToken")]
    next_token: &'static str,
    #[serde(rename = "Truncations")]
    truncations: &'a BTreeMap<&'static str, bool>,
}

/// A search's 200: the body, the read's headers and `X-Nomad-LastContact:
/// 0` (recorded).
fn reply<M: Serialize>(
    api: &Api,
    index: u64,
    matches: &M,
    truncations: &BTreeMap<&'static str, bool>,
) -> Response {
    let body = Body {
        index,
        known_leader: api.known_leader(),
        last_contact: 0,
        matches,
        next_token: "",
        truncations,
    };
    let mut r = json_read(index, api.known_leader(), &body);
    r.headers_mut()
        .insert(HEADER_LAST_CONTACT, HeaderValue::from_static("0"));
    r
}

/// `PUT|POST /v1/search`: prefix search (module docs).
///
/// # Errors
/// [`ApiError::BadRequest`] for a body Go cannot decode;
/// [`ApiError::Refused`] for an unknown context.
pub async fn prefix_search(
    State(api): State<Api>,
    Query(given): Query<GivenNamespace>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let request = request(&body, Kind::Prefix).map_err(ApiError::BadRequest)?;
    let contexts = Contexts::parse(&request.context)?;
    let scope = Scope::of(given.namespace.as_deref(), &request.namespace);
    let state = api.reader().snapshot();
    let answer = prefix(&state, &scope, &request.prefix, contexts);
    Ok(reply(
        &api,
        answer.index,
        &answer.matches,
        &answer.truncations,
    ))
}
