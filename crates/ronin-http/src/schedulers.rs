//! The scheduler worker routes (public Agent API docs
//! <https://developer.hashicorp.com/nomad/api-docs/agent>; recorded
//! scenario `system.toml`; the decode answers observed on the 2.0.7
//! reference, `docs/protocol/http-api.md`; jobs HTTP API plan Q122, Q123).
//!
//! - `GET /v1/agent/schedulers` lists the workers, oldest first:
//!   `{"schedulers": [...], "server_id": "<node name>.<region>"}`.
//! - `GET /v1/agent/schedulers/config` reads the configuration:
//!   `{"enabled_schedulers", "num_schedulers", "server_id"}`.
//! - `PUT`/`POST` of it with `{"num_schedulers", "enabled_schedulers"}`
//!   changes the configuration and answers it as the `GET` does.
//!
//! None carries index headers. A refused write is a 400 `Invalid request`,
//! followed by Go's decoder text when the body did not decode. The body is
//! read as Go's decoder reads it ([`crate::gojson`]).
//!
//! - Observed on the 2.0.7 reference (`docs/protocol/http-api.md`): keys
//!   match without case, a repeated key's later value wins, a missing or
//!   `null` count is 0, and a `null` element fails validation.
//! - From the public `encoding/json` docs
//!   (<https://pkg.go.dev/encoding/json#Unmarshal>: `null` "has no effect"
//!   on a non-pointer value and sets a slice to nil), not probed: a `null`
//!   count after an earlier one keeps the earlier value, and a `null`
//!   list empties it (plan Q122, provisional).

use axum::Json;
use axum::body::Bytes;
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use ronin_server::{WorkerState, WorkerStatus};
use serde::{Serialize, Serializer};

use crate::gojson::{self, Node, element_unmarshal, fold_eq, unmarshal, value_unmarshal};
use crate::response::ApiError;
use crate::{Api, SchedulerSettings, SchedulerWorker};

/// The text of every refused write, alone or before the decoder's text
/// (recorded).
pub const ERR_INVALID_REQUEST: &str = "Invalid request";

/// The Go type a body that is no object fails to decode into (observed,
/// `docs/protocol/http-api.md`).
pub const GO_CONFIG_REQUEST: &str = "api.AgentSchedulerWorkerConfigRequest";

/// The scheduler types a configuration may name, case-sensitive (public
/// Agent API docs; recorded).
pub const SCHEDULER_TYPES: [&str; 5] = ["service", "batch", "system", "sysbatch", "_core"];

/// The scheduler type every configuration must name (recorded `no-core`).
pub const CORE_SCHEDULER: &str = "_core";

/// The `status` of a paused worker, and its `workload_status` (recorded).
pub const STATUS_PAUSED: &str = "Paused";
/// The `status` of a worker that is not paused (recorded).
pub const STATUS_STARTED: &str = "Started";
/// The `workload_status` of a worker waiting for an evaluation (recorded).
pub const WORKLOAD_WAITING: &str = "WaitingToDequeue";
/// The `workload_status` of a worker processing an evaluation
/// (provisional, Q122).
pub const WORKLOAD_SCHEDULING: &str = "Scheduling";
/// The `workload_status` of a worker backing off after a failure
/// (provisional, Q122).
pub const WORKLOAD_BACKOFF: &str = "Backoff";

/// The most workers a configuration may ask for: the CPUs (Q122; recorded
/// `too-many`).
#[must_use]
pub fn max_schedulers() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

/// `t` as Go writes a `time.Time` in RFC 3339 with nanoseconds: UTC,
/// trailing zeros of the fraction trimmed (recorded `started`).
///
/// # Errors
/// The serializer's.
pub fn rfc3339<S: Serializer>(t: &jiff::Timestamp, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(t)
}

impl SchedulerWorker {
    /// The worker `status` reports, dequeuing `enabled`; `None` for a
    /// stopped worker, which is not listed (Q122).
    #[must_use]
    pub fn from_status(status: WorkerStatus, enabled: &[String]) -> Option<Self> {
        let (s, workload) = match status.state {
            WorkerState::Paused => (STATUS_PAUSED, STATUS_PAUSED),
            WorkerState::Dequeuing => (STATUS_STARTED, WORKLOAD_WAITING),
            WorkerState::Scheduling => (STATUS_STARTED, WORKLOAD_SCHEDULING),
            WorkerState::Backoff => (STATUS_STARTED, WORKLOAD_BACKOFF),
            WorkerState::Stopped => return None,
        };
        Some(Self {
            enabled_schedulers: enabled.to_vec(),
            id: status.id,
            started: status.started,
            status: s,
            workload_status: workload,
        })
    }
}

/// `server_id`: `<node name>.<region>` (recorded).
fn server_id(api: &Api) -> String {
    format!("{}.{}", api.agent.node_name, api.region)
}

#[derive(Serialize)]
struct WorkerList {
    schedulers: Vec<SchedulerWorker>,
    server_id: String,
}

#[derive(Serialize)]
struct ConfigAnswer {
    enabled_schedulers: Vec<String>,
    num_schedulers: usize,
    server_id: String,
}

fn config_answer(api: &Api, s: SchedulerSettings) -> Response {
    Json(ConfigAnswer {
        enabled_schedulers: s.enabled_schedulers,
        num_schedulers: s.num_schedulers,
        server_id: server_id(api),
    })
    .into_response()
}

/// `GET /v1/agent/schedulers`: the workers, oldest first.
pub async fn workers(State(api): State<Api>) -> Response {
    let schedulers = api.schedulers.workers().await;
    Json(WorkerList {
        schedulers,
        server_id: server_id(&api),
    })
    .into_response()
}

/// `GET /v1/agent/schedulers/config`: the configuration.
pub async fn config(State(api): State<Api>) -> Response {
    let settings = api.schedulers.config().await;
    config_answer(&api, settings)
}

/// `PUT`/`POST /v1/agent/schedulers/config`: changes the configuration
/// and answers it (Q122).
///
/// # Errors
/// [`ApiError::BadRequest`] with [`ERR_INVALID_REQUEST`], and the decoder's
/// text for a body that did not decode.
pub async fn configure(State(api): State<Api>, body: Bytes) -> Result<Response, ApiError> {
    let settings = decode(&body)
        .map_err(|e| ApiError::BadRequest(format!("{ERR_INVALID_REQUEST}: {e}")))?
        .filter(valid)
        .ok_or_else(|| ApiError::BadRequest(ERR_INVALID_REQUEST.to_owned()))?;
    let settings = api.schedulers.configure(settings).await;
    Ok(config_answer(&api, settings))
}

/// Whether `s` asks for at most [`max_schedulers`] workers, names only
/// [`SCHEDULER_TYPES`] and names [`CORE_SCHEDULER`] (recorded).
fn valid(s: &SchedulerSettings) -> bool {
    s.num_schedulers <= max_schedulers()
        && s.enabled_schedulers
            .iter()
            .all(|n| SCHEDULER_TYPES.contains(&n.as_str()))
        && s.enabled_schedulers.iter().any(|n| n == CORE_SCHEDULER)
}

/// The body as Go decodes it; `None` for what validation refuses before
/// the rest: a `null` body (observed) and a negative count (recorded),
/// which Go's `int` takes.
fn decode(raw: &[u8]) -> Result<Option<SchedulerSettings>, String> {
    let members = match gojson::decode(raw)? {
        Node::Null => return Ok(None),
        Node::Object(members) => members,
        other => {
            return Err(value_unmarshal(other.kind(), GO_CONFIG_REQUEST));
        }
    };
    let mut num: i64 = 0;
    let mut enabled = Vec::new();
    for (key, node) in members {
        if fold_eq(&key, "num_schedulers") {
            num = match node {
                // `null` has no effect on an `int` (encoding/json docs).
                Node::Null => num,
                // Go names the number it cannot take (observed).
                Node::Number(n) => n
                    .parse()
                    .map_err(|_| unmarshal(&format!("number {n}"), "num_schedulers", "int"))?,
                other => return Err(unmarshal(other.kind(), "num_schedulers", "int")),
            };
        } else if fold_eq(&key, "enabled_schedulers") {
            enabled = match node {
                Node::Null => Vec::new(),
                Node::Array(items) => items
                    .into_iter()
                    .enumerate()
                    .map(|(i, item)| match item {
                        Node::String(name) => Ok(name),
                        Node::Null => Ok(String::new()),
                        other => Err(element_unmarshal(
                            other.kind(),
                            "enabled_schedulers",
                            i,
                            "string",
                        )),
                    })
                    .collect::<Result<_, _>>()?,
                other => return Err(unmarshal(other.kind(), "enabled_schedulers", "[]string")),
            };
        }
    }
    Ok(usize::try_from(num)
        .ok()
        .map(|num_schedulers| SchedulerSettings {
            num_schedulers,
            enabled_schedulers: enabled,
        }))
}
