//! `/v1/metrics` (public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/metrics>; recorded
//! scenario `metrics.toml`; jobs HTTP API plan H17, Q107–Q110).
//!
//! The server gauges, read when asked: the leader's queues (under its lock,
//! briefly), the job statuses (from a state snapshot, no lock), the Raft
//! peers and the autopilot health (from the cluster view), each labelled
//! with the agent's node name. `format=prometheus` answers the Prometheus
//! text, anything else go-metrics' JSON. No index headers, no blocking.

use std::collections::BTreeMap;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::HeaderValue;
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse as _, Response};
use ronin_telemetry::metrics::{Gauge, PROMETHEUS_CONTENT_TYPE, Summary};
use serde::Deserialize;

use crate::Api;
use crate::autopilot::health_of;

/// The query of `/v1/metrics`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct MetricsQuery {
    /// `prometheus` for the text form (exactly; recorded).
    pub format: Option<String>,
}

/// The reading `/v1/metrics` reports now (Q107).
fn summary(api: &Api) -> Summary {
    let mut values = api
        .leader
        .as_ref()
        .map(|handle| handle.read(ronin_server::metrics::leader_gauges))
        .unwrap_or_default();
    values.extend(ronin_server::metrics::job_status_gauges(
        &api.log.reader().snapshot(),
    ));
    let servers = api.cluster.servers();
    let voters = servers.iter().filter(|s| s.voter).count();
    let (healthy, tolerance) = health_of(&servers);
    let count = |n: usize| f64::from(u32::try_from(n).unwrap_or(u32::MAX));
    values.push(("nomad.raft.peers", count(voters)));
    values.push((
        "nomad.nomad.autopilot.healthy",
        if healthy { 1.0 } else { 0.0 },
    ));
    values.push(("nomad.nomad.autopilot.failure_tolerance", count(tolerance)));
    let labels = BTreeMap::from([("host".to_owned(), api.agent.node_name.clone())]);
    Summary {
        timestamp: api.clock.now(),
        gauges: values
            .into_iter()
            .map(|(name, value)| Gauge {
                name: name.to_owned(),
                labels: labels.clone(),
                value,
            })
            .collect(),
    }
}

/// `GET /v1/metrics` (module docs).
pub async fn metrics(State(api): State<Api>, Query(q): Query<MetricsQuery>) -> Response {
    let summary = summary(&api);
    if q.format.as_deref() == Some("prometheus") {
        let mut r = summary.to_prometheus().into_response();
        r.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE),
        );
        return r;
    }
    Json(summary.to_json()).into_response()
}
