//! `/v1/metrics` (API-009; recorded scenario `metrics.toml`; jobs HTTP API
//! plan H17, Q107–Q110).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::sync::Arc;

use ronin_http::{AgentInfo, RaftServer, StaticCluster};
use serde_json::{Map, Value, json};

/// A leading API with one server and the reference's node name.
fn api() -> ronin_http::Api {
    let (base, _log, _clock) = common::leading_api();
    ronin_http::Api {
        cluster: Arc::new(StaticCluster {
            leader: "10.89.5.2:4647".into(),
            peers: vec!["10.89.5.2:4647".into()],
            servers: vec![RaftServer {
                id: "45cb11f6-1dfe-0d41-e125-7e7f6045803e".into(),
                name: "nomad-reference.global".into(),
                address: "10.89.5.2:4647".into(),
                leader: true,
                voter: true,
                term: 2,
                stable_since: jiff::Timestamp::UNIX_EPOCH,
                ..ronin_http::RaftServer::default()
            }],
        }),
        agent: Arc::new(AgentInfo {
            node_name: "nomad-reference".into(),
            ..AgentInfo::default()
        }),
        ..base
    }
}

/// The recorder's metrics summary (xtask `summarise_metrics`), ported.
fn summarise(body: &str, prefixes: &[String]) -> Value {
    let wanted = |name: &str| prefixes.iter().any(|p| name.starts_with(p.as_str()));
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(body) {
        // The top-level keys in the text's order.
        let keys: Vec<String> = [
            "Counters",
            "Gauges",
            "Points",
            "PrecisionGauges",
            "Samples",
            "Timestamp",
        ]
        .into_iter()
        .filter(|k| map.contains_key(*k))
        .map(|k| (body.find(&format!("\"{k}\"")).unwrap(), k.to_owned()))
        .collect::<std::collections::BTreeMap<_, _>>()
        .into_values()
        .collect();
        let gauges: Map<String, Value> = map["Gauges"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|g| wanted(g["Name"].as_str().unwrap()))
            .map(|g| {
                let labels: Vec<&String> = g["Labels"].as_object().unwrap().keys().collect();
                (
                    g["Name"].as_str().unwrap().to_owned(),
                    json!({"labels": labels, "value": g["Value"].as_f64().unwrap()}),
                )
            })
            .collect();
        let ts = map["Timestamp"].as_str().unwrap();
        let timestamp_ok = ts.len() == 29 && ts.ends_with("0 +0000 UTC");
        return json!({"metrics": {"keys": keys, "timestamp_ok": timestamp_ok, "gauges": gauges}});
    }
    let underscored: Vec<String> = prefixes.iter().map(|p| p.replace('.', "_")).collect();
    let mut types = std::collections::HashMap::new();
    let mut families = Map::new();
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').unwrap();
            types.insert(name.to_owned(), kind.to_owned());
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let (series, value) = line.rsplit_once(' ').unwrap();
        let (name, labels) = series.split_once('{').unwrap();
        if !underscored.iter().any(|p| name.starts_with(p.as_str())) {
            continue;
        }
        let mut keys: Vec<&str> = labels
            .trim_end_matches('}')
            .split(',')
            .map(|l| l.split_once('=').unwrap().0)
            .collect();
        keys.sort_unstable();
        families.insert(
            name.to_owned(),
            json!({"type": types[name], "labels": keys, "value": value.parse::<f64>().unwrap()}),
        );
    }
    json!({"metrics": {"families": families}})
}

/// The `step` tables of `metrics.toml`.
fn scenario_steps() -> Vec<toml::Value> {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/scenarios/metrics.toml"
    ))
    .unwrap();
    let scenario: toml::Value = toml::from_str(&text).unwrap();
    scenario["step"].as_array().unwrap().clone()
}

// req: API-009, API-004 (every recorded step: the JSON and Prometheus
// forms with the fifteen server gauges at their fresh values, `pretty`,
// other formats as JSON, no blocking, no index headers, the refused
// methods; plan Q107–Q110)
#[tokio::test]
async fn metrics_match_the_recording() {
    let api = api();
    for step in scenario_steps() {
        let name = step["name"].as_str().unwrap();
        let method = step
            .get("method")
            .and_then(toml::Value::as_str)
            .unwrap_or("GET");
        let r = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            common::send_raw(api.clone(), method, step["path"].as_str().unwrap(), b""),
        )
        .await
        .unwrap_or_else(|_| panic!("{name}: answers at once"));
        let want = common::recorded("metrics", name);
        assert_eq!(
            u64::from(r.status().as_u16()),
            want["status"].as_u64().unwrap(),
            "{name}"
        );
        for header in ["content-type", "x-nomad-index", "x-nomad-knownleader"] {
            assert_eq!(
                r.headers()
                    .get(header)
                    .map(|v| v.to_str().unwrap().to_owned()),
                want["headers"]
                    .get(header)
                    .map(|v| v.as_str().unwrap().to_owned()),
                "{name}: {header}"
            );
        }
        let body = common::text(r).await;
        let got = match step.get("metrics").and_then(toml::Value::as_array) {
            Some(prefixes) => {
                let prefixes: Vec<String> = prefixes
                    .iter()
                    .map(|p| p.as_str().unwrap().to_owned())
                    .collect();
                summarise(&body, &prefixes)
            }
            None => json!({"text": body}),
        };
        assert_eq!(got, want["body"], "{name}: body");
    }
}

// req: API-009 (`pretty` indents the JSON form; plan Q110)
#[tokio::test]
async fn pretty_metrics_are_indented() {
    let body = common::text(common::get(api(), "/v1/metrics?pretty").await).await;
    assert!(body.starts_with("{\n    \"Counters\": []"), "{body}");
}

// req: API-009 (an API without a leader reports no leader gauges; the job
// status gauges and the peers stay; plan Q107, provisional)
#[tokio::test]
async fn a_leaderless_api_reports_no_leader_gauges() {
    let store = ronin_state::StateStore::new();
    let v = common::json_of(common::get(common::api(&store), "/v1/metrics").await).await;
    let names: Vec<&str> = v["Gauges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g["Name"].as_str().unwrap())
        .collect();
    assert!(
        !names.iter().any(|n| n.contains(".broker.")
            || n.contains(".blocked_evals.")
            || n.contains("plan.queue")),
        "{names:?}"
    );
    assert!(names.contains(&"nomad.nomad.job_status.running"));
    assert!(names.contains(&"nomad.raft.peers"));
}

// req: API-009 (`/v1/metrics` never blocks: `index` and `wait` are ignored,
// so a long wait answers at once; plan Q110, H17 review)
#[tokio::test]
async fn metrics_ignore_a_blocking_wait() {
    let response = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        common::get(api(), "/v1/metrics?index=1000&wait=5s"),
    )
    .await
    .expect("the metrics route does not block");
    assert_eq!(response.status(), 200);
    assert!(response.headers().get("x-nomad-index").is_none());
}
