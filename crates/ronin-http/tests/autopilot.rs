//! The autopilot configuration routes (recorded scenario `raft.toml`; jobs
//! HTTP API plan H16, Q104).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use common::{concrete, get, text};
use serde_json::Value;

const SCENARIO: &str = "raft";
const CONFIG: &str = "/v1/operator/autopilot/configuration";

/// `v` with each `<index:N>` replaced by `ranks[N - 1]`: the recording
/// numbers indexes by rank, and a cas mismatch takes an index no read
/// shows.
fn with_ranks(v: &Value, ranks: &[u64]) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, x)| (k.clone(), with_ranks(x, ranks)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(|x| with_ranks(x, ranks)).collect()),
        Value::String(s) if s.starts_with("<index:") => {
            Value::from(ranks[usize::try_from(common::index_of(s)).unwrap() - 1])
        }
        other => other.clone(),
    }
}

/// Asserts that `r` answers as the recorded `step`: status, the headers
/// the scenario keeps (absent where the recording has none), and the body.
async fn as_recorded(r: Response, step: &str, ranks: &[u64]) {
    let want = common::recorded(SCENARIO, step);
    let status = u64::from(r.status().as_u16());
    let got_headers: Vec<Option<String>> = ["content-type", "x-nomad-index", "x-nomad-knownleader"]
        .iter()
        .map(|name| {
            r.headers()
                .get(*name)
                .map(|v| v.to_str().unwrap().to_owned())
        })
        .collect();
    let body = text(r).await;
    assert_eq!(
        status,
        want["status"].as_u64().unwrap(),
        "{step}: status ({body})"
    );
    let headers = want["headers"].as_object().unwrap();
    for (name, got) in ["content-type", "x-nomad-index", "x-nomad-knownleader"]
        .iter()
        .zip(got_headers)
    {
        let expected = headers.get(*name).map(|v| v.as_str().unwrap().to_owned());
        assert_eq!(got, expected, "{step}: header {name}");
    }
    let want_body = concrete(&with_ranks(&want["body"], ranks));
    let got: Value = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&body).unwrap_or_else(|_| serde_json::json!({ "text": body }))
    };
    assert_eq!(got, want_body, "{step}: body");
}

/// The request body `step` has in `fixtures/api/scenarios/raft.toml`.
fn scenario_body(step: &str) -> String {
    let text = std::fs::read_to_string(format!(
        "{}/../../fixtures/api/scenarios/{SCENARIO}.toml",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let scenario: toml::Value = toml::from_str(&text).unwrap();
    scenario["step"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some(step))
        .and_then(|s| s.get("body"))
        .and_then(toml::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// Sends the recorded request of each of `steps` through `api` (`${…}`
/// filled from `vars`) and asserts each answer as recorded.
async fn replay(api: &ronin_http::Api, steps: &[&str], vars: &[(&str, String)], ranks: &[u64]) {
    let all = common::recording(SCENARIO);
    for step in steps {
        let s = all["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == *step)
            .unwrap_or_else(|| panic!("no step {step}"));
        let mut path = s["request"]["path"].as_str().unwrap().to_owned();
        for (name, value) in vars {
            path = path.replace(&format!("${{{name}}}"), value);
        }
        // The scenario's own body: the recording's is parsed JSON, which
        // loses `null` and numbers beyond u64.
        let body = scenario_body(step);
        let method = s["request"]["method"].as_str().unwrap();
        let r = common::send_raw(api.clone(), method, &path, body.as_bytes()).await;
        as_recorded(r, step, ranks).await;
    }
}

// req: API-009 (writes as recorded: a PUT replaces the whole
// configuration, the bare true/false answer without an index header, a
// cas mismatch changes nothing at a new index, durations as Go writes
// them, null and case-folded fields, every recorded body error and the
// refused methods; plan Q104)
#[tokio::test]
async fn autopilot_writes_match_the_recording() {
    let (api, _log) = common::writable_api_with_pools();
    // Index ranks of the recording: 1 the bootstrap, 2 the first PUT,
    // (3 the cas mismatch, unseen), then one per accepted write.
    let ranks = [1, 2, 4, 5, 6, 7, 8, 9];
    replay(
        &api,
        &[
            "autopilot-fresh",
            "autopilot-put",
            "autopilot-after-put",
            "autopilot-cas-mismatch",
            "autopilot-cas-abc",
            "autopilot-after-mismatch",
        ],
        &[],
        &ranks,
    )
    .await;
    replay(
        &api,
        &[
            "autopilot-cas-match",
            "autopilot-after-match",
            "autopilot-durations",
            "autopilot-after-durations",
            "autopilot-fractional-duration",
            "autopilot-after-fractional",
            "autopilot-case-and-unknown",
            "autopilot-after-case",
            "autopilot-nulls",
            "autopilot-after-nulls",
            "autopilot-empty",
            "autopilot-not-json",
            "autopilot-null-body",
            "autopilot-array",
            "autopilot-number-duration",
            "autopilot-object-duration",
            "autopilot-bad-duration",
            "autopilot-unitless-duration",
            "autopilot-negative-uint64",
            "autopilot-bool-uint64",
            "autopilot-fraction-uint",
            "autopilot-huge-uint",
            "autopilot-string-bool",
            "autopilot-post",
            "autopilot-delete",
            "autopilot-final",
        ],
        &[("modify2", "2".to_owned())],
        &ranks,
    )
    .await;
}

/// Bodies of an autopilot write and the 400 text each gets.
const BODY_ERRORS: [(&str, &str); 5] = [
    (
        r#"{"MaxTrailingLogs": true}"#,
        "json: cannot unmarshal bool into Go struct field .MaxTrailingLogs of type uint64",
    ),
    (
        r#"{"ServerStabilizationTime": {}}"#,
        "json: cannot unmarshal object into Go struct field .ServerStabilizationTime of type string",
    ),
    (
        r#"{"minquorum": -2}"#,
        "json: cannot unmarshal number -2 into Go struct field .minquorum of type uint",
    ),
    (
        r#"{"MinQuorum": 18446744073709551616}"#,
        "json: cannot unmarshal number 18446744073709551616 into Go struct field .MinQuorum of type uint",
    ),
    (
        r#"{"LastContactThreshold": "5x"}"#,
        r#"time: unknown unit "x" in duration "5x""#,
    ),
];

// req: API-003 (body errors in the Go decoder's words behind the lead
// `Error parsing autopilot config: `, the field named as the body spells
// it; all observed with `curl` against 2.0.7 on 2026-12-16; plan Q104)
#[tokio::test]
async fn autopilot_body_errors_in_go_words() {
    let (api, _log) = common::writable_api_with_pools();
    for (body, want) in BODY_ERRORS {
        let r = common::send_raw(api.clone(), "PUT", CONFIG, body.as_bytes()).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            text(r).await,
            format!("Error parsing autopilot config: {want}"),
            "{body}"
        );
    }
    // Nothing was written.
    let read = common::json_of(get(api.clone(), CONFIG).await).await;
    assert_eq!(read["ModifyIndex"], 1);
    // An empty duration is zero (observed).
    let r = common::send_raw(
        api.clone(),
        "PUT",
        CONFIG,
        br#"{"LastContactThreshold": "", "ServerStabilizationTime": "1s"}"#,
    )
    .await;
    assert_eq!(text(r).await, "true");
    let read = common::json_of(get(api, CONFIG).await).await;
    assert_eq!(read["LastContactThreshold"], "0s");
    assert_eq!(read["ServerStabilizationTime"], "1s");
}

// req: API-009 (the read does not block: `index` and `wait` are ignored,
// as recorded `autopilot-blocking`; plan Q104)
#[tokio::test]
async fn autopilot_reads_do_not_block() {
    let (api, _log) = common::writable_api_with_pools();
    let r = tokio::time::timeout(
        Duration::from_secs(2),
        get(api, &format!("{CONFIG}?index=1000&wait=5m")),
    )
    .await
    .expect("answers at once");
    as_recorded(r, "autopilot-blocking", &[1]).await;
}

// req: API-009 (a store that never bootstrapped has no configuration:
// 404, provisional as Q94's)
#[tokio::test]
async fn no_autopilot_config_is_not_found() {
    let r = get(common::api(&ronin_state::StateStore::new()), CONFIG).await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(text(r).await, "autopilot config not found");
}

// req: API-009 (a null number is zero; a write the log refuses is the
// refusal, nothing stored; plan Q104)
#[tokio::test]
async fn null_numbers_and_refused_writes() {
    let (api, _log) = common::writable_api_with_pools();
    let r = common::send_raw(
        api.clone(),
        "PUT",
        CONFIG,
        br#"{"MaxTrailingLogs": null, "MinQuorum": 3}"#,
    )
    .await;
    assert_eq!(text(r).await, "true");
    let read = common::json_of(get(api, CONFIG).await).await;
    assert_eq!(
        (read["MaxTrailingLogs"].clone(), read["MinQuorum"].clone()),
        (0.into(), 3.into())
    );
    // A read-only log refuses every write.
    let mut store = ronin_state::StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let r = common::send_raw(common::api(&store), "PUT", CONFIG, b"{}").await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

// req: API-003 (H16 review minor: a `null` has no effect on a field Go
// decodes into a value, so a duplicate key followed by `null` keeps the
// first value; later duplicates win otherwise (public Go docs,
// https://pkg.go.dev/encoding/json#Unmarshal); plan Q104)
#[tokio::test]
async fn duplicate_keys_and_null_follow_go() {
    let (api, _log) = common::writable_api_with_pools();
    let r = common::send_raw(
        api.clone(),
        "PUT",
        CONFIG,
        br#"{"MaxTrailingLogs": 5, "MaxTrailingLogs": null, "MinQuorum": 1, "minquorum": 2,
            "LastContactThreshold": "3s", "LastContactThreshold": null,
            "CleanupDeadServers": true, "CleanupDeadServers": null}"#,
    )
    .await;
    assert_eq!(text(r).await, "true");
    let read = common::json_of(get(api, CONFIG).await).await;
    assert_eq!(read["MaxTrailingLogs"], 5);
    assert_eq!(read["MinQuorum"], 2);
    assert_eq!(read["LastContactThreshold"], "3s");
    assert_eq!(read["CleanupDeadServers"], true);
}

// req: API-009, RFT-005 (a cluster without a voter is unhealthy and
// tolerates no failure; one healthy voter is healthy and tolerates none,
// three tolerate one; an unhealthy voter makes the cluster unhealthy and
// counts for nothing, an unhealthy non-voter changes nothing; plan Q105,
// Q107, raft operations plan Q11)
#[test]
fn health_counts_voters() {
    let server = |voter, healthy| ronin_http::RaftServer {
        voter,
        healthy,
        ..ronin_http::RaftServer::default()
    };
    let health = ronin_http::autopilot::health_of;
    assert_eq!(health(&[]), (false, 0));
    assert_eq!(health(&[server(false, true)]), (false, 0));
    assert_eq!(health(&[server(true, true)]), (true, 0));
    let three = [server(true, true), server(true, true), server(true, true)];
    assert_eq!(health(&three), (true, 1));
    let one_down = [server(true, true), server(true, true), server(true, false)];
    assert_eq!(health(&one_down), (false, 0));
    let two_down = [server(true, true), server(true, false), server(true, false)];
    assert_eq!(health(&two_down), (false, 0));
    let five = [true, true, true, true, false].map(|h| server(true, h));
    assert_eq!(health(&five), (false, 1));
    let learner_down = [server(true, true), server(false, false)];
    assert_eq!(health(&learner_down), (true, 0));
}

// req: RFT-005 (a server is healthy while it is alive in gossip, in
// contact within LastContactThreshold, at the leader's term and within
// MaxTrailingLogs of its last index, the leader whatever the threshold;
// raft operations plan Q11)
#[test]
fn a_server_is_healthy_within_every_limit() {
    use ronin_http::autopilot::healthy;
    let cfg = ronin_structs::autopilot::AutopilotConfig::default();
    let ok = ronin_http::RaftServer {
        last_contact: Some(Duration::from_millis(199)),
        term: 3,
        last_index: 750,
        ..ronin_http::RaftServer::default()
    };
    let leader = (3, 1000);
    assert!(healthy(&ok, leader, &cfg));
    let unhealthy = [
        ronin_http::RaftServer {
            serf_status: "failed".into(),
            ..ok.clone()
        },
        ronin_http::RaftServer {
            last_contact: None,
            ..ok.clone()
        },
        ronin_http::RaftServer {
            last_contact: Some(Duration::from_millis(200)),
            ..ok.clone()
        },
        ronin_http::RaftServer {
            term: 2,
            ..ok.clone()
        },
        ronin_http::RaftServer {
            last_index: 749,
            ..ok.clone()
        },
    ];
    for s in unhealthy {
        assert!(!healthy(&s, leader, &cfg), "{s:?}");
    }
    // Ahead of the leader's index counts as caught up.
    let ahead = ronin_http::RaftServer {
        last_index: 1001,
        ..ok
    };
    assert!(healthy(&ahead, leader, &cfg));
    // At a zero threshold only the leader is in contact (recorded
    // `autopilot-health` after `autopilot-final`).
    let zero = ronin_structs::autopilot::AutopilotConfig {
        last_contact_threshold: 0,
        ..cfg
    };
    let me = ronin_http::RaftServer {
        last_contact: Some(Duration::ZERO),
        ..ahead
    };
    assert!(!healthy(&me, leader, &zero));
    let me = ronin_http::RaftServer { leader: true, ..me };
    assert!(healthy(&me, leader, &zero));
}

// req: RFT-005 (each row reports its own gossip status, health, last index
// and term, its last contact as a Go duration, a server never in contact as
// Go's longest; top-level Healthy and FailureTolerance follow the voters;
// raft operations plan Q10, Q11)
#[tokio::test]
async fn health_reports_each_servers_contact() {
    let row = |id: &str, healthy| ronin_http::RaftServer {
        id: id.into(),
        voter: true,
        healthy,
        ..ronin_http::RaftServer::default()
    };
    let servers = vec![
        ronin_http::RaftServer {
            leader: true,
            last_index: 9,
            term: 4,
            ..row("a", true)
        },
        ronin_http::RaftServer {
            last_contact: Some(Duration::from_micros(12_500)),
            ..row("b", true)
        },
        ronin_http::RaftServer {
            serf_status: "failed".into(),
            last_contact: None,
            ..row("c", false)
        },
    ];
    let api = ronin_http::Api {
        cluster: std::sync::Arc::new(ronin_http::StaticCluster {
            servers,
            ..ronin_http::StaticCluster::default()
        }),
        ..common::api(&ronin_state::StateStore::new())
    };
    let v = common::json_of(get(api, "/v1/operator/autopilot/health").await).await;
    assert_eq!(v["Healthy"], false);
    assert_eq!(v["FailureTolerance"], 0);
    assert_eq!(v["Leader"], "a");
    let rows = v["Servers"].as_array().unwrap();
    let field = |key: &str| rows.iter().map(|r| r[key].clone()).collect::<Vec<_>>();
    assert_eq!(
        field("LastContact"),
        ["0s", "12.5ms", "2562047h47m16.854775807s"]
    );
    assert_eq!(field("SerfStatus"), ["alive", "alive", "failed"]);
    assert_eq!(field("Healthy"), [true, true, false]);
    assert_eq!(field("LastIndex"), [9, 0, 0]);
    assert_eq!(field("LastTerm"), [4, 0, 0]);
}
