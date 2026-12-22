//! Regions and agent routes (API-009; recorded scenarios `operator.toml`
//! and `agent.toml`; jobs HTTP API plan H15, Q97, Q98). `agent.toml` is
//! compared by shape: keys, and the values Q98 names.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use std::collections::BTreeSet;

use axum::http::StatusCode;
use common::{SOME_ADDR, get, json_of, recorded};
use ronin_state::StateStore;
use serde_json::{Value, json};

fn keys(v: &Value) -> BTreeSet<String> {
    v.as_object().unwrap().keys().cloned().collect()
}

async fn body_of(uri: &str) -> Value {
    let r = get(common::api(&StateStore::new()), uri).await;
    assert_eq!(r.status(), StatusCode::OK, "{uri}");
    assert_eq!(r.headers().get("x-nomad-index"), None, "{uri}");
    assert_eq!(r.headers()["content-type"], "application/json", "{uri}");
    json_of(r).await
}

// req: API-009 (`/v1/regions` as recorded; plan Q97)
#[tokio::test]
async fn regions_as_recorded() {
    assert_eq!(
        body_of("/v1/regions").await,
        recorded("operator", "regions")["body"]
    );
}

// req: API-009 (health without a client: the server part only; plan Q97)
#[tokio::test]
async fn health_without_a_client() {
    let ok = json!({"server": {"message": "ok", "ok": true}});
    assert_eq!(body_of("/v1/agent/health").await, ok);
    assert_eq!(body_of("/v1/agent/health?type=server").await, ok);
    assert_eq!(
        body_of("/v1/agent/health?type=server").await,
        recorded("agent", "health-server")["body"]
    );
    assert_eq!(body_of("/v1/agent/health?type=client").await, json!({}));
    assert_eq!(
        body_of("/v1/agent/health?type=x").await,
        recorded("agent", "health-other")["body"]
    );
}

// req: API-009 (`agent/servers` answers the peers; plan Q97)
#[tokio::test]
async fn servers_as_peers() {
    assert_eq!(body_of("/v1/agent/servers").await, json!([SOME_ADDR]));
}

// req: API-009 (members in the recorded shape, with the Q98 values)
#[tokio::test]
async fn members_have_the_recorded_shape() {
    let got = body_of("/v1/agent/members").await;
    let want = &recorded("agent", "members")["body"];
    assert_eq!(keys(&got), keys(want));
    let (m, w) = (&got["Members"][0], &want["Members"][0]);
    assert_eq!(keys(m), keys(w));
    assert_eq!(keys(&m["Tags"]), keys(&w["Tags"]));
    for k in [
        "DelegateCur",
        "DelegateMax",
        "DelegateMin",
        "Port",
        "ProtocolCur",
        "ProtocolMax",
        "ProtocolMin",
        "Status",
    ] {
        assert_eq!(m[k], w[k], "{k}");
    }
    for k in [
        "build",
        "bootstrap",
        "expect",
        "port",
        "raft_vsn",
        "role",
        "vsn",
        "region",
        "dc",
    ] {
        assert_eq!(m["Tags"][k], w["Tags"][k], "Tags.{k}");
    }
    let api = common::api(&StateStore::new());
    assert_eq!(m["Name"], format!("{}.global", api.agent.node_name));
    assert_eq!(got["ServerName"], api.agent.node_name);
    assert_eq!(m["Tags"]["id"], api.agent.agent_id);
    assert_eq!(got["Members"].as_array().unwrap().len(), 1);
}

// req: API-009 (self in the recorded shape: member, stats without client
// and serf, the config keys and versions Q98 names; OQ-03)
#[tokio::test]
async fn agent_self_has_the_recorded_shape() {
    let got = body_of("/v1/agent/self").await;
    let want = &recorded("agent", "self")["body"];
    assert_eq!(keys(&got), keys(want));
    assert_eq!(keys(&got["member"]), keys(&want["member"]));
    let stats = keys(&got["stats"]);
    assert_eq!(
        stats,
        BTreeSet::from(["nomad".to_owned(), "raft".to_owned(), "runtime".to_owned()])
    );
    for part in ["nomad", "raft", "runtime"] {
        assert_eq!(
            keys(&got["stats"][part]),
            keys(&want["stats"][part]),
            "stats.{part}"
        );
        assert!(
            got["stats"][part]
                .as_object()
                .unwrap()
                .values()
                .all(Value::is_string),
            "stats.{part}"
        );
    }
    assert_eq!(got["stats"]["nomad"]["leader"], "true");
    assert_eq!(got["stats"]["raft"]["state"], "Leader");
    assert_eq!(got["stats"]["raft"]["logstore_backend"], "ronin-memory");
    // Go's architecture names (GOARCH).
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    };
    assert_eq!(got["stats"]["runtime"]["arch"], arch);
    let config = &got["config"];
    assert_eq!(
        keys(config),
        BTreeSet::from(
            [
                "ACL",
                "Client",
                "Datacenter",
                "DevMode",
                "NodeName",
                "Region",
                "RoninVersion",
                "Server",
                "Version"
            ]
            .map(str::to_owned)
        )
    );
    assert_eq!(keys(&config["Version"]), keys(&want["config"]["Version"]));
    assert_eq!(config["Version"]["Version"], "2.0.7");
    assert_eq!(config["RoninVersion"], env!("CARGO_PKG_VERSION"));
    assert_eq!(config["ACL"], json!({"Enabled": false}));
    assert_eq!(config["Server"], json!({"Enabled": true}));
    assert_eq!(config["Client"], json!({"Enabled": false}));
}

/// A pool of fixed members.
#[derive(Debug)]
struct Pool(Vec<ronin_http::GossipMember>);

impl ronin_http::Membership for Pool {
    fn members(&self) -> Vec<ronin_http::GossipMember> {
        self.0.clone()
    }

    fn join(
        &self,
        _: Vec<String>,
    ) -> ronin_server::worker::BoxFuture<'static, Result<usize, String>> {
        Box::pin(std::future::ready(Ok(0)))
    }

    fn force_leave(
        &self,
        _: String,
        _: bool,
    ) -> ronin_server::worker::BoxFuture<'static, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

// req: WIRE-003, API-009 (members lists the pool; self is this agent's
// member of it)
#[tokio::test]
async fn members_list_the_pool() {
    let api = common::api(&StateStore::new());
    let me = ronin_http::SelfOnly::new(&api.agent, "global").0;
    let other = ronin_http::GossipMember {
        name: "other.eu".into(),
        addr: "192.0.2.7".parse().unwrap(),
        port: 7000,
        tags: [("role".to_owned(), "nomad".to_owned())].into(),
        status: "left".into(),
    };
    let api = ronin_http::Api {
        membership: std::sync::Arc::new(Pool(vec![other, me])),
        ..api
    };
    let got = json_of(get(api.clone(), "/v1/agent/members").await).await;
    let members = got["Members"].as_array().unwrap();
    assert_eq!(members.len(), 2);
    let m = &members[0];
    assert_eq!(
        (&m["Name"], &m["Addr"], &m["Port"], &m["Status"]),
        (
            &json!("other.eu"),
            &json!("192.0.2.7"),
            &json!(7000),
            &json!("left")
        )
    );
    assert_eq!(m["Tags"], json!({"role": "nomad"}));
    assert_eq!(m["ProtocolCur"], 2);
    let me = json_of(get(api, "/v1/agent/self").await).await;
    assert_eq!(me["member"], members[1]);
}

// req: API-009 (an agent without a pool lists itself and joins nobody)
#[tokio::test]
async fn self_only_joins_nobody() {
    use ronin_http::Membership as _;
    let api = common::api(&StateStore::new());
    let only = ronin_http::SelfOnly::new(&api.agent, "global");
    assert_eq!(only.members().len(), 1);
    assert!(only.join(vec!["127.0.0.1:1".into()]).await.is_err());
    assert!(only.force_leave("x".into(), false).await.is_err());
}

/// A pool that answers `join` with `joined` and records every call.
#[derive(Debug, Default)]
struct Calls {
    joined: Option<Result<usize, String>>,
    left: Option<Result<(), String>>,
    seen: std::sync::Mutex<Vec<String>>,
}

impl ronin_http::Membership for Calls {
    fn members(&self) -> Vec<ronin_http::GossipMember> {
        Vec::new()
    }

    fn join(
        &self,
        addrs: Vec<String>,
    ) -> ronin_server::worker::BoxFuture<'static, Result<usize, String>> {
        self.seen.lock().unwrap().push(format!("join {addrs:?}"));
        Box::pin(std::future::ready(self.joined.clone().unwrap_or(Ok(0))))
    }

    fn force_leave(
        &self,
        node: String,
        prune: bool,
    ) -> ronin_server::worker::BoxFuture<'static, Result<(), String>> {
        self.seen
            .lock()
            .unwrap()
            .push(format!("force-leave {node} {prune}"));
        Box::pin(std::future::ready(self.left.clone().unwrap_or(Ok(()))))
    }
}

fn with(calls: &std::sync::Arc<Calls>) -> ronin_http::Api {
    ronin_http::Api {
        membership: calls.clone(),
        ..common::api(&StateStore::new())
    }
}

// req: WIRE-003, API-009 (join: every `address` goes to the pool; the
// answer has the recorded shape, an error with no member joined)
#[tokio::test]
async fn join_answers_in_the_recorded_shape() {
    let failed = "1 error occurred:\n\t* failed to join 127.0.0.1:1: refused\n\n";
    let calls = std::sync::Arc::new(Calls {
        joined: Some(Err(failed.into())),
        ..Calls::default()
    });
    let r = common::send_raw(
        with(&calls),
        "PUT",
        "/v1/agent/join?address=127.0.0.1:1",
        b"",
    )
    .await;
    common::matches_recording_except(r, "agent", "join-nowhere", |v| {
        v["error"] = json!("error");
    })
    .await;
    let r = common::send_raw(
        with(&calls),
        "PUT",
        "/v1/agent/join?address=127.0.0.1:1",
        b"",
    )
    .await;
    assert_eq!(json_of(r).await["error"], failed);
    let calls = std::sync::Arc::new(Calls {
        joined: Some(Ok(2)),
        ..Calls::default()
    });
    let r = common::send_raw(
        with(&calls),
        "POST",
        "/v1/agent/join?address=a:1&address=b",
        b"",
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        json_of(r).await,
        json!({"error": "", "num_joined": 2, "warning": ""})
    );
    assert_eq!(*calls.seen.lock().unwrap(), [r#"join ["a:1", "b"]"#]);
    common::matches_recording(
        common::send_raw(with(&calls), "GET", "/v1/agent/join", b"").await,
        "agent",
        "join-get",
    )
    .await;
}

// req: WIRE-003, API-009 (force-leave: the node and prune go to the pool;
// 200 without a body, the recorded 400 without a node, a refusal as 500)
#[tokio::test]
async fn force_leave_answers_as_recorded() {
    let calls = std::sync::Arc::new(Calls::default());
    let r = common::send_raw(with(&calls), "PUT", "/v1/agent/force-leave?node=nope", b"").await;
    assert_eq!(
        u64::from(r.status().as_u16()),
        recorded("agent", "force-leave-unknown")["status"]
            .as_u64()
            .unwrap()
    );
    assert_eq!(r.headers().get("content-type"), None);
    assert_eq!(common::text(r).await, "");
    let r = common::send_raw(
        with(&calls),
        "POST",
        "/v1/agent/force-leave?node=x&prune=1",
        b"",
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    for uri in ["/v1/agent/force-leave", "/v1/agent/force-leave?node="] {
        common::matches_recording(
            common::send_raw(with(&calls), "PUT", uri, b"").await,
            "agent",
            "force-leave-no-node",
        )
        .await;
    }
    assert_eq!(
        *calls.seen.lock().unwrap(),
        ["force-leave nope false", "force-leave x true"]
    );
    let refused = std::sync::Arc::new(Calls {
        left: Some(Err("no way".into())),
        ..Calls::default()
    });
    let r = common::send_raw(with(&refused), "PUT", "/v1/agent/force-leave?node=x", b"").await;
    assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(common::text(r).await, "no way");
}
