//! Servers form one Raft group through the gossip pool (RFT-004, WIRE-005;
//! raft cluster plan Q9, Q10, Q12).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_raft::openraft::BasicNode;
use kiyome_rpc::{CallError, Pool, PoolConfig, Preamble, TokioNet};
use ronin::agent::{Agent, Ports};
use ronin::cluster::{Reconcile, bootstrapper, candidates, foreign, formed_group, plan_reconcile};
use ronin_cli::AgentArgs;
use ronin_gossip::{GossipConfig, MemberStatus, SerfMember, ServerPool, ServerTags, raft_id};
use ronin_rpc::{HttpRequest, HttpResponse, METHOD_HTTP, SESSION_BYTE};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn rng() -> Arc<dyn kiyome_core::Rng> {
    Arc::new(kiyome_core::SystemRng::with_seed(1))
}

fn env() -> kiyome_core::Env {
    kiyome_core::Env::new(
        Arc::new(kiyome_core::SystemClock::new()),
        rng(),
        Arc::new(kiyome_core::RandomIdGen),
    )
}

/// Server tags for agent `id` in `region` with RPC port `port`.
fn tags(id: Uuid, region: &str, ronin: Option<u32>, port: u16) -> ServerTags {
    ServerTags {
        region: region.into(),
        dc: "dc1".into(),
        build: "2.0.7".into(),
        revision: None,
        id: id.to_string(),
        rpc_addr: "127.0.0.1".parse().unwrap(),
        port,
        expect: 3,
        bootstrap: false,
        ronin,
        raft: false,
    }
}

/// A raw server pool on loopback gossiping `tags`, without the agent.
async fn raw_pool(name: &str, tags: ServerTags) -> ServerPool {
    let (pool, _events) = ServerPool::start(
        GossipConfig {
            name: name.into(),
            bind: "127.0.0.1:0".parse().unwrap(),
            advertise: None,
            tags,
            key: None,
        },
        env(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    pool
}

/// A member of a real pool: kiyome builds members only itself, so the
/// pure functions' inputs are copies of one with other fields.
async fn template() -> SerfMember {
    let pool = raw_pool("t.global", tags(Uuid::new_v4(), "global", None, 1)).await;
    let member = pool.members().remove(0);
    pool.shutdown().await;
    member
}

fn server(
    template: &SerfMember,
    name: &str,
    status: MemberStatus,
    tags: ServerTags,
) -> (SerfMember, ServerTags) {
    let mut m = template.clone();
    m.name = name.into();
    m.status = status;
    m.tags = tags.to_map();
    (m, tags)
}

/// A UUID whose Raft ID is `n`.
fn uuid(n: u64) -> Uuid {
    Uuid::from_u64_pair(n, 7)
}

fn node(port: u16) -> BasicNode {
    BasicNode::new(format!("127.0.0.1:{port}"))
}

// req: RFT-004, WIRE-005 (a candidate is an alive ronin server of our
// region, sorted by Raft ID, at its gossiped RPC address)
#[tokio::test]
async fn candidates_are_alive_ronin_servers_of_the_region() {
    let t = template().await;
    let alive = MemberStatus::Alive;
    let servers = [
        server(&t, "a", alive, tags(uuid(5), "global", Some(1), 5)),
        server(&t, "other", alive, tags(uuid(1), "eu", Some(1), 1)),
        server(&t, "nomad", alive, tags(uuid(2), "global", None, 2)),
        server(
            &t,
            "left",
            MemberStatus::Left,
            tags(uuid(3), "global", Some(1), 3),
        ),
        server(
            &t,
            "failed",
            MemberStatus::Failed,
            tags(uuid(4), "global", Some(1), 4),
        ),
        server(
            &t,
            "leaving",
            MemberStatus::Leaving,
            tags(uuid(6), "global", Some(1), 6),
        ),
        server(&t, "b", alive, tags(uuid(0), "global", Some(1), 9)),
    ];
    assert_eq!(candidates(&servers, "global"), [(0, node(9)), (5, node(5))]);
    assert_eq!(raft_id(&uuid(5)), 5);
    let mut bad = servers[0].clone();
    bad.1.id = "not-a-uuid".into();
    assert_eq!(candidates(&[bad], "global"), []);
    assert_eq!(candidates(&servers, "eu"), [(1, node(1))]);
}

// req: WIRE-005 (a same-region server without the marker is named for the
// warning; one of another region is not)
#[tokio::test]
async fn foreign_servers_are_named() {
    let t = template().await;
    let alive = MemberStatus::Alive;
    let servers = [
        server(&t, "a", alive, tags(uuid(5), "global", Some(1), 5)),
        server(&t, "nomad.global", alive, tags(uuid(2), "global", None, 2)),
        server(&t, "nomad.eu", alive, tags(uuid(1), "eu", None, 1)),
    ];
    assert_eq!(foreign(&servers, "global"), ["nomad.global"]);
}

// req: RFT-004 (only the lowest of at least `expect` candidates bootstraps,
// with all of them)
#[test]
fn only_the_lowest_bootstraps_once_enough_are_there() {
    let three = [(1, node(1)), (4, node(4)), (9, node(9))];
    assert_eq!(bootstrapper(&three, 1, 4, false), None);
    assert_eq!(bootstrapper(&three, 4, 3, false), None);
    assert_eq!(
        bootstrapper(&three[1..], 1, 2, false),
        None,
        "not a candidate"
    );
    let all: BTreeMap<u64, BasicNode> = three.iter().cloned().collect();
    assert_eq!(bootstrapper(&three, 1, 3, false), Some(all.clone()));
    assert_eq!(bootstrapper(&three, 1, 2, false), Some(all));
    assert_eq!(bootstrapper(&[], 1, 0, false), None);
    assert_eq!(bootstrapper(&three, 1, 3, true), None, "a group formed");
}

// req: RFT-004 (a group has formed once an alive ronin server of our region
// gossips that its Raft is initialized)
#[tokio::test]
async fn a_formed_group_is_seen_in_the_tags() {
    let t = template().await;
    let alive = MemberStatus::Alive;
    let raft = |region: &str, ronin| ServerTags {
        raft: true,
        ..tags(uuid(3), region, ronin, 3)
    };
    let fresh = server(&t, "a", alive, tags(uuid(5), "global", Some(1), 5));
    assert!(!formed_group(std::slice::from_ref(&fresh), "global"));
    for (other, formed) in [
        (server(&t, "b", alive, raft("global", Some(1))), true),
        (server(&t, "b", alive, raft("eu", Some(1))), false),
        (
            server(&t, "b", MemberStatus::Left, raft("global", Some(1))),
            false,
        ),
        (server(&t, "b", alive, raft("global", None)), false),
    ] {
        assert_eq!(formed_group(&[fresh.clone(), other], "global"), formed);
    }
}

// req: RFT-004 (the leader adds a candidate that is no member as a learner,
// promotes a learner once it caught up, never adds one twice, and removes
// members that left, never itself)
#[test]
fn reconcile_adds_promotes_and_removes() {
    let nodes = BTreeMap::from([
        (1, node(1)),
        (2, node(2)),
        (3, node(3)),
        (4, node(4)),
        (5, node(5)),
    ]);
    let voters = BTreeSet::from([1, 2, 3]);
    let cands = [
        (1, node(1)),
        (3, node(3)),
        (4, node(4)),
        (5, node(5)),
        (6, node(6)),
    ];
    assert_eq!(
        plan_reconcile(&nodes, &voters, &BTreeSet::from([5]), &cands, &[2, 1, 9], 1),
        Reconcile {
            add: vec![(6, node(6))],
            promote: vec![5],
            remove: vec![2],
        }
    );
    // A learner that has not caught up is left alone: neither re-added nor
    // promoted.
    assert_eq!(
        plan_reconcile(&nodes, &voters, &BTreeSet::new(), &cands[..4], &[], 1),
        Reconcile::default()
    );
    // A caught-up voter is not promoted again.
    assert_eq!(
        plan_reconcile(&nodes, &voters, &BTreeSet::from([3]), &cands[..2], &[], 1),
        Reconcile::default()
    );
}

// req: RFT-004 (a server that left under one name and is alive under
// another, with the same agent ID, stays a voter)
#[test]
fn an_id_alive_under_another_name_is_not_removed() {
    let nodes = BTreeMap::from([(1, node(1)), (2, node(2)), (3, node(3))]);
    let voters = BTreeSet::from([1, 2, 3]);
    let cands = [(1, node(1)), (2, node(2)), (3, node(3))];
    assert_eq!(
        plan_reconcile(&nodes, &voters, &BTreeSet::new(), &cands, &[3], 1),
        Reconcile::default()
    );
    assert_eq!(
        plan_reconcile(&nodes, &voters, &BTreeSet::new(), &cands[..2], &[3], 1).remove,
        [3]
    );
}

// --- Three agents on loopback ---

/// The raw HTTP/1.1 response to `method path` with `body`.
async fn request(addr: SocketAddr, method: &str, path: &str, body: &str) -> String {
    request_with(addr, method, path, "", body).await
}

/// [`request`] with the header lines `headers` (each ending in CRLF).
async fn request_with(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &str,
    body: &str,
) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

fn status(response: &str) -> u16 {
    response[9..12].parse().unwrap()
}

async fn json_at(agent: &Agent, path: &str) -> serde_json::Value {
    let r = request(agent.http_addr, "GET", path, "").await;
    serde_json::from_str(r.split_once("\r\n\r\n").unwrap().1).unwrap()
}

/// The recorded register request body for job `id` (scenario `jobs`).
fn register_body(id: &str) -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/recorded/jobs.json"
    );
    let recorded: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    recorded["steps"][0]["request"]["body"]
        .to_string()
        .replace("fixture-jobs", id)
}

/// Server `name` on loopback in `dir`, expecting three, joining `join`.
fn args(name: &str, dir: &std::path::Path, join: Option<SocketAddr>) -> AgentArgs {
    AgentArgs {
        server: true,
        node: Some(name.into()),
        data_dir: Some(dir.to_str().unwrap().into()),
        bootstrap_expect: 3,
        bind: Some("127.0.0.1".into()),
        retry_join: join.iter().map(ToString::to_string).collect(),
        retry_interval: Duration::from_millis(200),
        ..AgentArgs::default()
    }
}

/// Three servers: `a`, then `b` and `c` joining `a`.
async fn three() -> ([tempfile::TempDir; 3], Vec<Agent>) {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&args("a", dirs[0].path(), None), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let join = Some(a.serf_addr());
    let mut agents = vec![a];
    for (n, name) in ["b", "c"].into_iter().enumerate() {
        let dir = dirs[n + 1].path();
        agents.push(
            Agent::start(&args(name, dir, join), Ports::ephemeral(), rng())
                .await
                .unwrap(),
        );
    }
    (dirs, agents)
}

/// What `agent` reports as the leader and its sorted peers.
async fn view(agent: &Agent) -> (String, Vec<String>) {
    let leader = json_at(agent, "/v1/status/leader").await;
    let peers = json_at(agent, "/v1/status/peers").await;
    let mut peers: Vec<String> = peers
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap().to_owned())
        .collect();
    peers.sort();
    (leader.as_str().unwrap().to_owned(), peers)
}

/// Waits up to `secs` until every one of `agents` names one leader among
/// them and lists exactly their RPC addresses as peers; the leader's index.
async fn formed(agents: &[&Agent], secs: u64) -> usize {
    let mut want: Vec<String> = agents.iter().map(|a| a.rpc_addr().to_string()).collect();
    want.sort();
    let found = tokio::time::timeout(Duration::from_secs(secs), async {
        loop {
            let mut views = Vec::new();
            for agent in agents {
                views.push(view(agent).await);
            }
            let leader = &views[0].0;
            let same = views.iter().all(|(l, p)| l == leader && *p == want);
            if let Some(i) = agents
                .iter()
                .position(|a| a.rpc_addr().to_string() == *leader)
                .filter(|_| same)
            {
                return i;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if let Ok(i) = found {
        return i;
    }
    let mut views = Vec::new();
    for agent in agents {
        views.push(view(agent).await);
    }
    panic!("no group of {want:?} within {secs} s: {views:?}");
}

/// Waits up to `secs` until job `id` reads 200 on `agent`, from its local
/// state.
async fn has_job(agent: &Agent, id: &str, secs: u64) {
    let path = format!("/v1/job/{id}?stale");
    tokio::time::timeout(Duration::from_secs(secs), async {
        while status(&request(agent.http_addr, "GET", &path, "").await) != 200 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} has {id} within {secs} s", agent.rpc_addr()));
}

/// Registers job `id` through `leader`, which must take it.
async fn register(leader: &Agent, id: &str) {
    let r = request(leader.http_addr, "PUT", "/v1/jobs", &register_body(id)).await;
    assert_eq!(status(&r), 200, "{r}");
}

async fn stop_all(agents: Vec<Agent>) {
    for agent in agents {
        agent.stop().await.unwrap();
    }
}

// req: RFT-004 (three servers with -bootstrap-expect=3 form one group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_servers_form_one_group() {
    let (_dirs, agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    stop_all(agents).await;
}

// req: RFT-004 (a write on the leader is applied on every server)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_the_leader_is_applied_everywhere() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "everywhere").await;
    for agent in &agents {
        has_job(agent, "everywhere", 5).await;
    }
    stop_all(agents).await;
}

/// The index of one of `agents` that is not `leader`.
fn follower(leader: usize) -> usize {
    usize::from(leader == 0)
}

/// Restarts `agents[i]` from `dir` on its RPC port, joining `join`.
async fn restart(name: &str, dir: &std::path::Path, rpc: u16, join: SocketAddr) -> Agent {
    let ports = Ports {
        rpc,
        ..Ports::ephemeral()
    };
    Agent::start(&args(name, dir, Some(join)), ports, rng())
        .await
        .unwrap()
}

// req: RFT-004 (with one of three servers stopped the leader still commits;
// the stopped one catches up after its restart)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_of_three_servers_keep_committing() {
    let (dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let stopped = agents.remove(f);
    let rpc = stopped.rpc_addr().port();
    stopped.stop().await.unwrap();
    let leader = agents
        .iter()
        .position(|a| a.raft_log().raft().metrics().borrow().state.is_leader())
        .expect("still a leader");
    register(&agents[leader], "two-of-three").await;
    for agent in &agents {
        has_job(agent, "two-of-three", 5).await;
    }
    let name = ["a", "b", "c"][f];
    let back = restart(name, dirs[f].path(), rpc, agents[leader].serf_addr()).await;
    has_job(&back, "two-of-three", 15).await;
    agents.push(back);
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    stop_all(agents).await;
}

// req: RFT-004 (a restarted server with existing state rejoins its group
// and never bootstraps another, even as the lowest Raft ID)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_server_rejoins_without_bootstrapping() {
    let (dirs, mut agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let mut ids = Vec::new();
    for agent in &agents {
        let id = json_at(agent, "/v1/agent/self").await["member"]["Tags"]["id"].clone();
        ids.push(raft_id(&Uuid::parse_str(id.as_str().unwrap()).unwrap()));
    }
    let lowest = (0..3).min_by_key(|&i| ids[i]).unwrap();
    let stopped = agents.remove(lowest);
    let rpc = stopped.rpc_addr().port();
    stopped.stop().await.unwrap();
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "while-down").await;
    let name = ["a", "b", "c"][lowest];
    let back = restart(name, dirs[lowest].path(), rpc, agents[leader].serf_addr()).await;
    agents.push(back);
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    has_job(&agents[2], "while-down", 15).await;
    stop_all(agents).await;
}

// req: WIRE-005 (a same-region server without the ronin marker never
// enters the Raft membership)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_same_region_server_without_the_marker_is_not_added() {
    let (_dirs, agents) = three().await;
    let refs: Vec<&Agent> = agents.iter().collect();
    let leader = formed(&refs, 15).await;
    let nomad = raw_pool("nomad.global", tags(uuid(0), "global", None, 4647)).await;
    nomad
        .join(&[agents[leader].serf_addr().to_string()])
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(&agents[leader], "/v1/agent/members").await;
            let names = v["Members"].as_array().unwrap();
            if names.iter().any(|m| m["Name"] == "nomad.global") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader sees the Nomad server");
    // Three reconcile ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    formed(&refs, 1).await;
    let config = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
    assert_eq!(config["Servers"].as_array().unwrap().len(), 3, "{config}");
    nomad.shutdown().await;
    stop_all(agents).await;
}

// req: RFT-004 (a ronin server whose RPC port does not answer never
// becomes a voter: the leader adds it as a learner once, never promotes it
// and never adds it again, and the group goes on committing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_ronin_server_is_not_made_a_voter() {
    let (_dirs, agents) = three().await;
    let refs: Vec<&Agent> = agents.iter().collect();
    let leader = formed(&refs, 15).await;
    let id = Uuid::new_v4();
    let ghost = ghost(&agents, leader, id).await;
    let learner = serde_json::json!(id.to_string());
    // The learner is not added again: each re-add would write a membership
    // entry and restart every replication stream. Longer than the leader
    // once waited for a learner to catch up (10 s) before trying again.
    let membership = || {
        agents[leader]
            .raft_log()
            .raft()
            .metrics()
            .borrow()
            .membership_config
            .log_id()
            .to_owned()
    };
    let before = membership();
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_eq!(membership(), before, "the membership did not change");
    let config = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
    let ghost_server = config["Servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["ID"] == learner)
        .unwrap()
        .clone();
    assert_eq!(ghost_server["Voter"], false, "{config}");
    formed(&refs, 1).await;
    register(&agents[leader], "still-committing").await;
    ghost.shutdown().await;
    stop_all(agents).await;
}

/// Waits up to 10 s until `agent` lists every one of `names` with the tag
/// `ronin_raft=1`.
async fn announced(agent: &Agent, names: &[&str]) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(agent, "/v1/agent/members").await;
            let marked = v["Members"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["Tags"]["ronin_raft"] == "1")
                .filter_map(|m| m["Name"].as_str())
                .filter(|n| names.contains(n))
                .count();
            if marked == names.len() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the group announces itself in its tags");
}

/// Joins a ronin-tagged member whose RPC port is closed to `agents[leader]`,
/// and waits until the leader adds it as a learner, which never catches up.
async fn ghost(agents: &[Agent], leader: usize, id: Uuid) -> ServerPool {
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let ghost = raw_pool("ghost.global", tags(id, "global", Some(1), closed)).await;
    ghost
        .join(&[agents[leader].serf_addr().to_string()])
        .await
        .unwrap();
    let learner = serde_json::json!(id.to_string());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
            if v["Servers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["ID"] == learner)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader adds it as a learner");
    ghost
}

// req: RFT-004 (a server started later with the same -bootstrap-expect and
// the lowest Raft ID joins the formed group; it never starts a second one)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_server_with_bootstrap_expect_joins_instead_of_bootstrapping() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    announced(&agents[0], &["a.global", "b.global", "c.global"]).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("server")).unwrap();
    let lowest = Uuid::from_u64_pair(1, 1);
    std::fs::write(dir.path().join("server/node-id"), lowest.to_string()).unwrap();
    let late = Agent::start(
        &args("d", dir.path(), Some(agents[leader].serf_addr())),
        Ports::ephemeral(),
        rng(),
    )
    .await
    .unwrap();
    // Its Raft never campaigns: one that initialized a group of its own would.
    let campaigned = campaigns(&late);
    agents.push(late);
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    assert!(!campaigned.is_finished(), "{:?}", campaigned.await);
    campaigned.abort();
    announced(&agents[leader], &["d.global"]).await;
    stop_all(agents).await;
}

/// Starts `campaigned`: completes with the state once `agent`'s Raft is a
/// candidate or leader.
fn campaigns(agent: &Agent) -> tokio::task::JoinHandle<kiyome_raft::openraft::ServerState> {
    use kiyome_raft::openraft::ServerState;
    let mut metrics = agent.raft_log().raft().metrics();
    tokio::spawn(async move {
        loop {
            let state = metrics.borrow_and_update().state;
            if matches!(state, ServerState::Candidate | ServerState::Leader) {
                return state;
            }
            if metrics.changed().await.is_err() {
                return state;
            }
        }
    })
}

// req: RFT-004 (a server with the lowest Raft ID that sees a formed group,
// whose leader has not added it yet, waits instead of bootstrapping)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_seeing_a_formed_group_waits_to_be_added() {
    // A formed group that adds nobody: marked members whose RPC ports are
    // closed.
    let mut group = Vec::new();
    for n in 2..5 {
        let marked = ServerTags {
            raft: true,
            ..tags(Uuid::from_u64_pair(n, 1), "global", Some(1), 1)
        };
        group.push(raw_pool(&format!("g{n}.global"), marked).await);
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("server")).unwrap();
    let lowest = Uuid::from_u64_pair(1, 1);
    std::fs::write(dir.path().join("server/node-id"), lowest.to_string()).unwrap();
    let join = Some(group[0].local_addr());
    for g in &group[1..] {
        g.join(&[group[0].local_addr().to_string()]).await.unwrap();
    }
    let late = Agent::start(&args("d", dir.path(), join), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let campaigned = campaigns(&late);
    tokio::time::timeout(Duration::from_secs(10), async {
        while json_at(&late, "/v1/agent/members").await["Members"]
            .as_array()
            .unwrap()
            .len()
            < 4
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("it sees the group");
    // Three ticks with four candidates, itself the lowest.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!campaigned.is_finished(), "{:?}", campaigned.await);
    campaigned.abort();
    assert!(!late.raft_log().raft().is_initialized().await.unwrap());
    late.stop().await.unwrap();
    for g in group {
        g.shutdown().await;
    }
}

// req: RFT-004 (a server that leaves gracefully is removed from Raft)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_left_server_is_removed_from_raft() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let leader_rpc = agents[leader].rpc_addr();
    agents.remove(follower(leader)).stop().await.unwrap();
    let leader = agents
        .iter()
        .position(|a| a.rpc_addr() == leader_rpc)
        .unwrap();
    let mut want: Vec<String> = agents.iter().map(|a| a.rpc_addr().to_string()).collect();
    want.sort();
    tokio::time::timeout(Duration::from_secs(10), async {
        while view(&agents[leader]).await.1 != want {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader lists two peers within 10 s");
    stop_all(agents).await;
}

/// `(status, workload_status)` of each of `agent`'s scheduler workers.
async fn workers(agent: &Agent) -> Vec<(String, String)> {
    json_at(agent, "/v1/agent/schedulers").await["schedulers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| {
            let s = |k: &str| w[k].as_str().unwrap().to_owned();
            (s("status"), s("workload_status"))
        })
        .collect()
}

// req: RFT-004 (plan Q12: scheduler workers run only on the leader, which
// pauses its share)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_runs_no_workers() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let paused = ("Paused".to_owned(), "Paused".to_owned());
    let cpus = std::thread::available_parallelism().unwrap().get();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut ok = true;
            for (i, agent) in agents.iter().enumerate() {
                let w = workers(agent).await;
                let want = if i == leader { cpus * 3 / 4 } else { cpus };
                ok &= w.len() == cpus && w.iter().filter(|s| **s == paused).count() == want;
            }
            if ok {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("followers pause every worker, the leader its share");
    stop_all(agents).await;
}

/// `(ID, Node)` of each server in `agent`'s Raft configuration, sorted.
async fn peer_rows(agent: &Agent) -> Vec<(String, String)> {
    let config = json_at(agent, "/v1/operator/raft/configuration?stale").await;
    let mut rows: Vec<(String, String)> = config["Servers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            let f = |k: &str| s[k].as_str().unwrap().to_owned();
            (f("ID"), f("Node"))
        })
        .collect();
    rows.sort();
    rows
}

// req: RFT-004 (operator raft list-peers names every server by its agent
// UUID and its `<node>.<region>`, on every server)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_peers_shows_every_servers_uuid_and_name() {
    let (_dirs, agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let mut want = Vec::new();
    for agent in &agents {
        let me = json_at(agent, "/v1/agent/self").await;
        let id = me["member"]["Tags"]["id"].as_str().unwrap().to_owned();
        want.push((id, me["member"]["Name"].as_str().unwrap().to_owned()));
    }
    want.sort();
    let mut names: Vec<&str> = want.iter().map(|(_, n)| n.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["a.global", "b.global", "c.global"]);
    // Gossip may tell a follower of the others a moment after the group formed.
    let shown = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let mut all = true;
            for agent in &agents {
                all &= peer_rows(agent).await == want;
            }
            if all {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if shown.is_err() {
        let mut views = Vec::new();
        for agent in &agents {
            views.push(peer_rows(agent).await);
        }
        panic!("want {want:?} on every server, got {views:?}");
    }
    stop_all(agents).await;
}

// req: RFT-006 (agent/self's commit_index is Raft's committed log ID, never
// below the applied index)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_index_is_the_committed_index() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "committed").await;
    for agent in &agents {
        has_job(agent, "committed", 5).await;
        let raft = agent.raft_log().raft().clone();
        let committed = || async {
            raft.with_raft_state(|s| s.committed.map_or(0, |id| id.index))
                .await
                .unwrap()
        };
        // The scheduler may still commit: compare at a moment the committed
        // ID stood still around the read.
        let (stats, got) = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let before = committed().await;
                let stats = json_at(agent, "/v1/agent/self").await["stats"]["raft"].clone();
                if committed().await == before {
                    return (stats, before);
                }
            }
        })
        .await
        .expect("the committed index stands still");
        let stat = |k: &str| -> u64 { stats[k].as_str().unwrap().parse().unwrap() };
        assert_eq!(stat("commit_index"), got, "{stats}");
        assert!(stat("commit_index") >= stat("applied_index"), "{stats}");
    }
    stop_all(agents).await;
}

/// The value of header `name` (lower case) in the raw `response`.
fn header<'a>(response: &'a str, name: &str) -> &'a str {
    response
        .split("\r\n")
        .find_map(|l| {
            let (k, v) = l.split_once(": ")?;
            k.eq_ignore_ascii_case(name).then_some(v)
        })
        .unwrap_or_else(|| panic!("no {name} in {response}"))
}

// req: WIRE-004 (a write on a follower is forwarded to the leader, which
// commits it: the answer carries the leader's index, every server has it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_on_a_follower_reaches_the_leader() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let r = request(
        agents[f].http_addr,
        "PUT",
        "/v1/jobs",
        &register_body("forwarded"),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    let index: u64 = header(&r, "x-nomad-index").parse().unwrap();
    let leaders = agents[leader]
        .raft_log()
        .raft()
        .metrics()
        .borrow()
        .last_applied;
    assert!(index > 0 && index <= leaders.unwrap().index, "{r}");
    for agent in &agents {
        has_job(agent, "forwarded", 5).await;
    }
    stop_all(agents).await;
}

// req: WIRE-004 (a consistent read on a follower is answered by the
// leader: a job just registered there reads at once, at the leader's index)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consistent_read_on_a_follower_is_answered_by_the_leader() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    register(&agents[leader], "read-through").await;
    // The scheduler goes on writing: the leader's index before and after.
    let path = "/v1/job/read-through";
    let index = |r: &str| -> u64 { header(r, "x-nomad-index").parse().unwrap() };
    let before = index(&request(agents[leader].http_addr, "GET", path, "").await);
    let r = request(agents[f].http_addr, "GET", path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let after = index(&request(agents[leader].http_addr, "GET", path, "").await);
    assert!(
        (before..=after).contains(&index(&r)),
        "{before} {r} {after}"
    );
    stop_all(agents).await;
}

// req: WIRE-004 (a request that was forwarded once is never forwarded
// again: a server that does not lead answers a write with `No cluster
// leader`)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_request_is_not_forwarded_again() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let r = request_with(
        agents[follower(leader)].http_addr,
        "PUT",
        "/v1/jobs",
        "X-Ronin-Forwarded: 1\r\n",
        &register_body("looped"),
    )
    .await;
    assert_eq!(status(&r), 500, "{r}");
    assert!(r.ends_with("No cluster leader"), "{r}");
    let r = request(agents[leader].http_addr, "GET", "/v1/job/looped", "").await;
    assert_eq!(status(&r), 404, "{r}");
    stop_all(agents).await;
}

// req: WIRE-004 (the agent routes answer locally: a follower's agent/self
// is its own)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_routes_are_never_forwarded() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let me = json_at(&agents[f], "/v1/agent/self").await;
    let own = ronin::agent::read_or_create_node_id(agents[f].data_dir()).unwrap();
    assert_eq!(me["member"]["Tags"]["id"], own.to_string());
    stop_all(agents).await;
}

// req: WIRE-004 (the RPC session refuses a method it does not serve and a
// forwarded request that is none, and reads requests up to 16 MiB)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_rpc_method_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let one = AgentArgs {
        bootstrap_expect: 1,
        ..args("one", dir.path(), None)
    };
    let agent = Agent::start(&one, Ports::ephemeral(), rng()).await.unwrap();
    let pool = Pool::new(
        TokioNet,
        PoolConfig::new(Preamble {
            tls: None,
            byte: SESSION_BYTE,
        }),
    );
    let addr = agent.rpc_addr().to_string();
    let refused = pool.call(&addr, "Ronin.Nope", &[0xc0]).await.unwrap_err();
    assert_eq!(refused.to_string(), "unknown method Ronin.Nope");
    let garbled = pool.call(&addr, METHOD_HTTP, &[0xc0]).await.unwrap_err();
    assert!(matches!(garbled, CallError::Remote(_)), "{garbled}");
    let req = HttpRequest {
        method: "GET".into(),
        path_and_query: "/v1/status/leader".into(),
        ..HttpRequest::default()
    };
    let reply = pool
        .call(&addr, METHOD_HTTP, &ronin_rpc::encode(&req).unwrap())
        .await
        .unwrap();
    let answer: HttpResponse = ronin_rpc::decode(&reply).unwrap();
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body, format!("\"{addr}\"").into_bytes());
    // The session reads requests above kiyome-rpc's 4 MiB default.
    let large = HttpRequest {
        method: "PUT".into(),
        path_and_query: "/v1/jobs".into(),
        body: vec![b' '; 5 << 20],
        ..HttpRequest::default()
    };
    let reply = pool
        .call(&addr, METHOD_HTTP, &ronin_rpc::encode(&large).unwrap())
        .await
        .unwrap();
    let answer: HttpResponse = ronin_rpc::decode(&reply).unwrap();
    // Answered: the routes refuse a body over their own limit.
    assert_eq!(answer.status, 413, "{answer:?}");
    agent.stop().await.unwrap();
}
