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

use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::openraft::storage::RaftLogStorage as _;
use kiyome_raft::openraft::{BasicNode, Vote};
use kiyome_rpc::{CallError, Pool, PoolConfig, Preamble, TokioNet};
use ronin::agent::{Agent, Ports};
use ronin::cluster::{
    self, HOLD_BACK, HoldBack, LEARNER_GIVE_UP, Naming, Reconcile, bootstrapper, candidates,
    foreign, formed_group, name_group, names, other_groups,
};
use ronin_cli::AgentArgs;
use ronin_gossip::{GossipConfig, MemberStatus, SerfMember, ServerPool, ServerTags, raft_id};
use ronin_http::raft::Check;
use ronin_rpc::{HttpRequest, HttpResponse, METHOD_HTTP, SESSION_BYTE};
use ronin_server::raft::TypeConfig;
use ronin_structs::autopilot::AutopilotConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod support;

use support::once_closed;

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
        group: None,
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

/// Raft group IDs.
const AA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BB: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const CC: &str = "cccccccccccccccccccccccccccccccc";

// req: RFT-004 (log lines name a server as gossip does: its alive name when
// it came back under another, its last one while it is gone)
#[tokio::test]
async fn servers_are_named_by_their_raft_id() {
    let t = template().await;
    let member = |name, status, n| server(&t, name, status, tags(uuid(n), "eu", None, 1));
    let servers = [
        member("new.eu", MemberStatus::Alive, 1),
        member("old.eu", MemberStatus::Left, 1),
        member("dead.eu", MemberStatus::Failed, 2),
    ];
    let want = [(1, "new.eu".to_owned()), (2, "dead.eu".to_owned())];
    assert_eq!(names(&servers), BTreeMap::from(want));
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
    assert_eq!(
        candidates(&servers, "global", None),
        [(0, node(9)), (5, node(5))]
    );
    assert_eq!(raft_id(&uuid(5)), 5);
    let mut bad = servers[0].clone();
    bad.1.id = "not-a-uuid".into();
    assert_eq!(candidates(&[bad], "global", None), []);
    assert_eq!(candidates(&servers, "eu", None), [(1, node(1))]);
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

// req: RFT-004, WIRE-005 (raft safety Q3: a ronin server of another Raft
// group is no candidate and forms no group of ours; one whose group or ours
// is unknown still is; the others are named for the warning)
#[tokio::test]
async fn servers_of_another_group_are_not_candidates() {
    let t = template().await;
    let alive = MemberStatus::Alive;
    let grouped = |n: u64, group: Option<&str>| ServerTags {
        raft: true,
        group: group.map(Into::into),
        ..tags(uuid(n), "global", Some(1), u16::try_from(n).unwrap())
    };
    let servers = [
        server(&t, "ours", alive, grouped(1, Some(AA))),
        server(&t, "theirs", alive, grouped(2, Some(BB))),
        server(&t, "unknown", alive, grouped(3, None)),
        server(&t, "gone", MemberStatus::Left, grouped(4, Some(BB))),
        server(
            &t,
            "nomad",
            alive,
            ServerTags {
                ronin: None,
                ..grouped(5, Some(BB))
            },
        ),
    ];
    let ids = |group| -> Vec<u64> {
        candidates(&servers, "global", group)
            .into_iter()
            .map(|(id, _)| id)
            .collect()
    };
    assert_eq!(ids(Some(AA)), [1, 3]);
    assert_eq!(ids(Some(BB)), [2, 3]);
    assert_eq!(ids(None), [1, 2, 3]);
    assert!(!formed_group(&servers[1..2], "global", Some(AA)));
    assert!(formed_group(&servers[1..2], "global", Some(BB)));
    assert!(formed_group(&servers[1..2], "global", None));
    assert_eq!(
        other_groups(&servers, "global", Some(AA)),
        [("theirs".to_owned(), BB.to_owned())]
    );
    assert_eq!(other_groups(&servers, "eu", Some(AA)), []);
    assert_eq!(other_groups(&servers, "global", None), []);
    // While our own group is unknown, one that has an ID formed already.
    let founded = server(
        &t,
        "founded",
        alive,
        ServerTags {
            raft: false,
            ..grouped(6, Some(AA))
        },
    );
    let founded = std::slice::from_ref(&founded);
    assert!(formed_group(founded, "global", None));
    assert!(!formed_group(founded, "global", Some(AA)));
}

// req: RFT-004, WIRE-005 (raft safety Q3: a leader adds only a server that
// gossips its own known group, or neither a group nor a Raft log; the others
// are named for the warning; its other changes stay, but without a group
// none is readdressed)
#[tokio::test]
async fn only_our_group_or_a_fresh_server_is_added() {
    let t = template().await;
    let gossips = |n: u64, raft: bool, group: Option<&str>| {
        let port = u16::try_from(n).unwrap();
        let tags = ServerTags {
            raft,
            group: group.map(Into::into),
            ..tags(uuid(n), "global", Some(1), port)
        };
        server(&t, &format!("s{n}"), MemberStatus::Alive, tags)
    };
    let fresh = gossips(2, false, None);
    let founded = gossips(3, false, Some(AA));
    let ours = gossips(4, true, Some(AA));
    let theirs = gossips(5, true, Some(BB));
    let unnamed = gossips(6, true, None);
    // Seen earlier, before its server had a log.
    let mut left = gossips(4, true, None);
    left.0.status = MemberStatus::Left;
    let servers = [fresh, founded, ours, theirs, unnamed, left];
    // What a leader of `group` plans to add, and the names it warns about.
    let adds = |group: Option<&str>| {
        let mut plan = Reconcile {
            add: candidates(&servers, "global", group),
            promote: vec![6],
            remove: vec![5],
            readdress: vec![(3, node(3))],
        };
        // Without a group a readdressed member could not come back.
        let mut rest = Reconcile {
            add: vec![],
            ..plan.clone()
        };
        rest.readdress.retain(|_| group.is_some());
        let names = plan.withhold_joined(&servers, "global", group);
        let added: Vec<u64> = plan.add.drain(..).map(|(id, _)| id).collect();
        assert_eq!(plan, rest);
        (added, names)
    };
    assert_eq!(adds(Some(AA)), (vec![2, 3, 4], vec!["s6".to_owned()]));
    assert_eq!(
        adds(None),
        (
            vec![2],
            ["s3", "s4", "s5", "s6"].map(str::to_owned).to_vec()
        )
    );
}

// req: RFT-002 (raft safety Q1: a leader without an ID takes the one an
// alive member of its own Raft membership gossips, the lowest Raft ID
// first; it proposes one only once gossip has shown every other member
// without any)
#[tokio::test]
async fn a_leader_takes_the_group_its_members_gossip() {
    let t = template().await;
    let alive = MemberStatus::Alive;
    let gossips = |n: u64, status, group: Option<&str>| {
        let tags = ServerTags {
            group: group.map(Into::into),
            ..tags(uuid(n), "global", Some(1), 1)
        };
        server(&t, &format!("s{n}"), status, tags)
    };
    let ids = members(&[1, 2, 3]);
    let name = |servers: &[_]| name_group(servers, "global", &ids, 1);
    let mut servers = vec![
        gossips(1, alive, Some(CC)),
        gossips(9, alive, Some(CC)),
        gossips(2, alive, None),
    ];
    assert_eq!(name(&servers), Naming::Wait(vec![3]), "3 is not seen yet");
    servers.push(gossips(3, MemberStatus::Failed, None));
    assert_eq!(name(&servers), Naming::Propose);
    servers.push(gossips(3, MemberStatus::Failed, Some(AA)));
    assert_eq!(
        name(&servers),
        Naming::Wait(vec![3]),
        "3 has one, but is not alive"
    );
    servers.push(gossips(3, alive, Some(AA)));
    assert_eq!(name(&servers), Naming::Take([0xaa; 16]));
    servers.push(gossips(2, alive, Some(BB)));
    assert_eq!(name(&servers), Naming::Take([0xbb; 16]));
    assert_eq!(
        name_group(&servers, "eu", &ids, 1),
        Naming::Wait(vec![2, 3])
    );
    assert_eq!(
        name_group(&[], "global", &members(&[1]), 1),
        Naming::Propose
    );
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
    assert!(!formed_group(std::slice::from_ref(&fresh), "global", None));
    for (other, formed) in [
        (server(&t, "b", alive, raft("global", Some(1))), true),
        (server(&t, "b", alive, raft("eu", Some(1))), false),
        (
            server(&t, "b", MemberStatus::Left, raft("global", Some(1))),
            false,
        ),
        (server(&t, "b", alive, raft("global", None)), false),
    ] {
        assert_eq!(
            formed_group(&[fresh.clone(), other], "global", None),
            formed
        );
    }
}

/// What [`cluster::plan_reconcile`] plans for one set of `voters`.
fn plan_reconcile(
    nodes: &BTreeMap<u64, BasicNode>,
    voters: &BTreeSet<u64>,
    caught_up: &BTreeSet<u64>,
    cands: &[(u64, BasicNode)],
    left: &[u64],
    held: &BTreeSet<u64>,
    up: (&BTreeSet<u64>, u64),
) -> Reconcile {
    let configs = std::slice::from_ref(voters);
    cluster::plan_reconcile(nodes, configs, caught_up, cands, left, held, up).0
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
        plan_reconcile(
            &nodes,
            &voters,
            &BTreeSet::from([5]),
            &cands,
            &[2, 1, 9],
            &BTreeSet::new(),
            (&BTreeSet::from([1, 3, 5]), 1)
        ),
        Reconcile {
            add: vec![(6, node(6))],
            promote: vec![5],
            remove: vec![2],
            readdress: vec![],
        }
    );
    // A learner that has not caught up is left alone: neither re-added nor
    // promoted.
    assert_eq!(
        plan_reconcile(
            &nodes,
            &voters,
            &BTreeSet::new(),
            &cands[..4],
            &[],
            &BTreeSet::new(),
            (&BTreeSet::from([1, 3, 4, 5]), 1)
        ),
        Reconcile::default()
    );
    // A caught-up voter is not promoted again.
    assert_eq!(
        plan_reconcile(
            &nodes,
            &voters,
            &BTreeSet::from([3]),
            &cands[..2],
            &[],
            &BTreeSet::new(),
            (&BTreeSet::from([1, 3]), 1)
        ),
        Reconcile::default()
    );
}

// req: RFT-005 (the IDs a reconcile changes: cleanup leaves them alone)
#[test]
fn a_reconcile_names_the_ids_it_changes() {
    let plan = Reconcile {
        add: vec![(6, node(6))],
        promote: vec![5],
        remove: vec![2],
        readdress: vec![(3, node(30))],
    };
    assert_eq!(plan.ids(), BTreeSet::from([2, 3, 5, 6]));
    assert_eq!(Reconcile::default().ids(), BTreeSet::new());
}

// req: RFT-004 (a server that left under one name and is alive under
// another, with the same agent ID, stays a voter)
#[test]
fn an_id_alive_under_another_name_is_not_removed() {
    let nodes = BTreeMap::from([(1, node(1)), (2, node(2)), (3, node(3))]);
    let voters = BTreeSet::from([1, 2, 3]);
    let cands = [(1, node(1)), (2, node(2)), (3, node(3))];
    assert_eq!(
        plan_reconcile(
            &nodes,
            &voters,
            &BTreeSet::new(),
            &cands,
            &[3],
            &BTreeSet::new(),
            (&BTreeSet::from([1, 2, 3]), 1)
        ),
        Reconcile::default()
    );
    assert_eq!(
        plan_reconcile(
            &nodes,
            &voters,
            &BTreeSet::new(),
            &cands[..2],
            &[3],
            &BTreeSet::new(),
            (&BTreeSet::from([1, 2]), 1)
        )
        .remove,
        [3]
    );
}

// req: RFT-004 (a server removed while it is a candidate is held back
// for 60 s: reconcile does not add it again; one removed after it left is
// not held back)
#[test]
fn a_removed_candidate_is_held_back_for_60_s() {
    let t0 = std::time::Instant::now();
    let cands = [(1, node(1)), (2, node(2)), (3, node(3))];
    let mut hold = HoldBack::default();
    hold.observe(members(&[1, 2, 3, 4]), &cands, t0);
    assert!(hold.noted(&members(&[1, 2, 3, 4])));
    assert!(!hold.noted(&members(&[1, 2, 3])));
    // A changed address is another membership.
    let mut readdressed = members(&[1, 2, 3, 4]);
    readdressed.insert(4, node(40));
    assert!(!hold.noted(&readdressed));
    // 3 is a candidate, 4 is not (it left).
    let later = t0 + Duration::from_secs(5);
    hold.observe(members(&[1, 2]), &cands, later);
    assert_eq!(hold.held(later), BTreeSet::from([3]));
    let edge = later + HOLD_BACK;
    assert_eq!(
        hold.held(later + Duration::from_millis(59_999)),
        BTreeSet::from([3])
    );
    assert_eq!(hold.held(edge), BTreeSet::new());
    assert_eq!(HOLD_BACK, Duration::from_secs(60));
    // Held back, it is not added; once the hold-back ends, it is.
    let nodes = BTreeMap::from([(1, node(1)), (2, node(2))]);
    let voters = BTreeSet::from([1, 2]);
    let plan = |held: &BTreeSet<u64>| {
        let up = (&voters, 1);
        plan_reconcile(&nodes, &voters, &BTreeSet::new(), &cands, &[], held, up).add
    };
    assert_eq!(plan(&hold.held(later)), []);
    assert_eq!(plan(&hold.held(edge)), [(3, node(3))]);
    // An expired hold-back is dropped once a later membership is noted.
    hold.observe(members(&[1, 2, 3]), &cands, edge);
    assert_eq!(hold.held(later), BTreeSet::new());
}

/// A membership of `ids`, each at the port of its ID.
fn members(ids: &[u64]) -> BTreeMap<u64, BasicNode> {
    ids.iter()
        .map(|id| (*id, node(u16::try_from(*id).unwrap())))
        .collect()
}

// req: RFT-004 (a server removed while it gossips another address than its
// membership entry is readdressed, not held back; one removed at its
// unchanged address is held back)
#[test]
fn a_readdressed_server_is_not_held_back() {
    let t0 = std::time::Instant::now();
    let moved = [(1, node(1)), (2, node(2)), (3, node(30))];
    let mut hold = HoldBack::default();
    hold.observe(members(&[1, 2, 3]), &moved, t0);
    hold.observe(members(&[1, 2]), &moved, t0);
    assert_eq!(hold.held(t0), BTreeSet::new());
    let mut hold = HoldBack::default();
    hold.observe(members(&[1, 2, 3]), &moved[..2], t0);
    hold.observe(
        members(&[1, 2]),
        &[(1, node(1)), (2, node(2)), (3, node(3))],
        t0,
    );
    assert_eq!(hold.held(t0), BTreeSet::from([3]));
}

// req: RFT-004 (an alive candidate whose membership entry carries another
// address is readdressed, voter or learner, and not promoted meanwhile;
// one held back is not)
#[test]
fn a_moved_candidate_is_readdressed() {
    let nodes = members(&[1, 2, 3, 4]);
    let voters = BTreeSet::from([1, 2, 3]);
    let cands = [(1, node(1)), (2, node(2)), (3, node(30)), (4, node(40))];
    let plan = |held: &BTreeSet<u64>| {
        let up = (&BTreeSet::from([1, 2, 4]), 1);
        plan_reconcile(&nodes, &voters, &BTreeSet::from([4]), &cands, &[], held, up)
    };
    assert_eq!(
        plan(&BTreeSet::new()),
        Reconcile {
            readdress: vec![(3, node(30)), (4, node(40))],
            ..Reconcile::default()
        }
    );
    assert_eq!(plan(&BTreeSet::from([3])).readdress, [(4, node(40))]);
}

// req: RFT-004 (a leader that came back on a new address removes itself,
// after readdressing the others: the next leader adds it back)
#[test]
fn a_moved_leader_removes_itself() {
    let nodes = members(&[1, 2, 3, 4]);
    let voters = BTreeSet::from([1, 2, 3]);
    let cands = [(1, node(10)), (2, node(2)), (3, node(3)), (4, node(40))];
    let none = BTreeSet::new();
    assert_eq!(
        plan_reconcile(
            &nodes,
            &voters,
            &none,
            &cands,
            &[],
            &none,
            (&BTreeSet::from([1, 2, 3]), 1)
        ),
        Reconcile {
            readdress: vec![(4, node(40)), (1, node(10))],
            ..Reconcile::default()
        }
    );
}

// req: RFT-004 (a moved leader of two voters removes itself: it still
// leads the old configuration, and the follower is the new one's majority)
#[test]
fn a_moved_leader_of_two_voters_removes_itself() {
    let none = BTreeSet::new();
    let two = members(&[1, 2]);
    let voters = BTreeSet::from([1, 2]);
    let plan = |cands: &[(u64, BasicNode)], up: &BTreeSet<u64>| {
        plan_reconcile(&two, &voters, &none, cands, &[], &none, (up, 1)).readdress
    };
    let cands = [(1, node(10)), (2, node(2))];
    assert_eq!(plan(&cands, &voters), [(1, node(10))]);
    // Another moved voter of two is no majority without it.
    let cands = [(1, node(1)), (2, node(20))];
    assert_eq!(plan(&cands, &BTreeSet::from([1])), []);
}

// req: RFT-004 (a moved leader of four voters removes itself while exactly
// half of them, counted once each, are at their address)
#[test]
fn a_moved_leader_of_four_voters_needs_half_of_them() {
    let none = BTreeSet::new();
    let four = members(&[1, 2, 3, 4]);
    let voters = BTreeSet::from([1, 2, 3, 4]);
    let plan = |cands: &[(u64, BasicNode)], up: &[u64]| {
        let up = up.iter().copied().collect();
        plan_reconcile(&four, &voters, &none, cands, &[], &none, (&up, 1)).readdress
    };
    assert_eq!(
        plan(&[(1, node(10)), (2, node(2)), (3, node(3))], &[1, 2, 3]),
        [(1, node(10))]
    );
    // One voter gossiping under two names is one at its address.
    assert_eq!(
        plan(&[(1, node(10)), (2, node(2)), (2, node(2))], &[1, 2]),
        []
    );
}

// req: RFT-004 (a moved leader stays while removing itself would leave no
// voter majority; a single voter never removes itself)
#[test]
fn a_moved_leader_waits_without_a_majority() {
    let none = BTreeSet::new();
    let three = members(&[1, 2, 3]);
    let voters = BTreeSet::from([1, 2, 3]);
    let cands = [(1, node(10)), (2, node(2))];
    let up = BTreeSet::from([1, 2]);
    let plan = plan_reconcile(&three, &voters, &none, &cands, &[], &none, (&up, 1));
    assert_eq!(plan, Reconcile::default());
    let one = members(&[1]);
    let plan = plan_reconcile(
        &one,
        &BTreeSet::from([1]),
        &none,
        &cands[..1],
        &[],
        &none,
        (&BTreeSet::from([1]), 1),
    );
    assert_eq!(plan, Reconcile::default());
}

// req: RFT-004 (a readdress waits while the voters alive at their
// membership address are no majority)
#[test]
fn readdress_waits_without_a_majority() {
    let nodes = members(&[1, 2, 3, 4]);
    let voters = BTreeSet::from([1, 2, 3, 4]);
    let none = BTreeSet::new();
    let plan = |cands: &[(u64, BasicNode)], up: &[u64]| {
        let up = up.iter().copied().collect();
        plan_reconcile(&nodes, &voters, &none, cands, &[], &none, (&up, 1)).readdress
    };
    // Two of four at their address: no majority.
    let three = [(1, node(1)), (2, node(2)), (3, node(30))];
    assert_eq!(plan(&three, &[1, 2]), []);
    assert_eq!(
        plan(
            &[(1, node(1)), (2, node(2)), (3, node(30)), (4, node(4))],
            &[1, 2, 4]
        ),
        [(3, node(30))]
    );
}

// req: RFT-004 (raft safety Q4: an ID alive at two addresses, whichever its
// entry has, is not readdressed; one alive under two names at one address
// is)
#[test]
fn readdress_skips_an_id_at_two_addresses() {
    let nodes = members(&[1, 2, 3]);
    let voters = BTreeSet::from([1, 2, 3]);
    let none = BTreeSet::new();
    let plan = |third: [u16; 2]| {
        let cands = [
            (1, node(1)),
            (2, node(2)),
            (3, node(third[0])),
            (3, node(third[1])),
        ];
        let up = BTreeSet::from([1, 2]);
        plan_reconcile(&nodes, &voters, &none, &cands, &[], &none, (&up, 1)).readdress
    };
    assert_eq!(plan([3, 30]), []);
    assert_eq!(plan([30, 31]), []);
    assert_eq!(plan([30, 30]).first(), Some(&(3, node(30))));
}

// req: RFT-004 (raft safety Q4: no joint change is planned that has no
// healthy majority of both voter sets: of two voters one that left stays,
// and a lone voter promotes only a healthy learner)
#[test]
fn a_change_without_a_healthy_majority_is_not_planned() {
    let none = BTreeSet::new();
    let two = members(&[1, 2]);
    let plan = |voters: &[u64], caught_up: &[u64], left: &[u64], up: &[u64]| {
        let set = |ids: &[u64]| ids.iter().copied().collect::<BTreeSet<u64>>();
        let cands: Vec<_> = two
            .clone()
            .into_iter()
            .filter(|(id, _)| !left.contains(id))
            .collect();
        let (voters, caught_up) = (set(voters), set(caught_up));
        plan_reconcile(
            &two,
            &voters,
            &caught_up,
            &cands,
            left,
            &none,
            (&set(up), 1),
        )
    };
    assert_eq!(plan(&[1, 2], &[], &[2], &[1]), Reconcile::default());
    assert_eq!(plan(&[1], &[2], &[], &[1]), Reconcile::default());
    assert_eq!(plan(&[1], &[2], &[], &[1, 2]).promote, [2]);
}

// req: RFT-004 (raft safety Q4: the changes of one tick are judged one
// after another, each against the voters the earlier ones leave)
#[test]
fn a_plan_judges_each_change_after_the_earlier_ones() {
    let none = BTreeSet::new();
    let all = members(&[1, 2, 3, 4, 5]);
    let plan = |voters: &[u64], caught_up: &[u64], left: &[u64], up: &[u64]| {
        let set = |ids: &[u64]| ids.iter().copied().collect::<BTreeSet<u64>>();
        let mut cands: Vec<_> = members(&[1, 2, 3]).into_iter().collect();
        cands.retain(|(id, _)| !left.contains(id));
        let (configs, caught_up) = ([set(voters)], set(caught_up));
        let up = (&set(up), 1);
        cluster::plan_reconcile(&all, &configs, &caught_up, &cands, left, &none, up)
    };
    // Two that left go; five voters have three up.
    let (shrunk, refused) = plan(&[1, 2, 3, 4, 5], &[], &[4, 5], &[1, 2, 3]);
    assert_eq!(shrunk.remove, [4, 5]);
    assert_eq!(refused, []);
    // Either of 2 and 3, which left and still answer, may leave the four,
    // but not both: 1 and the dead 4 would be left.
    let (shrunk, refused) = plan(&[1, 2, 3, 4], &[], &[2, 3], &[1, 2, 3]);
    assert_eq!(shrunk.remove, [2]);
    assert_eq!(refused, [(3, "removing")]);
    // Two learners join a lone voter: 3, down, only with 2's vote.
    let (grown, refused) = plan(&[1], &[2, 3], &[], &[1, 2]);
    assert_eq!((grown.promote, refused), (vec![2, 3], vec![]));
    let (grown, refused) = plan(&[1], &[2, 3], &[], &[1, 3]);
    assert_eq!((grown.promote, refused), (vec![3], vec![(2, "promoting")]));
}

// req: RFT-004 (raft safety Q4: after a joint configuration an earlier
// leader left behind, the next change starts from its last set, not from
// the union; a voter only the first set still has is removed)
#[test]
fn a_change_starts_from_the_last_voter_set() {
    let none = BTreeSet::new();
    let nodes = members(&[1, 2, 3, 4]);
    let joint = [BTreeSet::from([1, 2, 3, 4]), BTreeSet::from([1, 2, 3])];
    let plan = |left: &[u64], up: &[u64]| {
        let cands: Vec<_> = nodes
            .clone()
            .into_iter()
            .filter(|(id, _)| !left.contains(id))
            .collect();
        let up = up.iter().copied().collect();
        let (plan, refused) =
            cluster::plan_reconcile(&nodes, &joint, &none, &cands, left, &none, (&up, 1));
        (plan.remove, refused)
    };
    // openraft would write [{1, 2, 3}, {1, 2}], and 2 is down.
    assert_eq!(plan(&[3], &[1, 3, 4]), (vec![], vec![(3, "removing")]));
    assert_eq!(plan(&[3], &[1, 2]), (vec![3], vec![]));
    assert_eq!(plan(&[4], &[1, 2]), (vec![4], vec![]));
    // Cleanup starts there too.
    let alive = |n| check(n, true, "alive", Duration::ZERO);
    let dead = |n| check(n, true, "failed", SECS(11));
    let clean =
        |checks: &[Check]| cluster::plan_cleanup((checks, &joint[1]), &autopilot(0), &none, 1);
    assert_eq!(
        clean(&[alive(1), dead(2), dead(3), alive(4)]),
        (vec![], vec![(2, "removing"), (3, "removing")])
    );
    assert_eq!(
        clean(&[alive(1), alive(2), alive(3), dead(4)]),
        (vec![4], vec![])
    );
}

// req: RFT-004 (raft safety Q4: a voter that moved answered at an address
// the change will not use, so it is not up; the leader always is)
#[test]
fn a_moved_voter_is_not_up() {
    let none = BTreeSet::new();
    let nodes = members(&[1, 2, 3]);
    let voters = BTreeSet::from([1, 2, 3]);
    let plan = |cands: &[(u64, BasicNode)]| {
        plan_reconcile(&nodes, &voters, &none, cands, &[], &none, (&voters, 1)).readdress
    };
    let both = [(1, node(1)), (2, node(20)), (3, node(30))];
    assert_eq!(plan(&both), []);
    let one = [(1, node(10)), (2, node(2)), (3, node(30))];
    assert_eq!(plan(&one), [(3, node(30)), (1, node(10))]);
}

// --- Dead-server cleanup ---

/// Member `node` as the leader's health check sees it: a voter or a
/// learner, its gossip `status`, unhealthy for `down` (healthy, and in
/// contact, when zero), at an address of its own.
fn check(node: u64, voter: bool, status: &str, down: Duration) -> Check {
    Check {
        node,
        server: ronin_http::RaftServer {
            address: node.to_string(),
            voter,
            serf_status: status.into(),
            healthy: down.is_zero(),
            last_contact: down.is_zero().then_some(down),
            ..ronin_http::RaftServer::default()
        },
        unhealthy_for: down,
    }
}

/// What [`cluster::plan_cleanup`] removes from one set of voters.
fn plan_cleanup(
    checks: &[Check],
    cfg: &AutopilotConfig,
    touched: &BTreeSet<u64>,
    me: u64,
) -> Vec<u64> {
    let voters = checks.iter().filter(|c| c.server.voter);
    let last = voters.map(|c| c.node).collect();
    cluster::plan_cleanup((checks, &last), cfg, touched, me).0
}

/// The fresh autopilot configuration (10 s stabilization, cleanup on),
/// with `min_quorum`.
fn autopilot(min_quorum: u64) -> AutopilotConfig {
    AutopilotConfig {
        min_quorum,
        ..AutopilotConfig::default()
    }
}

/// No removal.
const NO: [u64; 0] = [];

const SECS: fn(u64) -> Duration = Duration::from_secs;

// req: RFT-005 (the leader removes a failed voter unhealthy for longer
// than ServerStabilizationTime while the rest keep MinQuorum and the
// current voters a healthy majority; never itself, never one alive under another name, never one
// that left or is alive, none the reconcile just changed, nothing with
// CleanupDeadServers off; raft operations plan Q12)
#[test]
fn cleanup_removes_dead_voters_only_while_quorum_is_safe() {
    let alive = |n| check(n, true, "alive", Duration::ZERO);
    let dead = |n, secs| check(n, true, "failed", SECS(secs));
    let none = &BTreeSet::new();
    let plan = |checks: &[Check], cfg: &AutopilotConfig| plan_cleanup(checks, cfg, none, 1);
    let three = [alive(1), alive(2), dead(3, 11)];
    assert_eq!(plan(&three, &autopilot(0)), [3]);
    assert_eq!(plan(&three, &autopilot(2)), [3]);
    assert_eq!(plan(&three, &autopilot(3)), NO);
    let off = AutopilotConfig {
        cleanup_dead_servers: false,
        ..autopilot(0)
    };
    assert_eq!(plan(&three, &off), NO);
    // Not longer than the stabilization time yet.
    assert_eq!(plan(&[alive(1), alive(2), dead(3, 10)], &autopilot(0)), NO);
    // A negative stabilization time is none.
    let negative = AutopilotConfig {
        server_stabilization_time: -1,
        ..autopilot(0)
    };
    let fresh = [
        alive(1),
        alive(2),
        check(3, true, "failed", Duration::from_nanos(1)),
    ];
    assert_eq!(plan(&fresh, &negative), [3]);
    // The rest would have no healthy majority, though it answers Raft.
    let mut sick = check(2, true, "alive", SECS(60));
    sick.server.last_contact = Some(Duration::ZERO);
    assert_eq!(plan(&[alive(1), sick, dead(3, 11)], &autopilot(0)), NO);
    // Healthy under a long LastContactThreshold, but silent for 3 s.
    let mut silent = alive(2);
    silent.server.last_contact = Some(SECS(3));
    assert_eq!(plan(&[alive(1), silent, dead(3, 11)], &autopilot(0)), NO);
    // Five voters lose two dead ones, unless MinQuorum keeps four.
    let five = [alive(1), alive(2), alive(3), dead(4, 11), dead(5, 11)];
    assert_eq!(plan(&five, &autopilot(0)), [4, 5]);
    assert_eq!(plan(&five, &autopilot(4)), [4]);
    // Never one this tick's reconcile changed.
    assert_eq!(
        plan_cleanup(&three, &autopilot(0), &BTreeSet::from([3]), 1),
        NO
    );
    // Itself, one that left (reconcile's), an unhealthy alive one: never.
    assert_eq!(plan_cleanup(&three, &autopilot(0), none, 3), NO);
    let left = [alive(1), alive(2), check(3, true, "left", SECS(11))];
    assert_eq!(plan(&left, &autopilot(0)), NO);
    let slow = [alive(1), alive(2), check(3, true, "alive", SECS(60))];
    assert_eq!(plan(&slow, &autopilot(0)), NO);
    // One gossip pruned or reaped is as dead as a failed one, and waits as
    // long (raft safety Q6).
    let pruned = |secs| [alive(1), alive(2), check(3, true, "none", SECS(secs))];
    assert_eq!(plan(&pruned(11), &autopilot(0)), [3]);
    assert_eq!(plan(&pruned(10), &autopilot(0)), NO);
    // Neither goes while it answers Raft, or did within the stabilization
    // time: our gossip may be the one that knows too little.
    let quick = AutopilotConfig {
        server_stabilization_time: 0,
        ..autopilot(0)
    };
    let nano = Duration::from_nanos(1);
    for status in ["none", "failed"] {
        for (cfg, edge) in [(autopilot(0), SECS(10)), (quick, SECS(2))] {
            let mut answers = check(3, true, status, SECS(60));
            answers.server.last_contact = Some(edge);
            assert_eq!(plan(&[alive(1), alive(2), answers.clone()], &cfg), NO);
            answers.server.last_contact = Some(edge + nano);
            assert_eq!(plan(&[alive(1), alive(2), answers], &cfg), [3]);
        }
    }
    // Another server took over 3's address, as a voter or a learner: the
    // answers are the new one's.
    for voter in [true, false] {
        let mut old = check(3, true, "none", SECS(60));
        old.server.last_contact = Some(Duration::ZERO);
        let mut new = check(4, voter, "alive", Duration::ZERO);
        new.server.address.clone_from(&old.server.address);
        assert_eq!(plan(&[alive(1), alive(2), old, new], &autopilot(0)), [3]);
    }
    // The leader counts as up whatever its own row says.
    let me = check(1, true, "alive", SECS(60));
    assert_eq!(plan(&[me, alive(2), dead(3, 11)], &autopilot(0)), [3]);
    // Of two voters a dead one stays: the joint configuration would need
    // it to commit. The last never goes (MinQuorum 0 is one).
    assert_eq!(plan(&[alive(1), dead(2, 11)], &autopilot(0)), NO);
    assert_eq!(plan(&[dead(2, 11)], &autopilot(0)), NO);
    // Four voters with two dead: half healthy is no majority of the four.
    let four = [alive(1), alive(2), dead(3, 11), dead(4, 11)];
    assert_eq!(plan(&four, &autopilot(0)), NO);
    // A voter checked twice counts once.
    assert_eq!(plan(&[alive(1), alive(1), dead(2, 11)], &autopilot(0)), NO);
}

// req: RFT-005 (a learner that left or failed is removed at once, one that
// has been unhealthy for 5 minutes too (an alive server whose Raft port
// never answers), whatever the quorum; raft operations plan Q12)
#[test]
fn cleanup_gives_up_on_learners() {
    let none = &BTreeSet::new();
    let voters = [
        check(1, true, "alive", Duration::ZERO),
        check(2, true, "alive", Duration::ZERO),
    ];
    let with = |learner: Check| {
        let mut all = voters.to_vec();
        all.push(learner);
        plan_cleanup(&all, &autopilot(5), none, 1)
    };
    assert_eq!(with(check(4, false, "left", Duration::ZERO)), [4]);
    assert_eq!(with(check(4, false, "failed", Duration::ZERO)), [4]);
    assert_eq!(with(check(4, false, "alive", SECS(300))), NO);
    assert_eq!(with(check(4, false, "alive", SECS(301))), [4]);
    assert_eq!(with(check(4, false, "alive", Duration::ZERO)), NO);
    assert_eq!(LEARNER_GIVE_UP, SECS(300));
    // A learner the reconcile just readdressed stays.
    let all = [voters[0].clone(), check(4, false, "failed", Duration::ZERO)];
    assert_eq!(
        plan_cleanup(&all, &autopilot(0), &BTreeSet::from([4]), 1),
        NO
    );
    // Off, nothing.
    let off = AutopilotConfig {
        cleanup_dead_servers: false,
        ..autopilot(0)
    };
    let all = [voters[0].clone(), check(4, false, "left", Duration::ZERO)];
    assert_eq!(plan_cleanup(&all, &off, none, 1), NO);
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
    let agents = three_in(&dirs).await;
    (dirs, agents)
}

/// [`three`] over `dirs`.
async fn three_in(dirs: &[tempfile::TempDir; 3]) -> Vec<Agent> {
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
    agents
}

/// The JSON at `path`; null when `agent` answers something else, as the
/// status routes do after 5 s without a leader.
async fn polled(agent: &Agent, path: &str) -> serde_json::Value {
    let r = request(agent.http_addr, "GET", path, "").await;
    serde_json::from_str(body(&r)).unwrap_or_default()
}

/// What `agent` reports as the leader and its sorted peers; nothing while
/// it has no leader.
async fn view(agent: &Agent) -> (String, Vec<String>) {
    let leader = polled(agent, "/v1/status/leader").await;
    let peers = polled(agent, "/v1/status/peers").await;
    let mut peers: Vec<String> = peers
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| p.as_str().unwrap().to_owned())
        .collect();
    peers.sort();
    (leader.as_str().unwrap_or_default().to_owned(), peers)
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

// req: RFT-002, RFT-004 (raft safety Q1: a bootstrapper that crashed between
// storing its group's ID and initializing the group gossips no group when it
// is back, so the group still forms, also when it is no longer the lowest)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_file_of_a_crashed_bootstrap_stops_no_other() {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let server = dirs[0].path().join("server");
    std::fs::create_dir(&server).unwrap();
    drop(RedbLogStore::<TypeConfig>::open(server.join("raft.db")).unwrap());
    std::fs::write(server.join("raft-group"), format!("{:032x}\n", 7)).unwrap();
    std::fs::write(server.join("node-id"), Uuid::max().to_string()).unwrap();
    let agents = three_in(&dirs).await;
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

/// Restarts server `name` from `dir` on RPC port `rpc` (0: a new one),
/// joining `join`.
async fn restart(name: &str, dir: &std::path::Path, rpc: u16, join: SocketAddr) -> Agent {
    let ports = Ports {
        rpc,
        ..Ports::ephemeral()
    };
    let args = args(name, dir, Some(join));
    once_closed(|| Agent::start(&args, ports, rng())).await
}

// req: RFT-004 (with one of three servers stopped the leader still commits;
// the stopped one catches up after its restart)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_of_three_servers_keep_committing() {
    let (dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    agents.remove(f).stop().await.unwrap();
    let leader = agents
        .iter()
        .position(|a| a.raft_log().raft().metrics().borrow().state.is_leader())
        .expect("still a leader");
    register(&agents[leader], "two-of-three").await;
    for agent in &agents {
        has_job(agent, "two-of-three", 5).await;
    }
    let name = ["a", "b", "c"][f];
    let back = restart(name, dirs[f].path(), 0, agents[leader].serf_addr()).await;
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
    agents.remove(lowest).stop().await.unwrap();
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "while-down").await;
    let name = ["a", "b", "c"][lowest];
    let back = restart(name, dirs[lowest].path(), 0, agents[leader].serf_addr()).await;
    agents.push(back);
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    has_job(&agents[2], "while-down", 15).await;
    stop_all(agents).await;
}

// --- Crashes ---

/// Crashes a follower of `agents`, without a leave; its index, its
/// ports (HTTP ones are new on a restart), and the leader's index among
/// the rest.
async fn crash_a_follower(agents: &mut Vec<Agent>) -> (usize, Ports, usize) {
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let leader_rpc = agents[leader].rpc_addr();
    let f = follower(leader);
    let crashed = agents.remove(f);
    let ports = Ports {
        rpc: crashed.rpc_addr().port(),
        serf: crashed.serf_addr().port(),
        http: 0,
    };
    crashed.crash().await;
    let leader = agents
        .iter()
        .position(|a| a.rpc_addr() == leader_rpc)
        .unwrap();
    (f, ports, leader)
}

// req: RFT-004 (one of three servers crashes without leaving: a write on
// the leader still commits within 5 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_does_not_stop_writes() {
    let (_dirs, mut agents) = three().await;
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    tokio::time::timeout(Duration::from_secs(5), register(&agents[leader], "crashed"))
        .await
        .expect("the write commits within 5 s");
    for agent in &agents {
        has_job(agent, "crashed", 5).await;
    }
    stop_all(agents).await;
}

// req: RFT-004 (a crashed server that comes back on its RPC and serf
// address rejoins, catches up and is alive in gossip again)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_rejoins_on_the_same_address() {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    register(&agents[leader], "while-crashed").await;
    let join = agents[leader].serf_addr();
    // Gossip takes the crashed member back at its serf address.
    let args = args(["a", "b", "c"][f], dirs[f].path(), Some(join));
    let back = once_closed(|| Agent::start(&args, ports, rng())).await;
    has_job(&back, "while-crashed", 15).await;
    let id = uuid_of(&back);
    agents.push(back);
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while gossip_status(&agents[leader], &id).await != "alive" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the rejoined member is alive");
    stop_all(agents).await;
}

/// Crashes a follower of three and brings it back on a new RPC port, with
/// a write while it is down when `behind`; asserts that within 15 s every
/// server lists the new address and a write reaches it there.
async fn readdressed(behind: bool) {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    if behind {
        register(&agents[leader], "while-moving").await;
    }
    let join = agents[leader].serf_addr();
    // Gossip takes the crashed member back only at its serf address.
    let moved = Ports { rpc: 0, ..ports };
    let args = args(["a", "b", "c"][f], dirs[f].path(), Some(join));
    let back = once_closed(|| Agent::start(&args, moved, rng())).await;
    assert_ne!(back.rpc_addr().port(), ports.rpc);
    agents.push(back);
    // Every server lists the new address, the leader's configuration too.
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    register(&agents[leader], "readdressed").await;
    has_job(&agents[2], "readdressed", 5).await;
    stop_all(agents).await;
}

// req: RFT-004 (a crashed server that comes back on a new RPC port is
// readdressed within 15 s, and writes reach it there; with a current log it
// wins an election first and, as the leader, removes itself)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_back_on_a_new_port_is_readdressed() {
    readdressed(false).await;
}

// req: RFT-004 (a moved server whose log is behind cannot win: the leader
// readdresses it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leader_readdresses_a_moved_server_behind_it() {
    readdressed(true).await;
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

/// `name`'s arguments for a group of its own (`-bootstrap-expect=1`).
fn lone(name: &str, dir: &std::path::Path, join: Option<SocketAddr>) -> AgentArgs {
    AgentArgs {
        bootstrap_expect: 1,
        ..args(name, dir, join)
    }
}

/// `name`'s arguments to join the group at `join`; it never bootstraps.
fn joiner(name: &str, dir: &std::path::Path, join: Option<SocketAddr>) -> AgentArgs {
    AgentArgs {
        bootstrap_expect: 0,
        ..args(name, dir, join)
    }
}

/// Waits up to 10 s until `agent` lists `name` in gossip with a
/// `ronin_group` tag.
async fn sees_grouped(agent: &Agent, name: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(agent, "/v1/agent/members").await;
            let seen = v["Members"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["Name"] == name && m["Tags"]["ronin_group"].is_string());
            if seen {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} is seen with its group"));
}

// req: RFT-004, WIRE-005 (raft safety Q3: two single-server groups of one
// region, gossip-joined: neither adds the other, and both keep their own
// leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_group_in_the_region_is_not_added() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let join = Some(a.serf_addr());
    let b = Agent::start(&lone("b", dirs[1].path(), join), Ports::ephemeral(), rng())
        .await
        .unwrap();
    sees_grouped(&a, "b.global").await;
    sees_grouped(&b, "a.global").await;
    // Three reconcile ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    for agent in [&a, &b] {
        formed(&[agent], 1).await;
        let config = json_at(agent, "/v1/operator/raft/configuration").await;
        assert_eq!(config["Servers"].as_array().unwrap().len(), 1, "{config}");
    }
    stop_all(vec![a, b]).await;
}

// req: RFT-002, RFT-004 (raft safety Q1: a group whose data directories
// hold no `raft-group`, as R2b left them, gets one ID on every server
// within 10 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_group_gets_an_id() {
    let (dirs, agents) = three().await;
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let files: Vec<_> = dirs
        .iter()
        .map(|d| d.path().join("server").join("raft-group"))
        .collect();
    let mut ports = Vec::new();
    for agent in agents {
        ports.push(Ports {
            rpc: agent.rpc_addr().port(),
            serf: agent.serf_addr().port(),
            http: 0,
        });
        agent.crash().await;
    }
    for file in &files {
        std::fs::remove_file(file).unwrap();
    }
    let mut agents = Vec::new();
    for (n, name) in ["a", "b", "c"].into_iter().enumerate() {
        let join = agents.first().map(Agent::serf_addr);
        let args = args(name, dirs[n].path(), join);
        agents.push(once_closed(|| Agent::start(&args, ports[n], rng())).await);
    }
    let stored = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let ids: Vec<_> = files
                .iter()
                .filter_map(|f| std::fs::read_to_string(f).ok())
                .collect();
            if ids.len() == 3 && ids.iter().all(|id| *id == ids[0]) {
                return ids[0].clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every server stores one group within 10 s");
    assert_eq!(stored.len(), 33, "{stored:?}");
    formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    // Each server gossips the group it took.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = json_at(&agents[0], "/v1/agent/members").await;
            let tagged = v["Members"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["Tags"]["ronin_group"] == stored.trim())
                .count();
            if tagged == 3 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every server gossips the group");
    stop_all(agents).await;
}

// req: RFT-002, RFT-004 (raft safety Q1: a server that lost its group file
// and comes back as the leader takes the ID its member gossips; it proposes
// no other)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_lost_its_group_takes_it_back() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let joiner = |join| joiner("b", dirs[1].path(), join);
    let b = Agent::start(&joiner(Some(a.serf_addr())), Ports::ephemeral(), rng())
        .await
        .unwrap();
    formed(&[&a, &b], 15).await;
    let raft = a.raft_log().raft().clone();
    raft.wait(Some(Duration::from_secs(15)))
        .metrics(
            |m| m.membership_config.membership().voter_ids().count() == 2,
            "b is a voter",
        )
        .await
        .unwrap();
    let file = dirs[0].path().join("server").join("raft-group");
    let ours = std::fs::read_to_string(&file).unwrap();
    let ports = [&a, &b].map(|agent| Ports {
        rpc: agent.rpc_addr().port(),
        serf: agent.serf_addr().port(),
        http: 0,
    });
    b.crash().await;
    // An entry only a holds: b cannot win the next election.
    let last = raft.metrics().borrow().last_log_index;
    let ignored = ronin_server::raft::Entry {
        kind: 200,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload: Vec::new(),
    };
    let _uncommitted = raft.client_write_ff(ignored).await.unwrap();
    raft.wait(Some(Duration::from_secs(5)))
        .metrics(|m| m.last_log_index > last, "a appends alone")
        .await
        .unwrap();
    a.crash().await;
    std::fs::remove_file(&file).unwrap();
    let b = joiner(None);
    let b = once_closed(|| Agent::start(&b, ports[1], rng())).await;
    let a = args("a", dirs[0].path(), Some(b.serf_addr()));
    let a = once_closed(|| Agent::start(&a, ports[0], rng())).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while std::fs::read_to_string(&file).ok().as_ref() != Some(&ours) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a stores the group it lost");
    assert_eq!(formed(&[&a, &b], 15).await, 0, "a leads");
    stop_all(vec![a, b]).await;
}

// req: RFT-002, RFT-004 (raft safety Q3: a leader without an ID that waits
// for a member gossip never shows neither adds an alive server of another
// group nor takes that group's ID; it still adds one without a Raft log)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_an_id_adds_no_grouped_server() {
    let dir = tempfile::tempdir().unwrap();
    let a = Agent::start(&lone("a", dir.path(), None), Ports::ephemeral(), rng())
        .await
        .unwrap();
    // A member nobody sees in gossip.
    let raft = a.raft_log().raft().clone();
    raft.add_learner(77, node(1), false).await.unwrap();
    let ports = Ports {
        rpc: a.rpc_addr().port(),
        serf: a.serf_addr().port(),
        http: 0,
    };
    a.crash().await;
    std::fs::remove_file(dir.path().join("server").join("raft-group")).unwrap();
    let grouped = ServerTags {
        raft: true,
        group: Some(BB.into()),
        ..tags(uuid(9), "global", Some(1), 1)
    };
    let theirs = raw_pool("theirs.global", grouped).await;
    let args = lone("a", dir.path(), None);
    let a = once_closed(|| Agent::start(&args, ports, rng())).await;
    theirs.join(&[a.serf_addr().to_string()]).await.unwrap();
    sees_grouped(&a, "theirs.global").await;
    // Three ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(a.raft_log().group().hex(), None);
    // One that has no Raft log yet is added: the reconcile does run.
    let fresh = raw_pool("fresh.global", tags(uuid(8), "global", Some(1), 1)).await;
    fresh.join(&[a.serf_addr().to_string()]).await.unwrap();
    let raft = a.raft_log().raft().clone();
    let added = raft
        .wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.membership_config.membership().get_node(&8).is_some(),
            "the fresh server is a member",
        )
        .await
        .unwrap();
    assert!(added.state.is_leader());
    let members = added.membership_config.membership().nodes();
    let ids: BTreeSet<u64> = members.map(|(id, _)| *id).collect();
    let me = Uuid::parse_str(&uuid_of(&a)).unwrap();
    assert_eq!(ids, BTreeSet::from([8, 77, raft_id(&me)]));
    assert_eq!(a.raft_log().group().hex(), None);
    fresh.shutdown().await;
    theirs.shutdown().await;
    a.stop().await.unwrap();
}

/// Two voters of a group without an ID, the leader first. It waits to name
/// the group for the learner 77, which gossip does not show (raft safety
/// Q1).
async fn unnamed_pair() -> ([tempfile::TempDir; 2], Agent, Agent) {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let mut a = Agent::start(&lone("a", dirs[0].path(), None), Ports::ephemeral(), rng())
        .await
        .unwrap();
    let b = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    let mut b = Agent::start(&b, Ports::ephemeral(), rng()).await.unwrap();
    formed(&[&a, &b], 15).await;
    let raft = a.raft_log().raft().clone();
    // Refused while b's promotion is under way.
    tokio::time::timeout(Duration::from_secs(5), async {
        while raft.add_learner(77, node(1), false).await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("77 is a learner");
    let last = raft.metrics().borrow().last_log_index;
    let held = b.raft_log().raft().clone();
    held.wait(Some(Duration::from_secs(5)))
        .metrics(|m| m.last_log_index >= last, "b holds the learner")
        .await
        .unwrap();
    let ports = [&a, &b].map(|agent| Ports {
        rpc: agent.rpc_addr().port(),
        serf: agent.serf_addr().port(),
        http: 0,
    });
    a.crash().await;
    b.crash().await;
    for dir in &dirs {
        std::fs::remove_file(dir.path().join("server").join("raft-group")).unwrap();
    }
    let args = lone("a", dirs[0].path(), None);
    a = once_closed(|| Agent::start(&args, ports[0], rng())).await;
    let args = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    b = once_closed(|| Agent::start(&args, ports[1], rng())).await;
    if formed(&[&a, &b], 15).await == 0 {
        (dirs, a, b)
    } else {
        (dirs, b, a)
    }
}

/// Two voters, `a` leading and `b`, where `b` joined with the autopilot
/// configuration `config`.
async fn pair(config: &str) -> ([tempfile::TempDir; 2], Agent, Agent) {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), Ports::ephemeral(), rng())
        .await
        .unwrap();
    configure(&a, config).await;
    let b = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    let b = Agent::start(&b, Ports::ephemeral(), rng()).await.unwrap();
    voters(&a, 2).await;
    (dirs, a, b)
}

/// Waits up to 10 s until `agent`'s Raft has exactly `n` voters, no change
/// under way.
async fn voters(agent: &Agent, n: usize) {
    let raft = agent.raft_log().raft().clone();
    raft.wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| {
                let config = m.membership_config.membership().get_joint_config();
                config.len() == 1 && config[0].len() == n
            },
            "the voters",
        )
        .await
        .unwrap();
}

// req: RFT-004 (raft safety Q4: only Raft contact decides whether a change
// can commit: with LastContactThreshold 0 no other server is healthy, and
// the second voter is promoted all the same)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_threshold_of_zero_blocks_no_change() {
    let (_dirs, a, b) = pair(&quick(true, 0).replace("200ms", "0s")).await;
    stop_all(vec![a, b]).await;
}

// req: RFT-004 (raft safety Q4: of two voters one leaves gracefully: it
// still answers Raft while it leaves, so the survivor removes it, leads
// alone and commits a write)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaving_voter_of_two_is_removed() {
    let (_dirs, a, b) = pair(&quick(true, 0)).await;
    b.stop().await.unwrap();
    voters(&a, 1).await;
    tokio::time::timeout(Duration::from_secs(5), register(&a, "alone"))
        .await
        .expect("the survivor commits alone");
    has_job(&a, "alone", 5).await;
    a.stop().await.unwrap();
}

// req: RFT-004 (raft safety Q4: of two voters one crashed and was forced to
// leave, so it does not answer Raft: its removal could never commit, so none
// starts, and the leader's loop goes on: it announces a group ID it learns
// afterwards)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_left_voter_of_two_starts_no_change() {
    let (_dirs, leader, follower) = unnamed_pair().await;
    let gone = uuid_of(&follower);
    let membership = || {
        let metrics = leader.raft_log().raft().metrics().borrow().clone();
        *metrics.membership_config.log_id()
    };
    let before = membership();
    let name = json_at(&follower, "/v1/agent/self").await["member"]["Name"].clone();
    follower.crash().await;
    failed(&leader, &gone, 15).await;
    let path = format!("/v1/agent/force-leave?node={}", name.as_str().unwrap());
    let r = request(leader.http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    tokio::time::timeout(Duration::from_secs(10), async {
        while gossip_status(&leader, &gone).await != "left" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the follower left");
    // Three ticks.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(leader.raft_log().join_group([0xaa; 16]));
    let me = json_at(&leader, "/v1/agent/self").await["member"]["Name"].clone();
    sees_grouped(&leader, me.as_str().unwrap()).await;
    assert_eq!(membership(), before, "no change started");
    leader.stop().await.unwrap();
}

// req: RFT-002, RFT-004 (raft safety Q5: a leader without a quorum queues
// one group entry, and no other while that one is uncommitted)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_without_quorum_queues_one_group_entry() {
    let (_dirs, leader, follower) = unnamed_pair().await;
    follower.crash().await;
    let raft = leader.raft_log().raft().clone();
    let before = raft.metrics().borrow().last_log_index.unwrap();
    // The learner shows up without an ID: nothing holds the naming back.
    let late = raw_pool("late.global", tags(uuid(77), "global", Some(1), 1)).await;
    late.join(&[leader.serf_addr().to_string()]).await.unwrap();
    raft.wait(Some(Duration::from_secs(10)))
        .metrics(|m| m.last_log_index > Some(before), "an entry is proposed")
        .await
        .unwrap();
    // Longer than the leader waits for it to commit.
    tokio::time::sleep(Duration::from_secs(13)).await;
    let metrics = raft.metrics().borrow().clone();
    assert!(metrics.state.is_leader());
    assert_eq!(metrics.last_log_index, Some(before + 1));
    assert_eq!(leader.raft_log().group().hex(), None);
    late.shutdown().await;
    leader.stop().await.unwrap();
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
/// and waits until the leader has added it as a learner, which never catches up.
async fn ghost(agents: &[Agent], leader: usize, id: Uuid) -> ServerPool {
    // Port 1 is closed and never handed out: at a freed one, a fresh server
    // of another test would be taken into this group.
    let ghost = raw_pool("ghost.global", tags(id, "global", Some(1), 1)).await;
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
    // openraft shows a membership before it is committed, and refuses the
    // next change until then.
    let raft = agents[leader].raft_log().raft().clone();
    let wait = raft.wait(Some(Duration::from_secs(10)));
    wait.metrics(
        |m| m.last_applied >= *m.membership_config.log_id(),
        "the learner is committed",
    )
    .await
    .unwrap();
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

// req: RFT-004, RFT-002 (raft safety Q3: a new server that stops during its
// first snapshot and is removed meanwhile has a vote but no membership: back
// again it still looks like a fresh server, and the leader adds it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_never_got_its_first_snapshot_is_added_again() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let a = Agent::start(&lone("a", dirs[0].path(), None), Ports::ephemeral(), rng())
        .await
        .unwrap();
    register(&a, "snapped").await;
    // The log no longer holds the membership.
    let raft = a.raft_log().raft().clone();
    raft.trigger().snapshot().await.unwrap();
    let wait = raft.wait(Some(Duration::from_secs(10)));
    let m = wait.metrics(|m| m.snapshot.is_some(), "a snapshot").await;
    let upto = m.unwrap().snapshot.unwrap().index;
    raft.trigger().purge_log(upto).await.unwrap();
    let wait = raft.wait(Some(Duration::from_secs(10)));
    wait.metrics(|m| m.purged.is_some(), "a purged log")
        .await
        .unwrap();
    let alone = joiner("b", dirs[1].path(), None);
    let b = Agent::start(&alone, Ports::ephemeral(), rng())
        .await
        .unwrap();
    // No snapshot can be stored, so the first one stops b's Raft.
    let snapshots = dirs[1].path().join("server/snapshots");
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"x").unwrap();
    let join = vec![a.serf_addr().to_string()];
    b.membership().join(join).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), b.halted())
        .await
        .expect("the snapshot reaches b");
    let id = uuid_of(&b);
    // Gossip takes the crashed member back at its serf address.
    let ports = Ports {
        rpc: b.rpc_addr().port(),
        serf: b.serf_addr().port(),
        http: 0,
    };
    b.crash().await;
    std::fs::remove_file(&snapshots).unwrap();
    failed(&a, &id, 15).await;
    // The leader's cleanup may be faster.
    let _ = remove_peer(&a, &id).await;
    assert_eq!(config_ids(&a).await, uuids(&[&a]));
    let args = joiner("b", dirs[1].path(), Some(a.serf_addr()));
    let b = once_closed(|| Agent::start(&args, ports, rng())).await;
    assert!(b.raft_log().raft().is_initialized().await.unwrap());
    formed(&[&a, &b], 30).await;
    has_job(&b, "snapped", 5).await;
    stop_all(vec![b, a]).await;
}

// req: RFT-004 (raft safety Q3: a server with a vote and no membership, left
// from a first snapshot that never ended, starts no group of its own though
// it is the lowest of enough candidates, gossips no `ronin_raft`, and joins
// the group that comes along)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_with_only_a_vote_waits_to_be_added() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let server = dirs[1].path().join("server");
    std::fs::create_dir_all(&server).unwrap();
    std::fs::write(server.join("node-id"), uuid(1).to_string()).unwrap();
    let mut store = RedbLogStore::<TypeConfig>::open(server.join("raft.db")).unwrap();
    store.save_vote(&Vote::new_committed(1, 9)).await.unwrap();
    drop(store);
    let voted = AgentArgs {
        bootstrap_expect: 2,
        ..args("b", dirs[1].path(), None)
    };
    let b = once_closed(|| Agent::start(&voted, Ports::ephemeral(), rng())).await;
    let other = raw_pool("other.global", tags(uuid(9), "global", Some(1), 1)).await;
    other.join(&[b.serf_addr().to_string()]).await.unwrap();
    // Three ticks with two candidates, itself the lowest.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let members = json_at(&b, "/v1/agent/members").await;
    let members = members["Members"].as_array().unwrap();
    assert_eq!(members.len(), 2, "{members:?}");
    for m in members {
        assert!(m["Tags"]["ronin_raft"].is_null(), "{m}");
    }
    let metrics = b.raft_log().raft().metrics().borrow().clone();
    assert_eq!(metrics.membership_config.membership().nodes().count(), 0);
    other.shutdown().await;
    let a = lone("a", dirs[0].path(), Some(b.serf_addr()));
    let a = Agent::start(&a, Ports::ephemeral(), rng()).await.unwrap();
    formed(&[&a, &b], 15).await;
    stop_all(vec![b, a]).await;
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

// req: WIRE-004 (a client's `X-Ronin-Forwarded` header is no mark: a
// follower forwards the write, and the leader applies it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_cannot_forge_the_forwarded_mark() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let r = request_with(
        agents[follower(leader)].http_addr,
        "PUT",
        "/v1/jobs",
        "X-Ronin-Forwarded: 1\r\n",
        &register_body("forged"),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    let r = request(agents[leader].http_addr, "GET", "/v1/job/forged", "").await;
    assert_eq!(status(&r), 200, "{r}");
    stop_all(agents).await;
}

// req: API-003, WIRE-004 (a follower's stale read carries the milliseconds
// since the leader last contacted it, its agent/self the same as a Go
// duration; a forwarded or leader-served read carries 0)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_reports_its_last_contact() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let contact = |r: &str| -> u64 { header(r, "x-nomad-lastcontact").parse().unwrap() };
    let r = request(agents[f].http_addr, "GET", "/v1/jobs?stale", "").await;
    assert!(contact(&r) < 1000, "{r}");
    let r = request(agents[f].http_addr, "GET", "/v1/jobs", "").await;
    assert_eq!(contact(&r), 0, "{r}");
    let r = request(agents[leader].http_addr, "GET", "/v1/jobs?stale", "").await;
    assert_eq!(contact(&r), 0, "{r}");
    let me = json_at(&agents[f], "/v1/agent/self").await;
    let text = me["stats"]["raft"]["last_contact"].as_str().unwrap();
    // Some time always passed since the last contact: never the leader's `0`.
    assert_ne!(text, "0");
    assert!(
        ronin_structs::duration::parse_go(text).is_some_and(|d| d < Duration::from_secs(1)),
        "{text}"
    );
    stop_all(agents).await;
}

// req: API-003, RFT-002 (raft safety Q7: a leader whose two followers crashed
// answers as a server without a leader, as recorded in `lost-quorum.json`:
// the 500 `No cluster leader` after 5 s, a stale read at once with an unknown
// leader and a growing last contact; with one follower back it leads again)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_lost_its_majority_answers_as_leaderless() {
    let (dirs, mut agents) = three().await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    register(&agents[leader], "kept").await;
    let lead = agents.remove(leader);
    agents.remove(0).crash().await;
    // Its last majority was at most this long ago.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let http = lead.http_addr;
    let contact = |r: &str| -> u64 { header(r, "x-nomad-lastcontact").parse().unwrap() };
    let stale = request(http, "GET", "/v1/job/kept?stale", "").await;
    assert_eq!(status(&stale), 200, "{stale}");
    assert_eq!(header(&stale, "x-nomad-knownleader"), "false");
    assert!(contact(&stale) >= 2000, "{stale}");
    let me = json_at(&lead, "/v1/agent/self").await;
    assert_eq!(me["stats"]["nomad"]["leader"], "false");
    let started = tokio::time::Instant::now();
    let body = register_body("lost");
    let answers = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            request(http, "GET", "/v1/jobs", ""),
            request(http, "GET", "/v1/jobs?index=1000&wait=1s", ""),
            request(http, "GET", "/v1/status/leader", ""),
            request(http, "GET", "/v1/status/peers", ""),
            request(http, "PUT", "/v1/jobs", &body),
        )
    });
    let (jobs, blocking, names, peers, write) = answers.await.expect("all are answered");
    assert!(started.elapsed() >= Duration::from_secs(5));
    for r in [jobs, blocking, names, peers, write] {
        assert_eq!(status(&r), 500, "{r}");
        assert!(r.ends_with("No cluster leader"), "{r}");
        assert!(!r.to_lowercase().contains("x-nomad-knownleader"), "{r}");
    }
    let later = request(http, "GET", "/v1/jobs?stale", "").await;
    assert!(contact(&later) >= contact(&stale) + 5000, "{later}");
    let args = args(["a", "b", "c"][f], dirs[f].path(), Some(lead.serf_addr()));
    let back = once_closed(|| Agent::start(&args, ports, rng())).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while status(&request(http, "GET", "/v1/jobs", "").await) != 200 {}
    })
    .await
    .expect("it has a majority again");
    let r = request(http, "GET", "/v1/jobs?stale", "").await;
    assert_eq!(header(&r, "x-nomad-knownleader"), "true", "{r}");
    assert_eq!(contact(&r), 0, "{r}");
    register(&lead, "found").await;
    has_job(&back, "found", 5).await;
    stop_all(vec![back, lead]).await;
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
        path_and_query: "/v1/jobs".into(),
        ..HttpRequest::default()
    };
    let reply = pool
        .call(&addr, METHOD_HTTP, &ronin_rpc::encode(&req).unwrap())
        .await
        .unwrap();
    let answer: HttpResponse = ronin_rpc::decode(&reply).unwrap();
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body, b"[]");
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

// --- remove-peer and transfer-leadership ---

/// The agent UUID of `agent`.
fn uuid_of(agent: &Agent) -> String {
    ronin::agent::read_or_create_node_id(agent.data_dir())
        .unwrap()
        .to_string()
}

/// The sorted agent UUIDs of `agents`.
fn uuids(agents: &[&Agent]) -> Vec<String> {
    let mut ids: Vec<String> = agents.iter().map(|a| uuid_of(a)).collect();
    ids.sort();
    ids
}

/// The sorted IDs of `agent`'s own Raft configuration.
async fn config_ids(agent: &Agent) -> Vec<String> {
    peer_rows(agent)
        .await
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

/// The body of the raw `response`.
fn body(response: &str) -> &str {
    response.split_once("\r\n\r\n").unwrap().1
}

/// The gossip status `agent` sees for the member with agent UUID `id`.
async fn gossip_status(agent: &Agent, id: &str) -> String {
    json_at(agent, "/v1/agent/members").await["Members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["Tags"]["id"] == id)
        .map(|m| m["Status"].as_str().unwrap().to_owned())
        .unwrap_or_default()
}

/// Asserts for `secs` that every one of `agents` keeps exactly `want` in
/// its Raft configuration.
async fn kept_out(agents: &[&Agent], want: &[String], secs: u64) {
    let until = tokio::time::Instant::now() + Duration::from_secs(secs);
    while tokio::time::Instant::now() < until {
        for agent in agents {
            assert_eq!(config_ids(agent).await, want, "{}", agent.rpc_addr());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// req: RFT-004 (remove-peer of a follower answers 200 with an empty body;
// the configuration lists two, and the removed server stays out for 30 s
// although it is alive in gossip)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_peer_takes_a_follower_out() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let f = follower(leader);
    let gone = uuid_of(&agents[f]);
    let path = format!("/v1/operator/raft/peer?id={gone}");
    let r = request(agents[leader].http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    assert_eq!(body(&r), "", "{r}");
    let rest: Vec<&Agent> = (0..3).filter(|i| *i != f).map(|i| &agents[i]).collect();
    let want = uuids(&rest);
    // Every remaining server applies the change.
    tokio::time::timeout(Duration::from_secs(5), async {
        for agent in &rest {
            while config_ids(agent).await != want {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .expect("the configuration lists two");
    assert_eq!(gossip_status(&agents[leader], &gone).await, "alive");
    kept_out(&rest, &want, 30).await;
    assert_eq!(gossip_status(&agents[leader], &gone).await, "alive");
    stop_all(agents).await;
}

// req: RFT-004 (remove-peer of the leader itself: the other two elect a
// leader among them and keep the removed server out)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_leader_elects_another() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let gone = uuid_of(&agents[leader]);
    let path = format!("/v1/operator/raft/peer?id={gone}");
    let r = request(agents[leader].http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let rest: Vec<&Agent> = (0..3)
        .filter(|i| *i != leader)
        .map(|i| &agents[i])
        .collect();
    formed(&rest, 15).await;
    kept_out(&rest, &uuids(&rest), 10).await;
    stop_all(agents).await;
}

/// Removes peer `id` through `agent`, which must answer within 15 s.
async fn remove_peer(agent: &Agent, id: &str) -> String {
    let path = format!("/v1/operator/raft/peer?id={id}");
    let answer = request(agent.http_addr, "DELETE", &path, "");
    tokio::time::timeout(Duration::from_secs(15), answer)
        .await
        .expect("remove-peer answers")
}

// req: RFT-004 (raft safety Q4, Q5: with one of three voters dead, removing
// the other follower would leave no healthy majority: the provisional 500,
// and nothing changes; removing the dead one is 200)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_peer_without_a_healthy_majority_is_refused() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let all = uuids(&agents.iter().collect::<Vec<_>>());
    let dead = uuid_of(&agents[follower(leader)]);
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    failed(&agents[leader], &dead, 15).await;
    let other = uuid_of(&agents[1 - leader]);
    let r = remove_peer(&agents[leader], &other).await;
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(
        body(&r),
        format!("removing {other} would leave no healthy majority")
    );
    assert_eq!(config_ids(&agents[leader]).await, all);
    let r = remove_peer(&agents[leader], &dead).await;
    assert_eq!(status(&r), 200, "{r}");
    stop_all(agents).await;
}

// req: RFT-004 (raft safety Q5: a removal that does not commit within 10 s
// is the provisional 500: both followers just crashed, and the leader does
// not know yet)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remove_peer_that_does_not_commit_times_out() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let leader = agents.remove(leader);
    let gone = uuid_of(&agents[0]);
    for agent in agents {
        agent.crash().await;
    }
    let start = std::time::Instant::now();
    let r = remove_peer(&leader, &gone).await;
    assert!(start.elapsed() >= Duration::from_secs(10));
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), "the membership change did not commit within 10s");
    leader.stop().await.unwrap();
}

// req: RFT-004 (removing the only voter is the recorded 500, and nothing
// changes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_last_voter_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let one = AgentArgs {
        bootstrap_expect: 1,
        ..args("one", dir.path(), None)
    };
    let agent = Agent::start(&one, Ports::ephemeral(), rng()).await.unwrap();
    let me = uuid_of(&agent);
    let path = format!("/v1/operator/raft/peer?id={me}");
    let r = request(agent.http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), "need at least one voter in configuration: {[]}");
    assert_eq!(config_ids(&agent).await, [me]);
    agent.stop().await.unwrap();
}

/// Waits up to 10 s until every one of `agents` names `leader`'s RPC
/// address as the leader.
async fn all_follow(agents: &[Agent], leader: SocketAddr) {
    let want = leader.to_string();
    let followed = tokio::time::timeout(Duration::from_secs(10), async {
        for agent in agents {
            while polled(agent, "/v1/status/leader").await != want.as_str() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await;
    if followed.is_err() {
        let mut views = Vec::new();
        for agent in agents {
            views.push(polled(agent, "/v1/status/leader").await);
        }
        panic!("every server follows {want} within 10 s: {views:?}");
    }
}

// req: RFT-004 (transfer-leadership to a follower answers `Noop: false`
// from the old leader to the target, and every server follows the target)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_leadership_moves_the_leader() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let t = follower(leader);
    let path = format!(
        "/v1/operator/raft/transfer-leadership?id={}",
        uuid_of(&agents[t])
    );
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let v: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    let end =
        |a: &Agent| serde_json::json!({"Address": a.rpc_addr().to_string(), "ID": uuid_of(a)});
    assert_eq!(
        v,
        serde_json::json!({
            "Err": null,
            "From": end(&agents[leader]),
            "Noop": false,
            "To": end(&agents[t]),
        })
    );
    all_follow(&agents, agents[t].rpc_addr()).await;
    stop_all(agents).await;
}

// req: RFT-004 (a transfer to a learner is refused, and the leader stays;
// provisional text, plan Q7; remove-peer takes the learner out)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_to_a_learner_is_refused() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let id = Uuid::new_v4();
    let ghost = ghost(&agents, leader, id).await;
    let path = format!("/v1/operator/raft/transfer-leadership?id={id}");
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), format!("server {id} is not a voter"));
    all_follow(&agents, agents[leader].rpc_addr()).await;
    let path = format!("/v1/operator/raft/peer?id={id}");
    let r = request(agents[leader].http_addr, "DELETE", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let refs: Vec<&Agent> = agents.iter().collect();
    kept_out(&[&agents[leader]], &uuids(&refs), 3).await;
    ghost.shutdown().await;
    stop_all(agents).await;
}

/// An RPC session router that drops every call: it answers `nil`, and an
/// election it is asked for never starts.
#[derive(Clone)]
struct Mute;

impl kiyome_rpc::Router for Mute {
    fn call(
        &self,
        _: String,
        _: Vec<u8>,
        _: SocketAddr,
    ) -> impl Future<Output = kiyome_rpc::Reply> + Send {
        std::future::ready(Ok(vec![0xc0]))
    }
}

/// A Raft voter outside any agent: its log, served on its RPC port with
/// [`Mute`], and its gossip pool.
struct MuteVoter {
    log: Arc<ronin_server::raft::RaftLog>,
    stop: CancellationToken,
    served: tokio::task::JoinHandle<()>,
    pool: ServerPool,
    _dir: tempfile::TempDir,
}

/// Joins a [`MuteVoter`] with agent UUID `id` to `agents[leader]`, and
/// waits until the leader made it a voter.
async fn mute_voter(agents: &[Agent], leader: usize, id: Uuid) -> MuteVoter {
    use ronin_server::raft::{LogDeps, RaftLog, RaftLogConfig, serve_rpc};
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let env = env();
    let clock: Arc<dyn kiyome_core::Clock> = Arc::new(kiyome_core::SystemClock::new());
    let leader_handle = ronin_server::LeaderHandle::new(
        ronin_server::Leader::new(ronin_server::LeaderConfig::default(), &env),
        Arc::clone(&clock),
    );
    let (log, _) = RaftLog::open(
        RaftLogConfig {
            data_dir: dir.path().to_path_buf(),
            node: raft_id(&id),
            addr: addr.to_string(),
            ..RaftLogConfig::default()
        },
        LogDeps {
            leader: leader_handle,
            clock,
            ids: Arc::new(kiyome_core::RandomIdGen),
            events: Arc::new(ronin_server::events::EventBroker::new(
                ronin_server::events::BUFFER_FRAMES,
            )),
            limits: ronin_fsm::Limits::DEFAULT,
        },
    )
    .await
    .unwrap();
    let stop = CancellationToken::new();
    let served = serve_rpc(listener, &log, Mute, stop.clone());
    let pool = raw_pool("mute.global", tags(id, "global", Some(1), addr.port())).await;
    pool.join(&[agents[leader].serf_addr().to_string()])
        .await
        .unwrap();
    let voter = serde_json::json!(id.to_string());
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let v = json_at(&agents[leader], "/v1/operator/raft/configuration").await;
            if v["Servers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["ID"] == voter && s["Voter"] == true)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the leader makes it a voter");
    MuteVoter {
        log,
        stop,
        served,
        pool,
        _dir: dir,
    }
}

// req: RFT-004 (a transfer whose target never starts an election is the
// 500 `leadership transfer to <id> timed out` after 10 s, and the leader
// stays; provisional text, plan Q7)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_that_does_not_happen_times_out() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let id = Uuid::new_v4();
    let mute = mute_voter(&agents, leader, id).await;
    let path = format!("/v1/operator/raft/transfer-leadership?id={id}");
    let start = std::time::Instant::now();
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    let took = start.elapsed();
    assert_eq!(status(&r), 500, "{r}");
    assert_eq!(body(&r), format!("leadership transfer to {id} timed out"));
    assert!(
        took >= Duration::from_secs(10) && took < Duration::from_secs(15),
        "{took:?}"
    );
    all_follow(&agents, agents[leader].rpc_addr()).await;
    stop_all(agents).await;
    mute.stop.cancel();
    let _ = mute.served.await;
    mute.log.shutdown().await;
    mute.pool.shutdown().await;
}

// --- Autopilot ---

/// PUTs the autopilot configuration `config` (JSON) through `agent`.
async fn configure(agent: &Agent, config: &str) {
    let path = "/v1/operator/autopilot/configuration";
    let r = request(agent.http_addr, "PUT", path, config).await;
    assert_eq!(body(&r), "true", "{r}");
}

/// The fresh configuration with `CleanupDeadServers` `cleanup`,
/// `ServerStabilizationTime` 1 s, and `MinQuorum` `min_quorum`.
fn quick(cleanup: bool, min_quorum: u64) -> String {
    format!(
        r#"{{"CleanupDeadServers": {cleanup}, "LastContactThreshold": "200ms",
            "MaxTrailingLogs": 250, "MinQuorum": {min_quorum},
            "ServerStabilizationTime": "1s"}}"#
    )
}

/// Waits up to `secs` until `agent`'s autopilot health satisfies `ok`;
/// that health.
async fn health_until(
    agent: &Agent,
    secs: u64,
    ok: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    let path = "/v1/operator/autopilot/health";
    let found = tokio::time::timeout(Duration::from_secs(secs), async {
        loop {
            let v = json_at(agent, path).await;
            if ok(&v) {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if let Ok(v) = found {
        return v;
    }
    panic!("not within {secs} s: {}", json_at(agent, path).await)
}

/// The row of server `id` in `health`.
fn row<'a>(health: &'a serde_json::Value, id: &str) -> &'a serde_json::Value {
    health["Servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["ID"] == id)
        .unwrap_or_else(|| panic!("no row {id}: {health}"))
}

// req: RFT-005 (three servers in contact are all healthy: each row alive,
// in contact within LastContactThreshold, and the cluster tolerates one
// failure; a follower answers through the leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_reports_every_server() {
    let (_dirs, agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    let v = health_until(&agents[follower(leader)], 10, |v| v["Healthy"] == true).await;
    assert_eq!(v["FailureTolerance"], 1, "{v}");
    assert_eq!(v["Leader"], uuid_of(&agents[leader]), "{v}");
    let mut voters: Vec<String> = v["Voters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap().to_owned())
        .collect();
    voters.sort();
    assert_eq!(voters, uuids(&agents.iter().collect::<Vec<_>>()));
    for agent in &agents {
        let r = row(&v, &uuid_of(agent));
        assert_eq!(r["SerfStatus"], "alive", "{v}");
        assert_eq!(r["Healthy"], true, "{v}");
        let contact = r["LastContact"].as_str().unwrap();
        let nanos = ronin_structs::duration::parse_go_signed(contact).unwrap();
        assert!((0..200_000_000).contains(&nanos), "{v}");
    }
    assert_eq!(row(&v, &uuid_of(&agents[leader]))["LastContact"], "0s");
    stop_all(agents).await;
}

// req: RFT-005 (a crashed server turns unhealthy within 20 s: its row
// failed and unhealthy, the cluster unhealthy and tolerating no failure)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_server_turns_unhealthy() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let gone = uuid_of(&agents[follower(leader)]);
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    let v = health_until(&agents[leader], 20, |v| {
        row(v, &gone)["SerfStatus"] == "failed"
    })
    .await;
    assert_eq!(row(&v, &gone)["Healthy"], false, "{v}");
    assert_eq!(v["Healthy"], false, "{v}");
    assert_eq!(v["FailureTolerance"], 0, "{v}");
    stop_all(agents).await;
}

/// Waits up to `secs` until `agent` sees member `id` as failed in gossip.
async fn failed(agent: &Agent, id: &str, secs: u64) {
    tokio::time::timeout(Duration::from_secs(secs), async {
        while gossip_status(agent, id).await != "failed" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the crashed member fails in gossip");
}

// req: RFT-005 (with ServerStabilizationTime lowered, the leader removes
// the crashed server: two voters remain, healthy, and writes commit)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autopilot_removes_a_dead_server_and_keeps_quorum() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(true, 0)).await;
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    let want = uuids(&agents.iter().collect::<Vec<_>>());
    tokio::time::timeout(Duration::from_secs(20), async {
        for agent in &agents {
            while config_ids(agent).await != want {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    })
    .await
    .expect("the dead server leaves the configuration");
    let v = health_until(&agents[leader], 5, |v| v["Healthy"] == true).await;
    assert_eq!(v["Voters"].as_array().unwrap().len(), 2, "{v}");
    assert_eq!(v["FailureTolerance"], 0, "{v}");
    register(&agents[leader], "after-cleanup").await;
    for agent in &agents {
        has_job(agent, "after-cleanup", 5).await;
    }
    stop_all(agents).await;
}

/// Crashes a follower of three with cleanup `on` and `min_quorum`, and
/// asserts that the configuration keeps all three for 5 s after the
/// crashed server failed in gossip.
async fn dead_server_stays(on: bool, min_quorum: u64) {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(on, min_quorum)).await;
    let all = uuids(&agents.iter().collect::<Vec<_>>());
    let gone = uuid_of(&agents[follower(leader)]);
    let (_, _, leader) = crash_a_follower(&mut agents).await;
    failed(&agents[leader], &gone, 15).await;
    kept_out(&agents.iter().collect::<Vec<_>>(), &all, 5).await;
    stop_all(agents).await;
}

// req: RFT-005 (with MinQuorum 3, the crashed server of three stays)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autopilot_respects_min_quorum() {
    dead_server_stays(true, 3).await;
}

// req: RFT-005 (with CleanupDeadServers off, the crashed server stays)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cleanup_off_keeps_dead_servers() {
    dead_server_stays(false, 0).await;
}

// req: RFT-005 (raft safety Q6: a dead voter that gossip pruned, so its
// status is `none`, is cleaned up like a failed one)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pruned_dead_voter_is_cleaned_up() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(false, 0)).await;
    let gone = uuid_of(&agents[follower(leader)]);
    let (f, _, leader) = crash_a_follower(&mut agents).await;
    failed(&agents[leader], &gone, 15).await;
    let path = format!(
        "/v1/agent/force-leave?node={}.global&prune=1",
        ["a", "b", "c"][f]
    );
    let r = request(agents[leader].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    tokio::time::timeout(Duration::from_secs(10), async {
        for agent in &agents {
            while !gossip_status(agent, &gone).await.is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .expect("gossip forgets the pruned member");
    configure(&agents[leader], &quick(true, 0)).await;
    let want = uuids(&agents.iter().collect::<Vec<_>>());
    tokio::time::timeout(Duration::from_secs(20), async {
        while config_ids(&agents[leader]).await != want {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the pruned server leaves the configuration");
    stop_all(agents).await;
}

/// Starts an empty server with the name `n` had among [`three`] on its
/// `ports`, joining `leader`; its data directory.
async fn replace(
    agents: &mut Vec<Agent>,
    n: usize,
    ports: Ports,
    leader: usize,
) -> tempfile::TempDir {
    let empty = tempfile::tempdir().unwrap();
    let join = Some(agents[leader].serf_addr());
    let args = args(["a", "b", "c"][n], empty.path(), join);
    agents.push(once_closed(|| Agent::start(&args, ports, rng())).await);
    empty
}

// req: RFT-002 (a crashed follower the leader has replicated to comes back
// with an empty data directory at its address: it does not answer for the old
// ID, whose log would seem to have shrunk, which panics a debug build's
// leader; the leader goes on in its term, and the group ends with three
// voters)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_replaced_at_its_address_leaves_the_leader_running() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    // Off until the new server has joined: the old ID must still be there.
    configure(&agents[leader], &quick(false, 0)).await;
    let (f, ports, leader) = crash_a_follower(&mut agents).await;
    let term = |agent: &Agent| agent.raft_log().raft().metrics().borrow().current_term;
    let before = term(&agents[leader]);
    let _empty = replace(&mut agents, f, ports, leader).await;
    voters(&agents[leader], 4).await;
    register(&agents[leader], "replaced").await;
    configure(&agents[leader], &quick(true, 0)).await;
    let refs: Vec<&Agent> = agents.iter().collect();
    assert_eq!(formed(&refs, 20).await, leader);
    assert_eq!(term(&agents[leader]), before);
    assert_eq!(config_ids(&agents[leader]).await, uuids(&refs));
    for agent in &agents {
        has_job(agent, "replaced", 5).await;
    }
    stop_all(agents).await;
}

// req: RFT-005 (raft safety Q4, Q6: a crashed voter that comes back with an
// empty data directory at its old address is a new server; contact is known
// by address, and the old ID is cleaned up all the same)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_replaced_at_its_address_is_cleaned_up() {
    let (_dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    // Off until the new server has joined: the old ID must still be there.
    configure(&agents[leader], &quick(false, 0)).await;
    let (f, ports, old) = crash_a_follower(&mut agents).await;
    // The next leader has replicated nothing to the crashed server yet.
    let leader = follower(old);
    let to = uuid_of(&agents[leader]);
    let path = format!("/v1/operator/raft/transfer-leadership?id={to}");
    let r = request(agents[old].http_addr, "PUT", &path, "").await;
    assert_eq!(status(&r), 200, "{r}");
    let _empty = replace(&mut agents, f, ports, leader).await;
    voters(&agents[leader], 4).await;
    configure(&agents[leader], &quick(true, 0)).await;
    let refs: Vec<&Agent> = agents.iter().collect();
    let leader = formed(&refs, 20).await;
    assert_eq!(config_ids(&agents[leader]).await, uuids(&refs));
    stop_all(agents).await;
}

// req: RFT-005 (raft safety Q6: three servers restarted without anyone to
// join know nobody in gossip, but Raft reconnects them: none is cleaned up)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servers_alone_in_gossip_stay_voters() {
    let (dirs, mut agents) = three().await;
    let leader = formed(&agents.iter().collect::<Vec<_>>(), 15).await;
    configure(&agents[leader], &quick(true, 0)).await;
    let mut ports = Vec::new();
    for agent in agents.drain(..) {
        ports.push(Ports {
            rpc: agent.rpc_addr().port(),
            serf: 0,
            http: 0,
        });
        agent.crash().await;
    }
    for (n, name) in ["a", "b", "c"].into_iter().enumerate() {
        let args = args(name, dirs[n].path(), None);
        agents.push(once_closed(|| Agent::start(&args, ports[n], rng())).await);
    }
    let refs: Vec<&Agent> = agents.iter().collect();
    formed(&refs, 15).await;
    // Every server's row but its own is unhealthy all along.
    tokio::time::sleep(Duration::from_secs(20)).await;
    let leader = formed(&refs, 5).await;
    let members = json_at(&agents[leader], "/v1/agent/members").await;
    assert_eq!(members["Members"].as_array().unwrap().len(), 1, "{members}");
    let voters = peer_rows(&agents[leader]).await.len();
    assert_eq!(voters, 3);
    stop_all(agents).await;
}
