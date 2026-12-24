//! What a leader plans for its Raft group: candidates, bootstrap, reconcile
//! and dead-server cleanup, without agents (RFT-004, WIRE-005; raft cluster
//! plan Q9, Q10, Q12).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kiyome_raft::openraft::BasicNode;
use ronin::cluster::{
    self, FINISHING, HOLD_BACK, HoldBack, LEARNER_GIVE_UP, Naming, Reconcile, bootstrapper,
    candidates, foreign, formed_group, name_group, names, other_groups,
};
use ronin_gossip::{MemberStatus, SerfMember, ServerTags, raft_id};
use ronin_http::raft::Check;
use ronin_structs::autopilot::AutopilotConfig;
use uuid::Uuid;

#[path = "support/pool.rs"]
mod pool;

use pool::{BB, node, raw_pool, tags, uuid};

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
            finish: false,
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
            finish: false,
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
        finish: false,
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

// req: RFT-004 (a joint configuration an earlier leader left behind is ended
// by a change of its own once no other change of the voters does it, while a
// majority of its last set is up; neither a learner readdressed nor a
// readdress that is withheld is such a change)
#[test]
fn a_joint_configuration_left_behind_is_finished() {
    let none = BTreeSet::new();
    let nodes = members(&[1, 2, 3, 4]);
    let sets = [&[1, 2, 3, 4][..], &[1, 2, 3]].map(|s| s.iter().copied().collect());
    let plan = |configs: &[BTreeSet<u64>], new: Option<u64>, left: &[u64], up: &[u64]| {
        let mut cands = nodes.clone();
        cands.retain(|id, _| !left.contains(id));
        cands.extend(new.map(|id| (id, node(1))));
        let cands: Vec<_> = cands.into_iter().collect();
        let up = up.iter().copied().collect();
        let up = (&up, 1);
        let (mut plan, mut refused) =
            cluster::plan_reconcile(&nodes, configs, &none, &cands, left, &none, up);
        refused.extend(plan.finish_joint(&nodes, configs, &cands, up));
        (plan, refused)
    };
    let finish = Reconcile {
        finish: true,
        ..Reconcile::default()
    };
    assert_eq!(plan(&sets, None, &[], &[1, 2]), (finish, vec![]));
    // Only 1 of the last set is up: the entry could not commit.
    assert_eq!(
        plan(&sets, None, &[], &[1, 4]),
        (Reconcile::default(), vec![(1, FINISHING)])
    );
    // A removal ends it, also one of a voter only the first set still has.
    for left in [3, 4] {
        let (plan, _) = plan(&sets, None, &[left], &[1, 2, 3]);
        assert_eq!((plan.remove, plan.finish), (vec![left], false));
    }
    // One the guard refuses does not, nor does a learner added.
    let (refused, _) = plan(&sets, None, &[2], &[1, 2]);
    assert_eq!((refused.remove, refused.finish), (vec![], true));
    let (added, _) = plan(&sets, Some(5), &[], &[1, 2]);
    assert_eq!((added.add.len(), added.finish), (1, true));
    // A member that moved: 3 is a voter, 5 a learner.
    let nodes = members(&[1, 2, 3, 5]);
    let moves = |id, group, up: &[u64]| {
        let mut cands = nodes.clone();
        cands.insert(id, node(9));
        let cands: Vec<_> = cands.into_iter().collect();
        let up = up.iter().copied().collect();
        let up = (&up, 1);
        let (mut plan, _) = cluster::plan_reconcile(&nodes, &sets, &none, &cands, &[], &none, up);
        plan.withhold_joined(&[], "global", group);
        let refused = plan.finish_joint(&nodes, &sets, &cands, up);
        (plan.readdress.len(), plan.finish, refused)
    };
    let all = [1, 2, 3, 5];
    assert_eq!(moves(3, Some(AA), &all), (1, false, vec![]));
    assert_eq!(moves(5, Some(AA), &all), (1, true, vec![]));
    assert_eq!(moves(3, None, &all), (0, true, vec![]));
    // 3 answered at its old address: only 1 is up.
    assert_eq!(moves(3, None, &[1, 3]), (0, false, vec![(1, FINISHING)]));
    // A learner promoted ends it.
    let (caught_up, up) = (BTreeSet::from([5]), BTreeSet::from(all));
    let (cands, up): (Vec<_>, _) = (nodes.clone().into_iter().collect(), (&up, 1));
    let (mut plan, _) = cluster::plan_reconcile(&nodes, &sets, &caught_up, &cands, &[], &none, up);
    assert_eq!(plan.finish_joint(&nodes, &sets, &cands, up), []);
    assert_eq!((plan.promote, plan.finish), (vec![5], false));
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
