//! Servers form one Raft group through the server gossip pool (spec 05
//! RFT-004; ADR-0017, WIRE-005; raft cluster plan Q9, Q10).
//!
//! A **candidate** is an `alive` member of [`ServerPool::servers`] in our
//! region that carries the ronin marker tag; its Raft ID comes from its `id`
//! tag ([`raft_id`]), its address from its `rpc_addr` and `port` tags.
//! [`run_cluster`] looks at the pool once a second:
//!
//! - **Bootstrap.** While this server's Raft is not initialized and it
//!   expects peers (`-bootstrap-expect` above 0), the lowest of at least
//!   that many candidates initializes the group with all of them
//!   ([`bootstrapper`]). A restart with existing state never bootstraps.
//!   Once its Raft is initialized, a server gossips `ronin_raft=1`; while a
//!   candidate does, a group has formed and nobody bootstraps another: a
//!   server started later waits for the leader to add it.
//! - **Reconcile.** While this server leads, it adds every candidate that
//!   is no member yet as a learner, without waiting for it; on a later tick
//!   it promotes the learner to a voter once the learner holds the latest
//!   membership entry. It removes every voter whose member `left`, unless
//!   an alive candidate carries the same ID (the server came back under
//!   another name), and never itself ([`plan_reconcile`]). A `failed`
//!   member stays. A server of our region without the marker, a Nomad
//!   server, is never added; it gets one warning line per name.
//!
//! A failed membership change is retried on the next tick and reported once
//! per peer until it succeeds.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Weak};
use std::time::Duration;

use kiyome_raft::openraft::{BasicNode, ChangeMembers, LogId, RaftMetrics};
use ronin_gossip::{MemberStatus, SerfMember, ServerPool, ServerTags, raft_id};
use ronin_server::Leadership;
use ronin_server::raft::RaftLog;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// How often the pool is looked at (plan Q9, Q10).
const TICK: Duration = Duration::from_secs(1);

/// The Raft ID of the server with `tags`; `None` for an `id` that is no
/// UUID.
fn id_of(tags: &ServerTags) -> Option<u64> {
    Uuid::parse_str(&tags.id).ok().map(|id| raft_id(&id))
}

/// The candidates among `servers` for a group in `region`, sorted by Raft
/// ID.
#[must_use]
pub fn candidates(servers: &[(SerfMember, ServerTags)], region: &str) -> Vec<(u64, BasicNode)> {
    let mut found: Vec<(u64, BasicNode)> = eligible(servers, region)
        .filter_map(|(_, t)| {
            let addr = SocketAddr::new(t.rpc_addr, t.port).to_string();
            id_of(t).map(|id| (id, BasicNode::new(addr)))
        })
        .collect();
    found.sort_by_key(|(id, _)| *id);
    found
}

/// The names of the servers in `region` without the ronin marker: Nomad
/// servers, never added to the group (ADR-0017).
#[must_use]
pub fn foreign(servers: &[(SerfMember, ServerTags)], region: &str) -> Vec<String> {
    servers
        .iter()
        .filter(|(_, t)| t.region == region && t.ronin.is_none())
        .map(|(m, _)| m.name.clone())
        .collect()
}

/// The tags of the alive ronin servers of `region` among `servers`.
fn eligible<'a>(
    servers: &'a [(SerfMember, ServerTags)],
    region: &'a str,
) -> impl Iterator<Item = &'a (SerfMember, ServerTags)> {
    servers.iter().filter(move |(m, t)| {
        m.status == MemberStatus::Alive && t.region == region && t.ronin.is_some()
    })
}

/// Whether a group has formed among `servers` of `region`: a candidate
/// gossips `ronin_raft=1`, so its Raft is initialized.
#[must_use]
pub fn formed_group(servers: &[(SerfMember, ServerTags)], region: &str) -> bool {
    eligible(servers, region).any(|(_, t)| t.raft)
}

/// The group server `me` initializes: all `candidates` (sorted by ID), once
/// they are at least `expect` and `me` is the lowest, unless a group has
/// `formed` already ([`formed_group`]): a server started later then waits
/// to be added; `None` otherwise.
#[must_use]
pub fn bootstrapper(
    candidates: &[(u64, BasicNode)],
    me: u64,
    expect: u32,
    formed: bool,
) -> Option<BTreeMap<u64, BasicNode>> {
    let enough = candidates.len() >= usize::try_from(expect).unwrap_or(usize::MAX);
    (!formed && enough && candidates.first().is_some_and(|(id, _)| *id == me))
        .then(|| candidates.iter().cloned().collect())
}

/// The membership changes the leader makes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reconcile {
    /// Candidates to add as voters.
    pub add: Vec<(u64, BasicNode)>,
    /// Learners to promote to voters.
    pub promote: Vec<u64>,
    /// Voters to remove.
    pub remove: Vec<u64>,
}

/// What leader `me` changes in the membership: it adds the `candidates`
/// that are no member of `nodes` (voters and learners) as learners,
/// promotes those learners that `caught_up`, and removes the `voters` that
/// `left`, unless an alive candidate carries the same ID under another
/// member name, and never itself.
#[must_use]
pub fn plan_reconcile(
    nodes: &BTreeMap<u64, BasicNode>,
    voters: &BTreeSet<u64>,
    caught_up: &BTreeSet<u64>,
    candidates: &[(u64, BasicNode)],
    left: &[u64],
    me: u64,
) -> Reconcile {
    let candidate = |id: &u64| candidates.iter().any(|(c, _)| c == id);
    Reconcile {
        add: candidates
            .iter()
            .filter(|(id, _)| !nodes.contains_key(id))
            .cloned()
            .collect(),
        promote: candidates
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| nodes.contains_key(id) && !voters.contains(id) && caught_up.contains(id))
            .collect(),
        remove: left
            .iter()
            .copied()
            .filter(|id| *id != me && voters.contains(id) && !candidate(id))
            .collect(),
    }
}

/// One line on stderr.
fn say(line: &impl AsRef<str>) {
    let _ = writeln!(std::io::stderr().lock(), "{}", line.as_ref());
}

/// What one tick remembers for the next: the names warned about, and the
/// peers whose change failed and was reported.
#[derive(Debug, Default)]
struct Reported {
    foreign: BTreeSet<String>,
    failed: BTreeSet<u64>,
}

impl Reported {
    /// The warning lines for the foreign servers `names` not warned about
    /// yet: one per name (ADR-0017).
    fn foreign_lines(&mut self, names: Vec<String>) -> Vec<String> {
        names
            .into_iter()
            .filter(|n| self.foreign.insert(n.clone()))
            .map(|n| format!("not adding {n} to Raft: it is not a ronin server (ADR-0017)"))
            .collect()
    }

    /// The line that reports `what` for `peer` failing: the first failure
    /// only, until it succeeds.
    fn outcome(&mut self, peer: u64, what: &str, result: anyhow::Result<()>) -> Option<String> {
        match result {
            Ok(()) => {
                self.failed.remove(&peer);
                None
            }
            Err(e) => (self.failed.insert(peer))
                .then(|| format!("ronin agent: {what} Raft peer {peer} failed: {e:#}")),
        }
    }

    /// Prints [`Self::outcome`]'s line, if any.
    fn report(&mut self, peer: u64, what: &str, result: anyhow::Result<()>) {
        self.outcome(peer, what, result).inspect(say);
    }
}

/// Bootstraps and reconciles the group of `log`, server `me` expecting
/// `expect` servers in `region`, from `pool` once a second until `stop` is
/// cancelled. See the module docs.
// shortcut: polls servers() each second, switch to the gossip event stream if
// the leader's load matters
pub async fn run_cluster(
    pool: Weak<ServerPool>,
    log: Arc<RaftLog>,
    leadership: watch::Receiver<Leadership>,
    region: String,
    (me, expect): (u64, u32),
    stop: CancellationToken,
) {
    let mut reported = Reported::default();
    let mut tick = tokio::time::interval(TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = tick.tick() => {}
        }
        // A pool that is gone has no servers: the agent is stopping.
        let servers = pool.upgrade().map(|p| p.servers()).unwrap_or_default();
        let work = async {
            let initialized = log.raft().is_initialized().await.ok();
            // Once initialized, it gossips that its group formed (`ronin_raft=1`).
            let unmarked = servers
                .iter()
                .find(|(_, t)| id_of(t) == Some(me) && !t.raft && initialized == Some(true));
            if let (Some((_, own)), Some(pool)) = (unmarked, pool.upgrade()) {
                let tags = ServerTags {
                    raft: true,
                    ..own.clone()
                };
                let done = pool.set_tags(&tags).await.map_err(anyhow::Error::from);
                reported.report(me, "announcing", done);
            }
            if leadership.borrow().is_some() {
                reconcile(&log, &servers, &region, me, &mut reported).await;
            } else if expect > 0 && initialized == Some(false) {
                let cands = candidates(&servers, &region);
                let formed = formed_group(&servers, &region);
                if let Some(members) = bootstrapper(&cands, me, expect, formed) {
                    let done = log.raft().initialize(members).await;
                    let done = done.map(drop).map_err(anyhow::Error::from);
                    reported.report(me, "bootstrapping with", done);
                }
            }
        };
        tokio::select! {
            () = stop.cancelled() => return,
            () = work => {}
        }
    }
}

/// The last entry the leader's metrics `m` show replicated to `peer`; `None`
/// before the first, or when it replicates nothing to it.
fn replicated(m: &RaftMetrics<u64, BasicNode>, peer: u64) -> Option<LogId<u64>> {
    m.replication.as_ref()?.get(&peer).copied().flatten()
}

/// One reconcile of the leader `me` (plan Q10).
async fn reconcile(
    log: &RaftLog,
    servers: &[(SerfMember, ServerTags)],
    region: &str,
    me: u64,
    reported: &mut Reported,
) {
    for line in reported.foreign_lines(foreign(servers, region)) {
        say(&line);
    }
    let raft = log.raft();
    let (nodes, voters, caught_up) = {
        let metrics = raft.metrics();
        let m = metrics.borrow();
        let members = m.membership_config.membership();
        let nodes: BTreeMap<u64, BasicNode> =
            members.nodes().map(|(id, n)| (*id, n.clone())).collect();
        let voters: BTreeSet<u64> = members.voter_ids().collect();
        // A learner caught up once it holds the latest membership entry: a
        // check that never waits, so a slow learner is left alone until then.
        let caught_up: BTreeSet<u64> = nodes
            .keys()
            .copied()
            .filter(|id| replicated(&m, *id) >= *m.membership_config.log_id())
            .collect();
        (nodes, voters, caught_up)
    };
    let left: Vec<u64> = servers
        .iter()
        .filter(|(m, _)| m.status == MemberStatus::Left)
        .filter_map(|(_, t)| id_of(t))
        .collect();
    let cands = candidates(servers, region);
    let plan = plan_reconcile(&nodes, &voters, &caught_up, &cands, &left, me);
    // Each change is one membership entry; a node already in the membership
    // is never added again, since every entry restarts all replication.
    for (id, node) in plan.add {
        let added = raft.add_learner(id, node, false).await;
        reported.report(id, "adding", added.map(drop).map_err(anyhow::Error::from));
    }
    for id in plan.promote {
        let voter = ChangeMembers::AddVoterIds(BTreeSet::from([id]));
        let promoted = raft.change_membership(voter, false).await;
        reported.report(
            id,
            "promoting",
            promoted.map(drop).map_err(anyhow::Error::from),
        );
    }
    for id in plan.remove {
        let gone = ChangeMembers::RemoveVoters(BTreeSet::from([id]));
        let removed = raft.change_membership(gone, false).await;
        reported.report(
            id,
            "removing",
            removed.map(drop).map_err(anyhow::Error::from),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::Reported;

    // req: WIRE-005 (the leader warns once per name about a same-region
    // server without the ronin marker)
    #[test]
    fn a_foreign_server_is_warned_about_once() {
        let mut r = Reported::default();
        let names = |n: &[&str]| n.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let line = |n: &str| format!("not adding {n} to Raft: it is not a ronin server (ADR-0017)");
        assert_eq!(r.foreign_lines(names(&["n1.global"])), [line("n1.global")]);
        assert_eq!(
            r.foreign_lines(names(&["n1.global", "n2.global"])),
            [line("n2.global")]
        );
        assert_eq!(
            r.foreign_lines(names(&["n2.global", "n1.global"])),
            Vec::<String>::new()
        );
    }

    // req: RFT-004 (a failed membership change is reported once per peer,
    // until it succeeds)
    #[test]
    fn a_failure_is_reported_once_per_peer() {
        let mut r = Reported::default();
        let fail = || Err(anyhow::anyhow!("no"));
        let line = "ronin agent: adding Raft peer 7 failed: no";
        assert_eq!(r.outcome(7, "adding", fail()).as_deref(), Some(line));
        assert_eq!(r.outcome(7, "adding", fail()), None);
        assert!(r.outcome(8, "removing", fail()).is_some());
        assert_eq!(r.outcome(7, "adding", Ok(())), None);
        assert_eq!(r.outcome(7, "adding", fail()).as_deref(), Some(line));
        r.report(7, "adding", Ok(()));
        assert_eq!(r.failed.iter().collect::<Vec<_>>(), [&8]);
    }
}
