//! Servers form one Raft group through the server gossip pool (spec 05
//! RFT-004; ADR-0017, WIRE-005; raft cluster plan Q9, Q10).
//!
//! A **candidate** is an `alive` member of [`ServerPool::servers`] in our
//! region that carries the ronin marker tag and no other Raft group than
//! ours in `ronin_group` (raft safety plan Q3); its Raft ID comes from its
//! `id` tag ([`raft_id`]), its address from its `rpc_addr` and `port` tags.
//! [`run_cluster`] looks at the pool once a second:
//!
//! - **Bootstrap.** While this server's Raft is not initialized and it
//!   expects peers (`-bootstrap-expect` above 0), the lowest of at least
//!   that many candidates initializes the group with all of them
//!   ([`bootstrapper`]). A restart with existing state never bootstraps.
//!   The bootstrapper creates the group's ID first. Once its Raft is
//!   initialized, a server gossips `ronin_raft=1`, and its group's ID once
//!   known; while a candidate does, a group has formed and nobody
//!   bootstraps another: a server started later waits for the leader to
//!   add it.
//! - **Group.** A leader whose group has no ID yet takes the one a member of
//!   its group gossips, else proposes one through the log once gossip has
//!   shown every member ([`name_group`]); an ID that
//!   could not be stored is written again each tick (raft safety plan Q1). A ronin server of another group gets
//!   one warning line per name.
//! - **Reconcile.** While this server leads, it adds every candidate that
//!   is no member yet as a learner, without waiting for it; on a later tick
//!   it promotes the learner to a voter once the learner holds the latest
//!   membership entry. It removes every voter whose member `left`, unless
//!   an alive candidate carries the same ID (the server came back under
//!   another name), and never itself ([`plan_reconcile`]). A `failed`
//!   member stays. A server of our region without the marker, a Nomad
//!   server, is never added; it gets one warning line per name. A member
//!   that came back on a new RPC address is readdressed: removed and added
//!   again; a leader in that state removes itself (plan Q8).
//! - **Hold-back.** A server removed from the membership while it was a
//!   candidate at the same address (`remove-peer`) is not added again for
//!   [`HOLD_BACK`]. Every server notes such removals with each membership
//!   change ([`HoldBack`]), so a new leader holds back what its predecessor
//!   removed, itself included.
//! - **Cleanup.** With `CleanupDeadServers` on, the leader then removes
//!   the dead servers the cluster's health shows ([`plan_cleanup`], plan
//!   Q12): failed voters while quorum stays safe, learners that left,
//!   failed or never catch up; never one the reconcile just changed.
//!
//! [`RaftControl`] makes the operator's changes: `remove-peer` and
//! `transfer-leadership` (raft operations plan Q6, Q7).
//!
//! A failed membership change is retried on the next tick and reported once
//! per peer until it succeeds.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use kiyome_raft::openraft::metrics::WaitError;
use kiyome_raft::openraft::{BasicNode, ChangeMembers, LogId, RaftMetrics};
use kiyome_rpc::{Pool, TokioNet};
use ronin_gossip::{MemberStatus, SerfMember, ServerPool, ServerTags, raft_id};
use ronin_http::ClusterControl;
use ronin_http::raft::{Check, RaftCluster};
use ronin_rpc::{GROUP_LEN, METHOD_ELECT, encode, group_id};
use ronin_server::Leadership;
use ronin_server::log::Log as _;
use ronin_server::raft::RaftLog;
use ronin_server::worker::BoxFuture;
use ronin_structs::autopilot::AutopilotConfig;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// How often the pool is looked at (plan Q9, Q10).
const TICK: Duration = Duration::from_secs(1);

/// How long a tick waits for the group entry to commit (provisional).
const PROPOSE_WAIT: Duration = Duration::from_secs(10);

/// The Raft ID of the server with `tags`; `None` for an `id` that is no
/// UUID.
fn id_of(tags: &ServerTags) -> Option<u64> {
    Uuid::parse_str(&tags.id).ok().map(|id| raft_id(&id))
}

/// The candidates among `servers` for a group in `region` whose ID, when
/// known, is `group`, sorted by Raft ID.
#[must_use]
pub fn candidates(
    servers: &[(SerfMember, ServerTags)],
    region: &str,
    group: Option<&str>,
) -> Vec<(u64, BasicNode)> {
    let mut found: Vec<(u64, BasicNode)> = eligible(servers, region, group)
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

/// The alive ronin servers of `region` among `servers`.
fn ronin_servers<'a>(
    servers: &'a [(SerfMember, ServerTags)],
    region: &'a str,
) -> impl Iterator<Item = &'a (SerfMember, ServerTags)> {
    servers.iter().filter(move |(m, t)| {
        m.status == MemberStatus::Alive && t.region == region && t.ronin.is_some()
    })
}

/// Whether a server with `tags` may be of `group`: its group or ours is
/// unknown, or they are equal (raft safety plan Q3).
fn same_group(tags: &ServerTags, group: Option<&str>) -> bool {
    tags.group.as_deref().zip(group).is_none_or(|(a, b)| a == b)
}

/// The tags of the alive ronin servers of `region` among `servers` that
/// may be of `group`.
fn eligible<'a>(
    servers: &'a [(SerfMember, ServerTags)],
    region: &'a str,
    group: Option<&'a str>,
) -> impl Iterator<Item = &'a (SerfMember, ServerTags)> {
    ronin_servers(servers, region).filter(move |(_, t)| same_group(t, group))
}

/// The names and groups of the alive ronin servers of `region` among
/// `servers` that are of another group than `group`, never added.
#[must_use]
pub fn other_groups(
    servers: &[(SerfMember, ServerTags)],
    region: &str,
    group: Option<&str>,
) -> Vec<(String, String)> {
    ronin_servers(servers, region)
        .filter(|(_, t)| !same_group(t, group))
        .map(|(m, t)| (m.name.clone(), t.group.clone().unwrap_or_default()))
        .collect()
}

/// What a leader without a group ID does about it (raft safety plan Q1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Naming {
    /// Take this ID: its group has one that this server lost.
    Take([u8; GROUP_LEN]),
    /// Propose a new one: no member has any.
    Propose,
    /// Neither yet: these members may have one.
    Wait(Vec<u64>),
}

/// How the leader `me` of a group without an ID gets one: what an alive
/// server among its Raft `members` gossips in `region`, the lowest Raft ID
/// first; else a new one, once gossip has shown every other member and none
/// has an ID. A leader elected before its gossip pool filled would
/// otherwise split the group, each part refusing the other.
#[must_use]
pub fn name_group(
    servers: &[(SerfMember, ServerTags)],
    region: &str,
    members: &BTreeMap<u64, BasicNode>,
    me: u64,
) -> Naming {
    let taken = ronin_servers(servers, region)
        .filter_map(|(_, t)| Some((id_of(t)?, group_id(t.group.as_deref()?)?)))
        .filter(|(id, _)| *id != me && members.contains_key(id))
        .min();
    if let Some((_, group)) = taken {
        return Naming::Take(group);
    }
    let unnamed = |id: &u64| {
        let mut shown = servers.iter().filter(|(_, t)| id_of(t) == Some(*id));
        shown.clone().next().is_some() && shown.all(|(_, t)| t.group.is_none())
    };
    let others = members.keys().copied().filter(|id| *id != me);
    let waiting: Vec<u64> = others.filter(|id| !unnamed(id)).collect();
    if waiting.is_empty() {
        Naming::Propose
    } else {
        Naming::Wait(waiting)
    }
}

/// Whether a group has formed among `servers` of `region` that may be
/// `group`: a candidate gossips `ronin_raft=1`, so its Raft is
/// initialized, or a group ID while ours is unknown, so it is of a group
/// that would refuse ours.
#[must_use]
pub fn formed_group(
    servers: &[(SerfMember, ServerTags)],
    region: &str,
    group: Option<&str>,
) -> bool {
    eligible(servers, region, group).any(|(_, t)| t.raft || (group.is_none() && t.group.is_some()))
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
    /// Members to remove and add again as learners at their new address.
    pub readdress: Vec<(u64, BasicNode)>,
}

impl Reconcile {
    /// Drops the servers to add that gossip a group while `group`, our own,
    /// is unknown: one of another group would become a member whose ID a
    /// leader without one then takes ([`name_group`]; raft safety plan Q3).
    pub fn withhold_grouped(&mut self, servers: &[(SerfMember, ServerTags)], group: Option<&str>) {
        let grouped = |id: u64| {
            let mut tags = servers.iter().map(|(_, t)| t);
            tags.any(|t| id_of(t) == Some(id) && t.group.is_some())
        };
        self.add.retain(|(id, _)| group.is_some() || !grouped(*id));
    }

    /// The IDs it changes.
    #[must_use]
    pub fn ids(&self) -> BTreeSet<u64> {
        let added = self.add.iter().chain(&self.readdress).map(|(id, _)| *id);
        added
            .chain(self.promote.iter().chain(&self.remove).copied())
            .collect()
    }
}

/// What leader `me` changes in the membership: it adds the `candidates`
/// that are no member of `nodes` (voters and learners) and not `held`
/// back as learners, promotes those learners that `caught_up`, and removes
/// the `voters` that `left`, unless an alive candidate carries the same ID
/// under another member name, and never itself. A member that is a
/// candidate at another address than its entry (it came back on a new
/// one) is readdressed instead of promoted, unless it is `held`, and only
/// while the voters that are candidates at their entry's address are a
/// majority of `voters`: the change commits without it (plan Q8). That
/// includes `me`, last: a leader that came back on a new address and won
/// an election removes itself, and the next leader adds it back; it still
/// leads the old configuration, so the others at their address need only
/// be half of `voters`.
#[must_use]
pub fn plan_reconcile(
    nodes: &BTreeMap<u64, BasicNode>,
    voters: &BTreeSet<u64>,
    caught_up: &BTreeSet<u64>,
    candidates: &[(u64, BasicNode)],
    left: &[u64],
    held: &BTreeSet<u64>,
    me: u64,
) -> Reconcile {
    let candidate = |id: &u64| candidates.iter().any(|(c, _)| c == id);
    let moved = |(id, node): &(u64, BasicNode)| nodes.get(id).is_some_and(|n| n.addr != node.addr);
    let reachable = candidates
        .iter()
        .filter(|c| voters.contains(&c.0) && !moved(c))
        .map(|(id, _)| *id)
        .collect::<BTreeSet<_>>()
        .len();
    // A moved leader still leads the old configuration: only the new one,
    // without it, needs a majority of the others.
    // shortcut: only a single-voter group keeps its stale own address, until a second
    // server joins; fix it when a lone server can move (R2c)
    let enough = |id: u64| {
        if id == me {
            reachable * 2 >= voters.len()
        } else {
            reachable * 2 > voters.len()
        }
    };
    let mut plan = Reconcile {
        add: candidates
            .iter()
            .filter(|(id, _)| !nodes.contains_key(id) && !held.contains(id))
            .cloned()
            .collect(),
        promote: candidates
            .iter()
            .filter(|c| !moved(c))
            .map(|(id, _)| *id)
            .filter(|id| nodes.contains_key(id) && !voters.contains(id) && caught_up.contains(id))
            .collect(),
        remove: left
            .iter()
            .copied()
            .filter(|id| *id != me && voters.contains(id) && !candidate(id))
            .collect(),
        readdress: candidates
            .iter()
            .filter(|c| !held.contains(&c.0) && moved(c) && enough(c.0))
            .cloned()
            .collect(),
    };
    // Removing itself ends its lead: the others first.
    plan.readdress.sort_by_key(|(id, _)| *id == me);
    plan
}

/// How long a server removed while it was a candidate stays out (plan
/// Q6; the recording kept one out for at least 30 s).
// shortcut: 60 s hold-back is provisional, align with Nomad's reconcile interval once recorded
pub const HOLD_BACK: Duration = Duration::from_secs(60);

/// The servers removed from the membership while they were candidates,
/// each with when that was seen (plan Q6).
#[derive(Debug, Default)]
pub struct HoldBack {
    members: BTreeMap<u64, BasicNode>,
    removed: BTreeMap<u64, Instant>,
}

impl HoldBack {
    /// Whether `nodes` is the membership noted last.
    #[must_use]
    pub fn noted(&self, nodes: &BTreeMap<u64, BasicNode>) -> bool {
        self.members == *nodes
    }

    /// Notes the membership `nodes` at `now`: an ID of the one noted last
    /// that is gone while it is one of the `candidates` is held back from
    /// `now` for [`HOLD_BACK`].
    /// A removal is no hold-back when the candidate gossips another
    /// address than the entry it was removed with: that is a readdress.
    pub fn observe(
        &mut self,
        nodes: BTreeMap<u64, BasicNode>,
        candidates: &[(u64, BasicNode)],
        now: Instant,
    ) {
        for (id, node) in self
            .members
            .iter()
            .filter(|(id, _)| !nodes.contains_key(id))
        {
            if candidates
                .iter()
                .any(|(c, n)| c == id && n.addr == node.addr)
            {
                self.removed.insert(*id, now);
            }
        }
        self.removed
            .retain(|_, at| now.saturating_duration_since(*at) < HOLD_BACK);
        self.members = nodes;
    }

    /// The IDs held back at `now`.
    #[must_use]
    pub fn held(&self, now: Instant) -> BTreeSet<u64> {
        self.removed
            .iter()
            .filter(|(_, at)| now.saturating_duration_since(**at) < HOLD_BACK)
            .map(|(id, _)| *id)
            .collect()
    }
}

/// How long a learner may stay unhealthy before cleanup removes it (plan
/// Q12).
// shortcut: learner give-up after 5 min is provisional
pub const LEARNER_GIVE_UP: Duration = Duration::from_secs(300);

/// The members leader `me` removes as dead under `cfg` (plan Q12), from
/// their `checks`; none with `CleanupDeadServers` off, never `me`, never
/// one this tick's reconcile `touched` ([`Reconcile::ids`]). A voter goes
/// when its gossip status is `failed` and it has been unhealthy for longer
/// than `ServerStabilizationTime`, only while the voters left are at least
/// `max(MinQuorum, 1)` and a majority of the current voters, the dead one
/// included, is healthy: Raft's joint configuration must commit in the old
/// set too. Each removal counts the voters the earlier ones left. A
/// learner goes when it `left` or `failed`, or has been unhealthy for
/// longer than [`LEARNER_GIVE_UP`].
#[must_use]
pub fn plan_cleanup(
    checks: &[Check],
    cfg: &AutopilotConfig,
    touched: &BTreeSet<u64>,
    me: u64,
) -> Vec<u64> {
    if !cfg.cleanup_dead_servers {
        return Vec::new();
    }
    let stabilization =
        Duration::from_nanos(u64::try_from(cfg.server_stabilization_time).unwrap_or(0));
    let floor = usize::try_from(cfg.min_quorum.max(1)).unwrap_or(usize::MAX);
    let removable = checks
        .iter()
        .filter(|c| c.node != me && !touched.contains(&c.node));
    let voters_where = |f: fn(&Check) -> bool| -> BTreeSet<u64> {
        checks
            .iter()
            .filter(|c| c.server.voter && f(c))
            .map(|c| c.node)
            .collect()
    };
    let mut voters = voters_where(|_| true);
    let healthy = voters_where(|c| c.server.healthy);
    let mut gone = Vec::new();
    for c in removable {
        let status = c.server.serf_status.as_str();
        if !c.server.voter {
            if matches!(status, "left" | "failed") || c.unhealthy_for > LEARNER_GIVE_UP {
                gone.push(c.node);
            }
            continue;
        }
        if status != "failed" || c.unhealthy_for <= stabilization {
            continue;
        }
        // The joint configuration must commit in the current voters too.
        let up = voters.intersection(&healthy).count();
        if voters.len() > floor && up * 2 > voters.len() {
            voters.remove(&c.node);
            gone.push(c.node);
        }
    }
    gone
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
    groups: BTreeSet<String>,
    waiting: BTreeSet<u64>,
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

    /// The warning lines for the servers of another group, `others` (name,
    /// group), not warned about yet: one per name (raft safety plan Q3).
    fn group_lines(&mut self, others: Vec<(String, String)>) -> Vec<String> {
        others
            .into_iter()
            .filter(|(n, _)| self.groups.insert(n.clone()))
            .map(|(n, g)| format!("cluster: ignoring server {n}: Raft group {g} is not ours"))
            .collect()
    }

    /// The lines for the members `ids` a leader without a group ID waits
    /// for, not reported yet: one per member (raft safety plan Q1).
    fn waiting_lines(&mut self, ids: Vec<u64>) -> Vec<String> {
        ids.into_iter()
            .filter(|id| self.waiting.insert(*id))
            .map(|id| format!("cluster: no Raft group ID yet: waiting for server {id} in gossip"))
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
/// cancelled or the log stops. See the module docs.
pub async fn run_cluster(
    pool: Weak<ServerPool>,
    (log, cluster): (Arc<RaftLog>, Arc<RaftCluster>),
    leadership: watch::Receiver<Leadership>,
    region: String,
    (me, expect): (u64, u32),
    stop: CancellationToken,
) {
    let hold = Mutex::new(HoldBack::default());
    let mut metrics = log.raft().metrics();
    // Every server notes each membership, also one that lasts less than a
    // tick: one that comes to lead holds back what its predecessor removed.
    let notes = metrics.wait_for(|m| {
        let nodes = members(m);
        let mut hold = lock(&hold);
        if !hold.noted(&nodes) {
            let servers = pool.upgrade().map(|p| p.servers()).unwrap_or_default();
            let group = log.group().hex();
            let cands = candidates(&servers, &region, group.as_deref());
            hold.observe(nodes, &cands, Instant::now());
        }
        false
    });
    let tended = tend(
        &pool,
        (&log, &cluster),
        &leadership,
        &region,
        (me, expect),
        &hold,
    );
    tokio::select! {
        () = stop.cancelled() => {}
        _ = notes => {}
        () = tended => {}
    }
}

/// `hold`, also when a panic poisoned it.
fn lock(hold: &Mutex<HoldBack>) -> MutexGuard<'_, HoldBack> {
    hold.lock().unwrap_or_else(PoisonError::into_inner)
}

/// [`run_cluster`]'s ticks: once a second, the announcement, then the
/// reconcile of a leader or the bootstrap of a server not initialized.
// shortcut: polls servers() each second, switch to the gossip event stream if
// the leader's load matters
async fn tend(
    pool: &Weak<ServerPool>,
    (log, cluster): (&RaftLog, &RaftCluster),
    leadership: &watch::Receiver<Leadership>,
    region: &str,
    (me, expect): (u64, u32),
    hold: &Mutex<HoldBack>,
) {
    let mut reported = Reported::default();
    let mut tick = tokio::time::interval(TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        // A pool that is gone has no servers: the agent is stopping.
        let servers = pool.upgrade().map(|p| p.servers()).unwrap_or_default();
        // A group ID that could not be stored yet (raft safety plan Q1).
        log.keep_group();
        let initialized = log.raft().is_initialized().await.ok();
        let group = log.group().hex();
        let own = servers.iter().find(|(_, t)| id_of(t) == Some(me));
        let news =
            own.and_then(|(_, t)| announcement(t, initialized == Some(true), group.as_deref()));
        if let (Some(tags), Some(pool)) = (news, pool.upgrade()) {
            let done = pool.set_tags(&tags).await.map_err(anyhow::Error::from);
            reported.report(me, "announcing", done);
        }
        if leadership.borrow().is_some() {
            // A group of R2b has no ID yet, unless this server lost it
            // (raft safety plan Q1).
            if log.group().get().is_none() {
                let members = members(&log.raft().metrics().borrow());
                match name_group(&servers, region, &members, me) {
                    Naming::Take(id) => drop(log.join_group(id)),
                    Naming::Propose => {
                        let named = async {
                            tokio::time::timeout(PROPOSE_WAIT, log.propose_group()).await??;
                            anyhow::Ok(())
                        };
                        reported.report(me, "naming the group of", named.await);
                    }
                    Naming::Wait(ids) => reported.waiting_lines(ids).iter().for_each(say),
                }
            }
            reconcile((log, cluster), &servers, (region, hold), me, &mut reported).await;
        } else if expect > 0 && initialized == Some(false) {
            let cands = candidates(&servers, region, group.as_deref());
            let formed = formed_group(&servers, region, group.as_deref());
            if let Some(members) = bootstrapper(&cands, me, expect, formed) {
                // The group's ID comes first: every request carries it.
                let done = async {
                    log.found_group()?;
                    log.raft().initialize(members).await?;
                    anyhow::Ok(())
                };
                reported.report(me, "bootstrapping with", done.await);
            }
        }
    }
}

/// The tags `own` gossips next, if they change: once its Raft is
/// `initialized` its group formed (`ronin_raft=1`), and its `group` once
/// known (`ronin_group`).
fn announcement(own: &ServerTags, initialized: bool, group: Option<&str>) -> Option<ServerTags> {
    let tags = ServerTags {
        raft: own.raft || initialized,
        group: group.map(str::to_owned).or_else(|| own.group.clone()),
        ..own.clone()
    };
    (tags != *own).then_some(tags)
}

/// The last entry the leader's metrics `m` show replicated to `peer`; `None`
/// before the first, or when it replicates nothing to it.
fn replicated(m: &RaftMetrics<u64, BasicNode>, peer: u64) -> Option<LogId<u64>> {
    m.replication.as_ref()?.get(&peer).copied().flatten()
}

/// The membership `m` shows, voters and learners.
fn members(m: &RaftMetrics<u64, BasicNode>) -> BTreeMap<u64, BasicNode> {
    m.membership_config
        .membership()
        .nodes()
        .map(|(id, n)| (*id, n.clone()))
        .collect()
}

/// One reconcile of the leader `me` (plan Q10) in `region`, adding none of
/// the IDs `hold` holds back, then the cleanup of dead servers by the
/// `cluster`'s health (plan Q12).
async fn reconcile(
    (log, cluster): (&RaftLog, &RaftCluster),
    servers: &[(SerfMember, ServerTags)],
    (region, hold): (&str, &Mutex<HoldBack>),
    me: u64,
    reported: &mut Reported,
) {
    let group = log.group().hex();
    for line in reported.foreign_lines(foreign(servers, region)) {
        say(&line);
    }
    for line in reported.group_lines(other_groups(servers, region, group.as_deref())) {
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
    let cands = candidates(servers, region, group.as_deref());
    // From the membership the plan is made from: a removal that completed
    // since the tick began is held back, not added again.
    let kept_out = {
        let mut hold = lock(hold);
        hold.observe(nodes.clone(), &cands, Instant::now());
        hold.held(Instant::now())
    };
    let mut plan = plan_reconcile(&nodes, &voters, &caught_up, &cands, &left, &kept_out, me);
    plan.withhold_grouped(servers, group.as_deref());
    let touched = plan.ids();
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
    // openraft keeps a member's address: it leaves and comes back as a
    // learner, which the promote step makes a voter again. Should the add
    // fail, the next tick adds it as a candidate that is no member. The
    // leader itself only leaves: it no longer leads, the next leader adds it.
    for (id, node) in plan.readdress {
        let gone = removal(voters.contains(&id), id);
        let moved = async {
            raft.change_membership(gone, false).await?;
            if id != me {
                raft.add_learner(id, node, false).await?;
            }
            anyhow::Ok(())
        };
        reported.report(id, "readdressing", moved.await);
    }
    let state = log.reader().snapshot();
    let cfg = state
        .autopilot_config()
        .map_or_else(AutopilotConfig::default, |c| **c);
    for id in plan_cleanup(&cluster.checks(), &cfg, &touched, me) {
        let gone = raft.change_membership(removal(voters.contains(&id), id), false);
        let gone = gone.await.map(drop).map_err(anyhow::Error::from);
        reported.report(id, "removing dead", gone);
    }
}

/// The change that takes `id` out of the membership, a `voter` with
/// `RemoveVoters`, a learner with `RemoveNodes`; with retain = false,
/// neither stays a learner.
fn removal(voter: bool, id: u64) -> ChangeMembers<u64, BasicNode> {
    let ids = BTreeSet::from([id]);
    if voter {
        ChangeMembers::RemoveVoters(ids)
    } else {
        ChangeMembers::RemoveNodes(ids)
    }
}

/// How long a transfer waits for one election (provisional).
const ELECTION_WAIT: Duration = Duration::from_secs(2);

/// A server the transfer names that the membership does not hold
/// (provisional).
const ERR_NOT_A_MEMBER: &str = "server is not in the Raft configuration";

/// `e`'s text: the 500 a failed change answers.
fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// The operator's changes on this server's Raft log (plan Q6, Q7); the
/// elections it asks for go through `pool`, the one the server forwards
/// through.
#[derive(Debug)]
pub struct RaftControl {
    /// The log whose membership changes.
    pub log: Arc<RaftLog>,
    /// The RPC session pool to the other servers.
    pub pool: Arc<Pool<TokioNet>>,
}

impl ClusterControl for RaftControl {
    /// A voter leaves with `RemoveVoters`, a learner with `RemoveNodes`;
    /// neither stays a learner. The change is spawned: a client that goes
    /// away does not abort it halfway.
    fn remove(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>> {
        let raft = self.log.raft().clone();
        Box::pin(async move {
            let voter = raft
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .voter_ids()
                .any(|v| v == raft_id);
            let change = removal(voter, raft_id);
            let changed = tokio::spawn(async move { raft.change_membership(change, false).await });
            let changed = changed.await.map_err(text)?;
            changed.map(drop).map_err(text)
        })
    }

    /// Calls `Ronin.Elect` on the target, then waits until this server's
    /// Raft names it the leader, asking again every [`ELECTION_WAIT`]: an
    /// election the target lost, say to a voter with a longer log, is
    /// retried. The route bounds the wait.
    fn transfer(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let raft = self.log.raft();
            let addr = raft
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .get_node(&raft_id)
                .map(|n| n.addr.clone());
            let addr = addr.ok_or(ERR_NOT_A_MEMBER)?;
            let body = encode(&())?;
            loop {
                let asked = self.pool.call(&addr, METHOD_ELECT, &body).await;
                asked.map_err(text)?;
                let led = raft
                    .wait(Some(ELECTION_WAIT))
                    .metrics(|m| m.current_leader == Some(raft_id), "the target leads")
                    .await;
                if !matches!(led, Err(WaitError::Timeout(..))) {
                    return led.map(drop).map_err(text);
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;
    use crate::agent::lone_log;
    use crate::rpc::forward_pool;

    // req: RFT-004 (a change Raft refuses is the 500 with its text: a server
    // not in the configuration, one whose RPC port is closed, the last
    // voter)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_change_answers_why() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let control = RaftControl {
            log: Arc::clone(&log),
            pool: Arc::new(forward_pool()),
        };
        assert_eq!(control.transfer(7).await.unwrap_err(), ERR_NOT_A_MEMBER);
        // Node 1 is itself, at a closed port.
        let refused = control.transfer(1).await.unwrap_err();
        assert!(refused.contains("Connection refused"), "{refused}");
        assert_eq!(
            control.remove(1).await.unwrap_err(),
            "new membership can not be empty"
        );
        log.shutdown().await;
    }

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

    // req: WIRE-005 (raft safety Q3: a server of another Raft group is
    // warned about once per name)
    #[test]
    fn a_server_of_another_group_is_warned_about_once() {
        let mut r = Reported::default();
        let other = |n: &str| (n.to_owned(), "bb".to_owned());
        let line = |n: &str| format!("cluster: ignoring server {n}: Raft group bb is not ours");
        assert_eq!(r.group_lines(vec![other("x.global")]), [line("x.global")]);
        assert_eq!(
            r.group_lines(vec![other("x.global"), other("y.global")]),
            [line("y.global")]
        );
        assert_eq!(r.group_lines(vec![other("y.global")]), Vec::<String>::new());
    }

    // req: RFT-004, RFT-002 (a server announces `ronin_raft` once
    // initialized and its group once known, and only what changed)
    #[test]
    fn a_server_announces_what_changed() {
        let own = ServerTags {
            region: "global".into(),
            dc: "dc1".into(),
            build: "2.0.7".into(),
            revision: None,
            id: "id".into(),
            rpc_addr: std::net::Ipv4Addr::LOCALHOST.into(),
            port: 1,
            expect: 3,
            bootstrap: false,
            ronin: Some(1),
            raft: false,
            group: None,
        };
        let g = Some("aa");
        let hex = Some("aa".to_owned());
        assert_eq!(announcement(&own, false, None), None);
        let raft = announcement(&own, true, None).unwrap();
        assert_eq!((raft.raft, raft.group.clone()), (true, None));
        let grouped = announcement(&own, false, g).unwrap();
        assert_eq!((grouped.raft, grouped.group.clone()), (false, hex.clone()));
        let both = announcement(&grouped, true, g).unwrap();
        assert_eq!((both.raft, both.group.clone()), (true, hex));
        assert_eq!(announcement(&both, true, g), None);
        // Neither is taken back.
        assert_eq!(announcement(&both, false, None), None);
    }

    // req: RFT-002 (raft safety Q1: a leader that waits for members to name
    // its group says so once per member)
    #[test]
    fn a_missing_member_is_reported_once() {
        let mut r = Reported::default();
        let line = |id| format!("cluster: no Raft group ID yet: waiting for server {id} in gossip");
        assert_eq!(r.waiting_lines(vec![7]), [line(7)]);
        assert_eq!(r.waiting_lines(vec![7, 8]), [line(8)]);
        assert_eq!(r.waiting_lines(vec![8, 7]), Vec::<String>::new());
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
