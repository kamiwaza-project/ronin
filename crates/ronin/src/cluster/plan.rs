//! What [`super::run_cluster`] decides, without doing it: the candidates,
//! the group's naming and bootstrap, and the leader's membership changes.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use kiyome_raft::openraft::BasicNode;
use ronin_gossip::{MemberStatus, SerfMember, ServerTags, raft_id};
use ronin_http::raft::Check;
use ronin_rpc::{GROUP_LEN, group_id};
use ronin_structs::autopilot::AutopilotConfig;
use uuid::Uuid;

/// The Raft ID of the server with `tags`; `None` for an `id` that is no
/// UUID.
pub(super) fn id_of(tags: &ServerTags) -> Option<u64> {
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
    /// Drops the `servers` of `region` to add that already belong to a Raft
    /// group, unless they gossip `group`, our own; their names, for the
    /// warning. Only a server without a Raft log yet is of no group: it
    /// gossips neither `ronin_group` nor `ronin_raft` (raft safety plan Q3).
    pub fn withhold_joined(
        &mut self,
        servers: &[(SerfMember, ServerTags)],
        region: &str,
        group: Option<&str>,
    ) -> Vec<String> {
        let joined = |t: &ServerTags| match t.group.as_deref() {
            Some(theirs) => group != Some(theirs),
            None => t.raft,
        };
        let mut names = Vec::new();
        self.add.retain(|(id, _)| {
            let kept = names.len();
            let same = eligible(servers, region, group).filter(|(_, t)| id_of(t) == Some(*id));
            names.extend(same.filter(|(_, t)| joined(t)).map(|(m, _)| m.name.clone()));
            names.len() == kept
        });
        names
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

/// Whether a joint change from the voters `old` to `new` commits while the
/// servers `up` answer: they are a majority of both (raft safety plan Q4).
pub(crate) fn commits(old: &BTreeSet<u64>, new: &BTreeSet<u64>, up: &BTreeSet<u64>) -> bool {
    let majority = |of: &BTreeSet<u64>| of.intersection(up).count() * 2 > of.len();
    majority(old) && majority(new)
}

/// The servers that count as up for leader `me`: the healthy ones of its
/// `checks`, and always itself, also when its own address moved.
pub(super) fn up(checks: &[Check], me: u64) -> BTreeSet<u64> {
    let healthy = checks.iter().filter(|c| c.server.healthy);
    healthy.map(|c| c.node).chain([me]).collect()
}

/// The voters among `checks`.
pub(super) fn voters(checks: &[Check]) -> BTreeSet<u64> {
    let voters = checks.iter().filter(|c| c.server.voter);
    voters.map(|c| c.node).collect()
}

/// `voters` without `id`.
pub(super) fn without(voters: &BTreeSet<u64>, id: u64) -> BTreeSet<u64> {
    voters.iter().copied().filter(|v| *v != id).collect()
}

/// What leader `me` changes in the membership: it adds the `candidates`
/// that are no member of `nodes` (voters and learners) and not `held`
/// back as learners, promotes those learners that `caught_up`, and removes
/// the `voters` that `left`, unless an alive candidate carries the same ID
/// under another member name, and never itself. A member that is a
/// candidate at another address than its entry (it came back on a new
/// one) is readdressed instead of promoted, unless it is `held` or a
/// candidate at two addresses. That includes `me`, last: a leader that came
/// back on a new address and won an election removes itself, and the next
/// leader adds it back.
///
/// Every change but an add is planned only if it [`commits`] with the
/// servers `up`, judged against the voters the earlier ones leave (raft
/// safety plan Q4).
#[must_use]
pub fn plan_reconcile(
    nodes: &BTreeMap<u64, BasicNode>,
    voters: &BTreeSet<u64>,
    caught_up: &BTreeSet<u64>,
    candidates: &[(u64, BasicNode)],
    left: &[u64],
    held: &BTreeSet<u64>,
    (up, me): (&BTreeSet<u64>, u64),
) -> Reconcile {
    let candidate = |id: &u64| candidates.iter().any(|(c, _)| c == id);
    let moved = |(id, node): &(u64, BasicNode)| nodes.get(id).is_some_and(|n| n.addr != node.addr);
    // Alive at two addresses: each tick would move it to the other one.
    let split = |(id, node): &(u64, BasicNode)| {
        candidates
            .iter()
            .any(|(c, n)| c == id && n.addr != node.addr)
    };
    let mut current = voters.clone();
    let mut passes = |new: fn(&BTreeSet<u64>, u64) -> BTreeSet<u64>, id: u64| {
        let new = new(&current, id);
        let ok = commits(&current, &new, up);
        if ok {
            current = new;
        }
        ok
    };
    let add = candidates
        .iter()
        .filter(|(id, _)| !nodes.contains_key(id) && !held.contains(id))
        .cloned()
        .collect();
    let promote = candidates
        .iter()
        .filter(|c| !moved(c))
        .map(|(id, _)| *id)
        .filter(|id| nodes.contains_key(id) && !voters.contains(id) && caught_up.contains(id))
        .filter(|id| passes(|v, id| v.iter().copied().chain([id]).collect(), *id))
        .collect();
    let remove = left
        .iter()
        .copied()
        .filter(|id| *id != me && voters.contains(id) && !candidate(id))
        .filter(|id| passes(without, *id))
        .collect();
    // shortcut: only a single-voter group keeps its stale own address, until a second
    // server joins; fix it when a lone server can move (R2d)
    let mut readdress: Vec<(u64, BasicNode)> = candidates
        .iter()
        .filter(|c| !held.contains(&c.0) && moved(c) && !split(c))
        .cloned()
        .collect();
    // Removing itself ends its lead: the others first.
    readdress.sort_by_key(|(id, _)| *id == me);
    readdress.retain(|(id, _)| passes(without, *id));
    Reconcile {
        add,
        promote,
        remove,
        readdress,
    }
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
/// when its gossip status is `failed`, or `none` once gossip pruned or
/// reaped it (raft safety plan Q6), and it has been unhealthy for longer
/// than `ServerStabilizationTime`, only while the voters left are at least
/// `max(MinQuorum, 1)` and its removal [`commits`]. Each removal counts the
/// voters the earlier ones left. A learner goes when it `left` or `failed`,
/// or has been unhealthy for longer than [`LEARNER_GIVE_UP`].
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
    let mut voters = voters(checks);
    let up = up(checks, me);
    let mut gone = Vec::new();
    for c in removable {
        let status = c.server.serf_status.as_str();
        if !c.server.voter {
            if matches!(status, "left" | "failed") || c.unhealthy_for > LEARNER_GIVE_UP {
                gone.push(c.node);
            }
            continue;
        }
        if !matches!(status, "failed" | "none") || c.unhealthy_for <= stabilization {
            continue;
        }
        let rest = without(&voters, c.node);
        if voters.len() > floor && commits(&voters, &rest, &up) {
            voters = rest;
            gone.push(c.node);
        }
    }
    gone
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: RFT-004 (raft safety Q4: a joint change commits only with a
    // healthy majority of the old and of the new voters)
    #[test]
    fn a_change_commits_with_both_majorities() {
        let set = |ids: &[u64]| ids.iter().copied().collect::<BTreeSet<u64>>();
        let ok = |old: &[u64], new: &[u64], up: &[u64]| commits(&set(old), &set(new), &set(up));
        // Three voters, 3 down.
        assert!(ok(&[1, 2, 3], &[1, 2], &[1, 2]));
        assert!(!ok(&[1, 2, 3], &[1, 3], &[1, 2]));
        // Two voters, 2 down: whatever changes.
        assert!(!ok(&[1, 2], &[1], &[1]));
        assert!(!ok(&[1, 2], &[2], &[1]));
        assert!(!ok(&[1, 2], &[1, 2, 3], &[1, 3]));
        // Five voters, 4 and 5 down.
        assert!(ok(&[1, 2, 3, 4, 5], &[1, 2, 3, 4], &[1, 2, 3]));
        // A promotion whose new voter is down.
        assert!(!ok(&[1], &[1, 2], &[1]));
        assert!(ok(&[1], &[1, 2], &[1, 2]));
        // Nobody left to vote.
        assert!(!ok(&[1], &[], &[1]));
    }
}
