//! Picking a node for one allocation (public scheduling, affinity and
//! scheduler configuration docs).
//!
//! The nodes are shuffled with the injected randomness, then checked in
//! that order: feasibility ([`crate::feasible`]), resources
//! ([`crate::fit`]), ports and devices. A node that is feasible but runs
//! out of something counts as exhausted, by dimension and node class.
//! Nodes that fit are scored ([`crate::score`]) until the node limit is
//! reached:
//!
//! - with affinities or spreads, the group's count, at most
//!   `NodeLimitForFeasibilityChecks` (100 by default);
//! - otherwise two for batch jobs, and for service jobs two or the log2
//!   of the nodes in the job's node pool and datacenters, whichever is
//!   more.
//!
//! The best final score wins; a tie keeps the node checked first.
//! `ScoreMetaData` lists every scored node, best first.
//!
//! Placements already in the plan count against the node: the group's own
//! demand for each placement of the same group there (other groups'
//! demands are not known here).

use std::collections::HashMap;
use std::sync::Arc;

use indexmap::IndexMap;
use rsmad_structs::{
    AllocMetric, AllocatedDeviceResource, AllocatedPortMapping, Allocation, Job, Node, NodePool,
    NodeScoreMeta, SchedulerConfiguration, TaskGroup,
};

use crate::alloc::is_live;
use crate::ask::Ask;
use crate::capacity::{Capacity, Usage};
use crate::constraint::Matcher;
use crate::distinct::Proposed;
use crate::feasible::Feasibility;
use crate::filters::{in_datacenters, in_pool};
use crate::fit::fit;
use crate::interp::resolve;
use crate::random::{Random, shuffle};
use crate::score::{Algorithm, ScoreInput, Scores, score};
use crate::view::ClusterView;
use crate::{devices, ports};

const DEFAULT_NODE_LIMIT: usize = 100;
const ALGORITHM_SPREAD: &str = "spread";
const BATCH_TYPES: [&str; 2] = ["batch", "sysbatch"];

/// The scheduler configuration that matters for picking nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerParams {
    /// `SchedulerAlgorithm`.
    pub algorithm: Algorithm,
    /// `MemoryOversubscriptionEnabled`.
    pub oversubscription: bool,
    /// `NodeLimitForFeasibilityChecks`.
    pub node_limit: usize,
}

impl SchedulerParams {
    /// The cluster's configuration, with the node pool's overrides.
    #[must_use]
    pub fn of(cfg: &SchedulerConfiguration, pool: Option<&NodePool>) -> Self {
        let pool = pool.and_then(|p| p.scheduler_configuration.as_deref());
        let algorithm = pool
            .map(|p| p.scheduler_algorithm.as_str())
            .filter(|a| !a.is_empty())
            .unwrap_or(&cfg.scheduler_algorithm);
        Self {
            algorithm: if algorithm == ALGORITHM_SPREAD {
                Algorithm::Spread
            } else {
                Algorithm::Binpack
            },
            oversubscription: pool
                .and_then(|p| p.memory_oversubscription_enabled)
                .unwrap_or(cfg.memory_oversubscription_enabled),
            node_limit: usize::try_from(cfg.node_limit_for_feasibility_checks)
                .ok()
                .filter(|n| *n > 0)
                .unwrap_or(DEFAULT_NODE_LIMIT),
        }
    }
}

/// Where an allocation goes, and what it gets there.
#[derive(Debug, Clone, PartialEq)]
pub struct Placement {
    /// The node.
    pub node_id: String,
    /// Exclusive cores.
    pub cores: Vec<u16>,
    /// The memory limit in MB.
    pub memory_max_mb: i64,
    /// Ports.
    pub ports: Vec<AllocatedPortMapping>,
    /// Devices, by task.
    pub devices: Vec<(String, AllocatedDeviceResource)>,
    /// Its scores.
    pub scores: Scores,
}

/// Picks a node for one allocation of `group`, or `None`. `proposed` are
/// the job's placements already in the plan; `previous` is the allocation
/// being rescheduled, if any. Adds to `metric`.
#[allow(clippy::too_many_arguments)]
pub fn select<V: ClusterView>(
    view: &V,
    job: &Job,
    group: &TaskGroup,
    proposed: &[Proposed<'_>],
    previous: Option<&Allocation>,
    params: &SchedulerParams,
    rng: &dyn Random,
    metric: &mut AllocMetric,
) -> Option<Placement> {
    let mut nodes: Vec<&Arc<Node>> = view.nodes().collect();
    shuffle(rng, &mut nodes);
    let limit = node_limit(job, group, params, &nodes);
    let ask = Ask::of(group);
    let affinities = affinities(job, group);
    let spreads: Vec<_> = job
        .spreads
        .iter()
        .flatten()
        .chain(group.spreads.iter().flatten())
        .collect();
    let spread_counts = spread_counts(view, job, proposed, &spreads);
    let previous_nodes = previous_nodes(previous);

    let mut feasible = Feasibility::new(view, job, group, proposed);
    let mut matcher = Matcher::default();
    let mut scored: Vec<(Placement, f64)> = Vec::new();
    for node in nodes {
        if scored.len() >= limit {
            break;
        }
        if feasible.check(node).is_err() {
            continue;
        }
        let planned = proposed
            .iter()
            .filter(|p| p.node_id == node.id && p.task_group == group.name)
            .count();
        let mut used = Usage::of(view.allocs_by_node(&node.id).map(AsRef::as_ref));
        let times = i64::try_from(planned).unwrap_or(i64::MAX);
        used.cpu_mhz += ask.cpu_mhz * times;
        used.memory_mb += ask.memory_mb * times;
        used.disk_mb += ask.disk_mb * times;
        let placed = fit(&Capacity::of(node), &used, &ask, params.oversubscription).and_then(|f| {
            let ports = ports::assign(node, &used, &ask.ports, rng)?;
            let devices = devices::assign(node, &used, &ask.devices, &mut matcher)?;
            Ok((f, ports, devices))
        });
        let (f, ports, devices) = match placed {
            Ok(p) => p,
            Err(dimension) => {
                metric.nodes_exhausted += 1;
                bump(&mut metric.dimension_exhausted, &dimension);
                bump(&mut metric.class_exhausted, &node.node_class);
                continue;
            }
        };
        let same_group_on_node = view
            .allocs_by_job(&job.namespace, &job.id)
            .filter(|a| is_live(a) && a.node_id == node.id && a.task_group == group.name)
            .count()
            + planned;
        let node_scores = score(
            &ScoreInput {
                node,
                fit: &f,
                algorithm: params.algorithm,
                same_group_on_node,
                group_count: group.count,
                previous_nodes: &previous_nodes,
                affinities: &affinities,
                spreads: &spreads,
                spread_counts: &spread_counts,
                region: view.region(),
            },
            &mut matcher,
        );
        let total = node_scores.final_score();
        scored.push((
            Placement {
                node_id: node.id.clone(),
                cores: f.cores,
                memory_max_mb: f.memory_max_mb,
                ports,
                devices,
                scores: node_scores,
            },
            total,
        ));
    }
    merge(metric, feasible.metric());
    // Stable: a tie keeps the node checked first.
    scored.sort_by(|a, b| b.1.total_cmp(&a.1));
    metric
        .score_meta_data
        .get_or_insert_with(Vec::new)
        .extend(scored.iter().map(|(p, total)| {
            NodeScoreMeta {
                node_id: p.node_id.clone(),
                scores: Some(
                    p.scores
                        .0
                        .iter()
                        .map(|(k, v)| ((*k).to_owned(), *v))
                        .collect(),
                ),
                norm_score: *total,
            }
        }));
    scored.into_iter().next().map(|(p, _)| p)
}

/// How many fitting nodes to score (see the module docs).
fn node_limit(
    job: &Job,
    group: &TaskGroup,
    params: &SchedulerParams,
    nodes: &[&Arc<Node>],
) -> usize {
    let preferences = job.affinities.as_ref().is_some_and(|a| !a.is_empty())
        || job.spreads.as_ref().is_some_and(|s| !s.is_empty())
        || group.affinities.as_ref().is_some_and(|a| !a.is_empty())
        || group.spreads.as_ref().is_some_and(|s| !s.is_empty())
        || group
            .tasks
            .iter()
            .flatten()
            .any(|t| t.affinities.as_ref().is_some_and(|a| !a.is_empty()));
    if preferences {
        return usize::try_from(group.count)
            .unwrap_or(0)
            .max(1)
            .min(params.node_limit);
    }
    if BATCH_TYPES.contains(&job.r#type.as_str()) {
        return 2;
    }
    let datacenters = job.datacenters.as_deref().unwrap_or(&[]);
    let in_scope = nodes
        .iter()
        .filter(|n| in_pool(job, n) && in_datacenters(datacenters, &n.datacenter))
        .count();
    // ceil(log2(n)) for n >= 2; at least two.
    let log2 = usize::try_from(in_scope.saturating_sub(1).bit_width()).unwrap_or(usize::MAX);
    log2.max(2)
}

/// Job, group and task affinities.
fn affinities<'a>(job: &'a Job, group: &'a TaskGroup) -> Vec<&'a rsmad_structs::Affinity> {
    job.affinities
        .iter()
        .flatten()
        .chain(group.affinities.iter().flatten())
        .chain(
            group
                .tasks
                .iter()
                .flatten()
                .flat_map(|t| t.affinities.iter().flatten()),
        )
        .collect()
}

/// The nodes a rescheduled allocation ran on: its own and those in its
/// reschedule tracker.
fn previous_nodes(previous: Option<&Allocation>) -> Vec<String> {
    previous
        .map(|p| {
            std::iter::once(p.node_id.clone())
                .chain(
                    p.reschedule_tracker
                        .iter()
                        .flat_map(|t| t.events.iter().flatten())
                        .map(|e| e.prev_node_id.clone()),
                )
                .collect()
        })
        .unwrap_or_default()
}

/// Per spread: attribute value → the job's live and proposed allocations.
fn spread_counts<V: ClusterView>(
    view: &V,
    job: &Job,
    proposed: &[Proposed<'_>],
    spreads: &[&rsmad_structs::Spread],
) -> Vec<HashMap<String, usize>> {
    let nodes: Vec<&str> = view
        .allocs_by_job(&job.namespace, &job.id)
        .filter(|a| is_live(a))
        .map(|a| a.node_id.as_str())
        .chain(proposed.iter().map(|p| p.node_id))
        .collect();
    spreads
        .iter()
        .map(|s| {
            let mut counts = HashMap::new();
            for node in nodes.iter().filter_map(|id| view.node(id)) {
                if let Some(v) = resolve(&s.attribute, node, view.region()) {
                    *counts.entry(v.into_owned()).or_insert(0) += 1;
                }
            }
            counts
        })
        .collect()
}

/// Adds the feasibility metrics of one selection to `into`.
fn merge(into: &mut AllocMetric, from: &AllocMetric) {
    into.nodes_evaluated += from.nodes_evaluated;
    into.nodes_filtered += from.nodes_filtered;
    into.nodes_in_pool += from.nodes_in_pool;
    for (field, from) in [
        (&mut into.nodes_available, &from.nodes_available),
        (&mut into.class_filtered, &from.class_filtered),
        (&mut into.constraint_filtered, &from.constraint_filtered),
    ] {
        for (k, v) in from.iter().flatten() {
            *field
                .get_or_insert_with(IndexMap::new)
                .entry(k.clone())
                .or_insert(0) += v;
        }
    }
}

fn bump(map: &mut Option<IndexMap<String, i64>>, key: &str) {
    *map.get_or_insert_with(IndexMap::new)
        .entry(key.to_owned())
        .or_insert(0) += 1;
}
