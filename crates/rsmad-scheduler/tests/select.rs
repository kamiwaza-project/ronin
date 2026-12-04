//! Node selection: feasibility, fit, scores and node limits (public
//! scheduling, affinity and scheduler configuration docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)] // test-only

use indexmap::IndexMap;
use rsmad_scheduler::score::Algorithm;
use rsmad_scheduler::select::{SchedulerParams, select};
use rsmad_scheduler::testing::{MemView, Seeded};
use rsmad_structs::{
    Affinity, AllocMetric, AllocatedCpuResources, AllocatedMemoryResources, AllocatedResources,
    AllocatedTaskResources, Allocation, DriverInfo, Job, NetworkResource, Node, NodeCpuResources,
    NodeDiskResources, NodeMemoryResources, NodePool, NodePoolSchedulerConfiguration,
    NodeResources, Port, PreemptionConfig, Resources, SchedulerConfiguration, Task, TaskGroup,
};

fn node(id: &str, memory: i64) -> Node {
    Node {
        id: id.into(),
        name: id.into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        node_class: "std".into(),
        computed_class: "v1:std".into(),
        drivers: Some(IndexMap::from([(
            "docker".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 4000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: memory },
            disk: NodeDiskResources { disk_mb: 10_000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn job(kind: &str, count: i64) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: kind.into(),
        task_groups: Some(vec![group(count)]),
        ..Default::default()
    }
}

fn group(count: i64) -> TaskGroup {
    TaskGroup {
        name: "g".into(),
        count,
        tasks: Some(vec![Task {
            name: "t".into(),
            driver: "docker".into(),
            resources: Some(Box::new(Resources {
                cpu: 100,
                memory_mb: 256,
                ..Default::default()
            })),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn params() -> SchedulerParams {
    SchedulerParams {
        algorithm: Algorithm::Binpack,
        oversubscription: false,
        node_limit: 100,
    }
}

/// A live allocation of another job using `memory` on `node`.
fn busy(node: &str, memory: i64) -> Allocation {
    Allocation {
        id: format!("busy-{node}"),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "other".into(),
        task_group: "o".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: 0,
                        ..Default::default()
                    },
                    memory: AllocatedMemoryResources {
                        memory_mb: memory,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn cluster(n: usize) -> MemView {
    let mut v = MemView::new("global");
    for i in 0..n {
        v = v.with_node(node(&format!("n{i:02}"), 8192));
    }
    v
}

fn run(v: &MemView, j: &Job, p: &SchedulerParams, seed: u64) -> (Option<String>, AllocMetric) {
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    let placed = select(v, j, g, &[], None, p, &Seeded::new(seed), &mut m);
    (placed.map(|p| p.node_id), m)
}

fn scored(m: &AllocMetric) -> usize {
    m.score_meta_data.as_ref().map_or(0, Vec::len)
}

// req: SCH-003 (ranking: bin-pack)
#[test]
fn the_best_scored_node_wins() {
    let v = MemView::new("global")
        .with_node(node("empty", 8192))
        .with_node(node("half", 8192))
        .with_alloc(busy("half", 4096));
    for seed in 0..5 {
        let (placed, m) = run(&v, &job("service", 1), &params(), seed);
        assert_eq!(placed.as_deref(), Some("half"), "seed {seed}");
        let meta = m.score_meta_data.unwrap();
        assert_eq!(meta[0].node_id, "half");
        assert!(meta[0].norm_score >= meta[1].norm_score);
        assert!(meta[0].scores.as_ref().unwrap().contains_key("binpack"));
    }
    // Spread prefers the empty one.
    let spread = SchedulerParams {
        algorithm: Algorithm::Spread,
        ..params()
    };
    assert_eq!(
        run(&v, &job("service", 1), &spread, 0).0.as_deref(),
        Some("empty")
    );
}

// req: SCH-003 (limit iterator)
#[test]
fn batch_scores_two_nodes() {
    let (placed, m) = run(&cluster(5), &job("batch", 1), &params(), 1);
    assert!(placed.is_some());
    assert_eq!(scored(&m), 2);
    assert_eq!(
        scored(&run(&cluster(5), &job("sysbatch", 1), &params(), 1).1),
        2
    );
}

// req: SCH-003 (limit iterator)
#[test]
fn service_scores_log2_nodes() {
    assert_eq!(
        scored(&run(&cluster(16), &job("service", 1), &params(), 1).1),
        4
    );
    assert_eq!(
        scored(&run(&cluster(20), &job("service", 1), &params(), 1).1),
        5
    );
    assert_eq!(
        scored(&run(&cluster(1), &job("service", 1), &params(), 1).1),
        1
    );
    assert_eq!(
        scored(&run(&cluster(3), &job("service", 1), &params(), 1).1),
        2
    );
}

// req: SCH-003 (NodeLimitForFeasibilityChecks)
#[test]
fn affinity_scores_up_to_the_group_count_and_the_limit() {
    let mut j = job("service", 3);
    j.affinities = Some(vec![Affinity {
        l_target: "${node.datacenter}".into(),
        operand: "=".into(),
        r_target: "dc1".into(),
        weight: 50,
    }]);
    assert_eq!(scored(&run(&cluster(10), &j, &params(), 1).1), 3);
    let tight = SchedulerParams {
        node_limit: 2,
        ..params()
    };
    assert_eq!(scored(&run(&cluster(10), &j, &tight, 1).1), 2);
    let m = run(&cluster(10), &j, &params(), 1).1;
    let first = &m.score_meta_data.unwrap()[0];
    assert_eq!(first.scores.as_ref().unwrap()["node-affinity"], 1.0);
}

// req: SCH-005 (resources: exhaustion metrics)
#[test]
fn exhaustion_is_counted_by_dimension_and_class() {
    let mut ports = job("service", 1);
    ports.task_groups.as_mut().unwrap()[0].networks = Some(vec![NetworkResource {
        reserved_ports: Some(vec![Port {
            label: "http".into(),
            value: 80,
            ..Default::default()
        }]),
        ..Default::default()
    }]);
    let v = MemView::new("global")
        .with_node(node("small", 100))
        .with_node(Node {
            node_class: "big".into(),
            computed_class: "v1:big".into(),
            ..node("noports", 8192)
        });
    let (placed, m) = run(&v, &ports, &params(), 1);
    assert_eq!(placed, None);
    assert_eq!(m.nodes_evaluated, 2);
    assert_eq!(m.nodes_exhausted, 2);
    let mut dims = m.dimension_exhausted.unwrap();
    dims.sort_keys();
    assert_eq!(
        dims,
        IndexMap::from([
            ("memory".to_string(), 1),
            ("network: host network default".to_string(), 1)
        ])
    );
    let mut classes = m.class_exhausted.unwrap();
    classes.sort_keys();
    assert_eq!(
        classes,
        IndexMap::from([("big".to_string(), 1), ("std".to_string(), 1)])
    );
}

// req: SCH-002 (feasibility metrics through selection)
#[test]
fn no_fitting_node_returns_none_with_metrics() {
    let v = MemView::new("global").with_node(Node {
        status: "down".into(),
        ..node("down", 8192)
    });
    let (placed, m) = run(&v, &job("service", 1), &params(), 1);
    assert_eq!(placed, None);
    assert_eq!((m.nodes_evaluated, m.nodes_filtered), (1, 1));
    assert_eq!(scored(&m), 0);
    assert_eq!(
        run(&MemView::new("global"), &job("service", 1), &params(), 1).0,
        None
    );
}

// req: SCH-003 (seeded randomness)
#[test]
fn the_same_seed_picks_the_same_node() {
    let v = cluster(30);
    let j = job("batch", 1);
    let picks: Vec<Option<String>> = (0..8).map(|s| run(&v, &j, &params(), s).0).collect();
    for (s, pick) in picks.iter().enumerate() {
        assert_eq!(&run(&v, &j, &params(), s as u64).0, pick);
    }
    let distinct: std::collections::BTreeSet<_> = picks.iter().collect();
    assert!(distinct.len() > 1, "seeds should spread picks: {picks:?}");
}

// req: SCH-003 (scheduler_algorithm, per node pool)
#[test]
fn params_take_pool_overrides() {
    let cfg = SchedulerConfiguration {
        scheduler_algorithm: "spread".into(),
        memory_oversubscription_enabled: true,
        node_limit_for_feasibility_checks: 0,
        preemption_config: PreemptionConfig::default(),
        ..Default::default()
    };
    let p = SchedulerParams::of(&cfg, None);
    assert_eq!(
        (p.algorithm, p.oversubscription, p.node_limit),
        (Algorithm::Spread, true, 100)
    );
    let pool = NodePool {
        name: "gpu".into(),
        scheduler_configuration: Some(Box::new(NodePoolSchedulerConfiguration {
            scheduler_algorithm: "binpack".into(),
            memory_oversubscription_enabled: Some(false),
        })),
        ..Default::default()
    };
    let p = SchedulerParams::of(&cfg, Some(&pool));
    assert_eq!(
        (p.algorithm, p.oversubscription),
        (Algorithm::Binpack, false)
    );
    let unset = NodePool {
        scheduler_configuration: Some(Box::new(NodePoolSchedulerConfiguration::default())),
        ..pool
    };
    let p = SchedulerParams::of(&SchedulerConfiguration::default(), Some(&unset));
    assert_eq!(
        (p.algorithm, p.oversubscription, p.node_limit),
        (Algorithm::Binpack, false, 100)
    );
    let limited = SchedulerConfiguration {
        node_limit_for_feasibility_checks: 7,
        ..Default::default()
    };
    assert_eq!(SchedulerParams::of(&limited, None).node_limit, 7);
}

fn reschedule_tracker(prev: &[&str]) -> rsmad_structs::RescheduleTracker {
    rsmad_structs::RescheduleTracker {
        events: Some(
            prev.iter()
                .map(|n| rsmad_structs::RescheduleEvent {
                    prev_node_id: (*n).into(),
                    ..Default::default()
                })
                .collect(),
        ),
    }
}

// req: SCH-003 (ranking: proposed placements, job anti-affinity, reschedule penalty)
#[test]
fn proposed_placements_and_previous_nodes_count_against_a_node() {
    use rsmad_scheduler::distinct::Proposed;
    let v = cluster(2);
    let j = job("service", 4);
    let g = &j.task_groups.as_ref().unwrap()[0];
    // n00 already has three of the group proposed; n01 is preferred.
    let planned = [
        Proposed {
            node_id: "n00",
            task_group: "g",
        },
        Proposed {
            node_id: "n00",
            task_group: "g",
        },
        Proposed {
            node_id: "n00",
            task_group: "g",
        },
        Proposed {
            node_id: "n01",
            task_group: "other",
        },
    ];
    let mut m = AllocMetric::default();
    let placed = select(
        &v,
        &j,
        g,
        &planned,
        None,
        &params(),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    assert_eq!(placed.node_id, "n01");
    let meta = m.score_meta_data.unwrap();
    let n00 = meta.iter().find(|s| s.node_id == "n00").unwrap();
    assert_eq!(n00.scores.as_ref().unwrap()["job-anti-affinity"], -0.75);

    // The rescheduled allocation's node and its earlier nodes are penalised.
    let previous = Allocation {
        node_id: "n00".into(),
        reschedule_tracker: Some(Box::new(reschedule_tracker(&["n01"]))),
        ..Default::default()
    };
    let mut m = AllocMetric::default();
    select(
        &v,
        &j,
        g,
        &[],
        Some(&previous),
        &params(),
        &Seeded::new(1),
        &mut m,
    )
    .unwrap();
    for s in m.score_meta_data.unwrap() {
        assert_eq!(
            s.scores.unwrap()["node-reschedule-penalty"],
            -1.0,
            "{}",
            s.node_id
        );
    }
}

// req: SCH-003 (ranking: spread)
#[test]
fn group_spreads_and_task_affinities_score_and_limit() {
    let mut v = MemView::new("global");
    for (id, dc) in [("a1", "dc1"), ("a2", "dc1"), ("b1", "dc2"), ("x1", "eu1")] {
        v = v.with_node(Node {
            datacenter: dc.into(),
            ..node(id, 8192)
        });
    }
    // One allocation of the job already runs in dc1.
    v = v.with_alloc(Allocation {
        job_id: "web".into(),
        task_group: "g".into(),
        ..busy("a1", 0)
    });
    let mut j = job("service", 2);
    j.datacenters = Some(vec!["dc*".into()]);
    {
        let g = &mut j.task_groups.as_mut().unwrap()[0];
        g.spreads = Some(vec![rsmad_structs::Spread {
            attribute: "${node.datacenter}".into(),
            weight: 100,
            spread_target: None,
        }]);
        g.tasks.as_mut().unwrap()[0].affinities = Some(vec![Affinity {
            l_target: "${node.datacenter}".into(),
            operand: "=".into(),
            r_target: "dc2".into(),
            weight: 10,
        }]);
    }
    let (placed, m) = run(&v, &j, &params(), 3);
    // Spread and affinity both favour dc2.
    assert_eq!(placed.as_deref(), Some("b1"));
    // With preferences: the group count (2) nodes are scored.
    assert_eq!(scored(&m), 2);
}

// req: SCH-003 (limit iterator)
#[test]
fn the_service_limit_counts_only_nodes_in_scope() {
    let mut v = cluster(4);
    for i in 0..12 {
        v = v.with_node(Node {
            node_pool: "other".into(),
            ..node(&format!("p{i:02}"), 8192)
        });
    }
    // 4 nodes in scope: log2 = 2.
    assert_eq!(scored(&run(&v, &job("service", 1), &params(), 1).1), 2);
}

/// One node per dimension, each with room for two allocations of the
/// group but not three.
fn tight_cluster() -> MemView {
    let mut cpu = node("cpu", 8192);
    cpu.node_resources.as_mut().unwrap().cpu.cpu_shares = 250;
    let memory = node("memory", 600);
    let mut disk = node("disk", 8192);
    disk.node_resources.as_mut().unwrap().disk.disk_mb = 700;
    MemView::new("global")
        .with_node(cpu)
        .with_node(memory)
        .with_node(disk)
}

fn disk_job() -> Job {
    let mut j = job("service", 3);
    j.task_groups.as_mut().unwrap()[0].ephemeral_disk =
        Some(Box::new(rsmad_structs::EphemeralDisk {
            size_mb: 300,
            ..Default::default()
        }));
    j
}

// req: SCH-005 (resources: placements in the plan)
#[test]
fn placements_in_the_plan_use_up_the_node() {
    use rsmad_scheduler::distinct::Proposed;
    let all = tight_cluster();
    let j = disk_job();
    let g = &j.task_groups.as_ref().unwrap()[0];
    let on = |n: &'static str, k: usize| {
        vec![
            Proposed {
                node_id: n,
                task_group: "g"
            };
            k
        ]
    };
    for node in ["cpu", "memory", "disk"] {
        // Only that node, so the node limit does not stop before it.
        let only = all.nodes.iter().find(|n| n.id == node).unwrap();
        let v = MemView::new("global").with_node((**only).clone());
        // One planned: room for one more.
        let mut m = AllocMetric::default();
        let one = on(node, 1);
        select(&v, &j, g, &one, None, &params(), &Seeded::new(1), &mut m);
        assert!(
            m.dimension_exhausted
                .as_ref()
                .is_none_or(|d| !d.contains_key(node)),
            "{node}"
        );
        // Two planned: full.
        let mut m = AllocMetric::default();
        let two = on(node, 2);
        select(&v, &j, g, &two, None, &params(), &Seeded::new(1), &mut m);
        assert_eq!(m.dimension_exhausted.as_ref().unwrap()[node], 1, "{node}");
        // Another group's placements are not this group's demand.
        let mut m = AllocMetric::default();
        let other = vec![
            Proposed {
                node_id: node,
                task_group: "other"
            };
            2
        ];
        select(&v, &j, g, &other, None, &params(), &Seeded::new(1), &mut m);
        assert!(m.dimension_exhausted.is_none(), "{node}");
    }
}

// req: SCH-003 (ranking: job anti-affinity)
#[test]
fn anti_affinity_counts_only_the_groups_live_allocations_on_the_node() {
    let mine = |id: &str, node: &str, group: &str| Allocation {
        id: id.into(),
        job_id: "web".into(),
        task_group: group.into(),
        ..busy(node, 0)
    };
    let v = cluster(2)
        .with_alloc(mine("a", "n00", "g"))
        .with_alloc(mine("a2", "n00", "g"))
        .with_alloc(mine("b", "n00", "other"))
        .with_alloc(mine("c", "n01", "g"))
        .with_alloc(Allocation {
            desired_status: "stop".into(),
            ..mine("d", "n00", "g")
        });
    let (_, m) = run(&v, &job("service", 4), &params(), 1);
    for s in m.score_meta_data.unwrap() {
        let want = if s.node_id == "n00" { -0.5 } else { -0.25 };
        assert_eq!(
            s.scores.unwrap()["job-anti-affinity"],
            want,
            "{}",
            s.node_id
        );
    }
}

// req: SCH-003 (NodeLimitForFeasibilityChecks)
#[test]
fn any_affinity_or_spread_switches_to_the_group_count_limit() {
    let affinity = || {
        Some(vec![Affinity {
            l_target: "${node.datacenter}".into(),
            operand: "=".into(),
            r_target: "dc1".into(),
            weight: 10,
        }])
    };
    let spread = || {
        Some(vec![rsmad_structs::Spread {
            attribute: "${node.datacenter}".into(),
            weight: 10,
            spread_target: None,
        }])
    };
    let base = job("service", 3);
    let variants: Vec<(&str, Job)> = vec![
        (
            "job spread",
            Job {
                spreads: spread(),
                ..base.clone()
            },
        ),
        ("group affinity", {
            let mut j = base.clone();
            j.task_groups.as_mut().unwrap()[0].affinities = affinity();
            j
        }),
        ("group spread", {
            let mut j = base.clone();
            j.task_groups.as_mut().unwrap()[0].spreads = spread();
            j
        }),
        ("task affinity", {
            let mut j = base.clone();
            j.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].affinities = affinity();
            j
        }),
    ];
    for (name, j) in variants {
        assert_eq!(scored(&run(&cluster(10), &j, &params(), 1).1), 3, "{name}");
    }
    // Empty lists are no preferences: log2(10) rounded up.
    let mut empty = Job {
        affinities: Some(vec![]),
        spreads: Some(vec![]),
        ..base
    };
    empty.task_groups.as_mut().unwrap()[0].affinities = Some(vec![]);
    empty.task_groups.as_mut().unwrap()[0].spreads = Some(vec![]);
    empty.task_groups.as_mut().unwrap()[0]
        .tasks
        .as_mut()
        .unwrap()[0]
        .affinities = Some(vec![]);
    assert_eq!(scored(&run(&cluster(10), &empty, &params(), 1).1), 4);
}

// req: SCH-003 (ranking: spread)
#[test]
fn spread_counts_the_jobs_allocations_per_value() {
    let v = MemView::new("global")
        .with_node(node("a1", 8192))
        .with_node(Node {
            datacenter: "dc2".into(),
            ..node("b1", 8192)
        })
        // The job's other group already runs in dc1, on a busy node.
        .with_alloc(Allocation {
            job_id: "web".into(),
            task_group: "other".into(),
            ..busy("a1", 4096)
        });
    let mut j = job("service", 2);
    j.spreads = Some(vec![rsmad_structs::Spread {
        attribute: "${node.datacenter}".into(),
        weight: 100,
        spread_target: None,
    }]);
    for seed in 0..4 {
        assert_eq!(
            run(&v, &j, &params(), seed).0.as_deref(),
            Some("b1"),
            "seed {seed}"
        );
    }
}

// req: SCH-002 (placement metrics across placements)
#[test]
fn metrics_add_up_over_placements() {
    let v = cluster(3);
    let j = job("service", 2);
    let g = &j.task_groups.as_ref().unwrap()[0];
    let mut m = AllocMetric::default();
    select(&v, &j, g, &[], None, &params(), &Seeded::new(1), &mut m);
    let once = m.nodes_evaluated;
    select(&v, &j, g, &[], None, &params(), &Seeded::new(2), &mut m);
    assert_eq!(m.nodes_evaluated, 2 * once);
    assert_eq!(m.nodes_in_pool, 2 * once);
    assert_eq!(m.nodes_available.as_ref().unwrap()["dc1"], 2 * once);
}
