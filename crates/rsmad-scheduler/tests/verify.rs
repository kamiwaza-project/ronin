//! Verifying a node's new allocations against its latest state (STS-4:
//! the plan applier re-checks a plan before committing it).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use rsmad_scheduler::verify::node_takes;
use rsmad_structs::{
    AllocatedCpuResources, AllocatedDeviceResource, AllocatedMemoryResources, AllocatedPortMapping,
    AllocatedResources, AllocatedSharedResources, AllocatedTaskResources, Allocation, Node,
    NodeCpuResources, NodeDiskResources, NodeMemoryResources, NodeResources,
};

fn node() -> Node {
    Node {
        id: "n1".into(),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                total_cpu_cores: 4,
                reservable_cpu_cores: Some(vec![0, 1, 2, 3]),
            },
            memory: NodeMemoryResources { memory_mb: 1000 },
            disk: NodeDiskResources { disk_mb: 1000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

#[derive(Default, Clone)]
struct Res {
    cpu: i64,
    memory: i64,
    disk: i64,
    cores: Vec<u16>,
    port: Option<i64>,
    device: Option<&'static str>,
}

fn alloc(id: &str, r: &Res) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        allocated_resources: Some(Box::new(AllocatedResources {
            shared: AllocatedSharedResources {
                disk_mb: r.disk,
                ports: r.port.map(|p| {
                    vec![AllocatedPortMapping {
                        label: "http".into(),
                        value: p,
                        host_ip: "10.0.0.1".into(),
                        ..Default::default()
                    }]
                }),
                ..Default::default()
            },
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: r.cpu,
                        reserved_cores: Some(r.cores.clone()),
                    },
                    memory: AllocatedMemoryResources {
                        memory_mb: r.memory,
                        ..Default::default()
                    },
                    devices: r.device.map(|d| {
                        vec![AllocatedDeviceResource {
                            device_i_ds: Some(vec![d.to_string()]),
                            ..Default::default()
                        }]
                    }),
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn small() -> Res {
    Res {
        cpu: 100,
        memory: 100,
        disk: 100,
        ..Res::default()
    }
}

// req: STS-4 (the plan applier re-validates against the latest state)
#[test]
fn allocations_that_fit_pass() {
    let live = alloc("a", &small());
    let new = alloc("b", &small());
    assert_eq!(node_takes(&node(), &[&live], &[&new]), Ok(()));
    let big = alloc(
        "c",
        &Res {
            cpu: 800,
            memory: 800,
            disk: 800,
            ..small()
        },
    );
    assert_eq!(node_takes(&node(), &[&live], &[&new, &big]), Ok(()));
}

// req: STS-4 (the plan applier re-validates against the latest state)
#[test]
fn each_dimension_reports_its_reason() {
    let cases: [(&str, Res, Res); 6] = [
        (
            "cpu",
            Res {
                cpu: 600,
                ..small()
            },
            Res {
                cpu: 500,
                ..small()
            },
        ),
        (
            "memory",
            Res {
                memory: 600,
                ..small()
            },
            Res {
                memory: 500,
                ..small()
            },
        ),
        (
            "disk",
            Res {
                disk: 600,
                ..small()
            },
            Res {
                disk: 500,
                ..small()
            },
        ),
        (
            "cores",
            Res {
                cores: vec![1],
                ..small()
            },
            Res {
                cores: vec![1],
                ..small()
            },
        ),
        (
            "reserved port collision",
            Res {
                port: Some(8080),
                ..small()
            },
            Res {
                port: Some(8080),
                ..small()
            },
        ),
        (
            "device collision",
            Res {
                device: Some("gpu-0"),
                ..small()
            },
            Res {
                device: Some("gpu-0"),
                ..small()
            },
        ),
    ];
    for (reason, live, new) in cases {
        let (live, new) = (alloc("a", &live), alloc("b", &new));
        assert_eq!(
            node_takes(&node(), &[&live], &[&new]),
            Err(reason.to_string()),
            "{reason}"
        );
    }
    // A core the node does not have.
    let new = alloc(
        "b",
        &Res {
            cores: vec![7],
            ..small()
        },
    );
    assert_eq!(node_takes(&node(), &[], &[&new]), Err("cores".into()));
}

// req: STS-4 (placements of one plan must not collide either)
#[test]
fn two_new_allocations_collide_with_each_other() {
    let port = Res {
        port: Some(8080),
        ..small()
    };
    let (b, c) = (alloc("b", &port), alloc("c", &port));
    assert_eq!(
        node_takes(&node(), &[], &[&b, &c]),
        Err("reserved port collision".into())
    );
}

// req: STS-4 (only live allocations hold resources)
#[test]
fn stopped_allocations_do_not_count() {
    let full = Res {
        cpu: 1000,
        port: Some(8080),
        ..small()
    };
    let stopped = Allocation {
        desired_status: "stop".into(),
        ..alloc("a", &full)
    };
    let done = Allocation {
        client_status: "complete".into(),
        ..alloc("b", &full)
    };
    let new = alloc("c", &full);
    assert_eq!(node_takes(&node(), &[&stopped, &done], &[&new]), Ok(()));
}
