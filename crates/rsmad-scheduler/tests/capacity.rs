//! Node capacity and current usage (public client `reserved` docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeSet;

use indexmap::IndexMap;
use rsmad_scheduler::capacity::{Capacity, Usage};
use rsmad_structs::{
    AllocatedCpuResources, AllocatedDeviceResource, AllocatedMemoryResources, AllocatedPortMapping,
    AllocatedResources, AllocatedSharedResources, AllocatedTaskResources, Allocation,
    NetworkResource, Node, NodeCpuResources, NodeDiskResources, NodeMemoryResources,
    NodeReservedCpuResources, NodeReservedDiskResources, NodeReservedMemoryResources,
    NodeReservedResources, NodeResources, Port,
};

fn node() -> Node {
    Node {
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 8000,
                reservable_cpu_cores: Some((0..8).collect()),
                total_cpu_cores: 8,
            },
            memory: NodeMemoryResources { memory_mb: 16384 },
            disk: NodeDiskResources { disk_mb: 100_000 },
            ..Default::default()
        })),
        reserved_resources: Some(Box::new(NodeReservedResources {
            cpu: NodeReservedCpuResources {
                cpu_shares: 500,
                reserved_cpu_cores: Some(vec![0, 1]),
            },
            memory: NodeReservedMemoryResources { memory_mb: 1024 },
            disk: NodeReservedDiskResources { disk_mb: 5000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

// req: SCH-005 (resources: client reserved)
#[test]
fn capacity_subtracts_reservations() {
    assert_eq!(
        Capacity::of(&node()),
        Capacity {
            cpu_mhz: 7500,
            memory_mb: 15360,
            disk_mb: 95000,
            cores: (2..8).collect(),
            mhz_per_core: 1000,
        }
    );
    // Never below zero.
    let mut over = node();
    over.reserved_resources.as_mut().unwrap().memory.memory_mb = 99_999;
    assert_eq!(Capacity::of(&over).memory_mb, 0);
}

// req: SCH-005 (resources)
#[test]
fn nodes_without_resources_have_none() {
    assert_eq!(Capacity::of(&Node::default()), Capacity::default());
}

fn alloc(cpu: i64, cores: &[u16], memory: i64, disk: i64) -> Allocation {
    Allocation {
        desired_status: "run".into(),
        client_status: "running".into(),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: cpu,
                        reserved_cores: Some(cores.to_vec()),
                    },
                    memory: AllocatedMemoryResources {
                        memory_mb: memory,
                        memory_max_mb: memory * 2,
                    },
                    ..Default::default()
                }),
            )])),
            shared: AllocatedSharedResources {
                disk_mb: disk,
                ..Default::default()
            },
            ..Default::default()
        })),
        ..Default::default()
    }
}

// req: SCH-005 (resources)
#[test]
fn usage_sums_live_allocations_only() {
    let allocs = [
        alloc(100, &[], 256, 300),
        alloc(200, &[], 512, 100),
        Allocation {
            desired_status: "stop".into(),
            ..alloc(1000, &[], 1000, 1000)
        },
        Allocation {
            client_status: "complete".into(),
            ..alloc(1000, &[], 1000, 1000)
        },
        Allocation::default(),
    ];
    let u = Usage::of(allocs.iter());
    assert_eq!((u.cpu_mhz, u.memory_mb, u.disk_mb), (300, 768, 400));
}

// req: SCH-005 (resources: cores, ports, devices)
#[test]
fn usage_collects_ports_cores_and_device_ids() {
    let mut a = alloc(0, &[2, 3], 0, 0);
    let res = a.allocated_resources.as_mut().unwrap();
    res.shared.ports = Some(vec![
        AllocatedPortMapping {
            host_ip: "10.0.0.1".into(),
            label: "http".into(),
            value: 20001,
            ..Default::default()
        },
        AllocatedPortMapping {
            host_ip: "10.0.0.1".into(),
            label: "bogus".into(),
            value: -1,
            ..Default::default()
        },
    ]);
    res.shared.networks = Some(vec![NetworkResource {
        ip: "10.0.0.1".into(),
        reserved_ports: Some(vec![Port {
            value: 8080,
            ..Default::default()
        }]),
        ..Default::default()
    }]);
    let task = res
        .tasks
        .as_mut()
        .unwrap()
        .get_mut("t")
        .unwrap()
        .as_mut()
        .unwrap();
    task.networks = Some(vec![NetworkResource {
        ip: "10.0.0.2".into(),
        dynamic_ports: Some(vec![Port {
            value: 25000,
            ..Default::default()
        }]),
        ..Default::default()
    }]);
    task.devices = Some(vec![AllocatedDeviceResource {
        device_i_ds: Some(vec!["gpu-0".into(), "gpu-1".into()]),
        ..Default::default()
    }]);
    let u = Usage::of([a].iter());
    assert_eq!(u.cores, BTreeSet::from([2, 3]));
    assert_eq!(
        u.ports,
        BTreeSet::from([
            ("10.0.0.1".to_string(), 8080),
            ("10.0.0.1".to_string(), 20001),
            ("10.0.0.2".to_string(), 25000),
        ])
    );
    assert_eq!(
        u.device_ids,
        BTreeSet::from(["gpu-0".to_string(), "gpu-1".to_string()])
    );
}

// req: SCH-005 (resources: usage of the plan)
#[test]
fn usages_add_up() {
    let mut a = Usage {
        cpu_mhz: 1,
        memory_mb: 2,
        disk_mb: 3,
        cores: BTreeSet::from([1]),
        ports: BTreeSet::from([("ip".to_string(), 80)]),
        device_ids: BTreeSet::from(["g0".to_string()]),
    };
    a.add(&a.clone());
    assert_eq!((a.cpu_mhz, a.memory_mb, a.disk_mb), (2, 4, 6));
    assert_eq!(a.cores.len() + a.ports.len() + a.device_ids.len(), 3);
}
