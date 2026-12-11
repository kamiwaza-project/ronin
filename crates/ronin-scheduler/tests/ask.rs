//! A task group's demand (public `resources`, `network`, `device` and
//! `ephemeral_disk` docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_scheduler::ask::{Ask, DeviceAsk, PortAsk};
use ronin_structs::{
    EphemeralDisk, NetworkResource, Port, RequestedDevice, Resources, Task, TaskGroup,
};

fn task(name: &str, res: Resources) -> Task {
    Task {
        name: name.into(),
        resources: Some(Box::new(res)),
        ..Default::default()
    }
}

fn group(tasks: Vec<Task>) -> TaskGroup {
    TaskGroup {
        name: "g".into(),
        tasks: Some(tasks),
        ephemeral_disk: Some(Box::new(EphemeralDisk {
            size_mb: 300,
            ..Default::default()
        })),
        ..Default::default()
    }
}

// req: SCH-005 (resources)
#[test]
fn tasks_add_up() {
    let a = Ask::of(&group(vec![
        task(
            "a",
            Resources {
                cpu: 100,
                memory_mb: 256,
                ..Default::default()
            },
        ),
        task(
            "b",
            Resources {
                cores: 2,
                memory_mb: 128,
                ..Default::default()
            },
        ),
        Task::default(),
    ]));
    assert_eq!(
        (a.cpu_mhz, a.cores, a.memory_mb, a.disk_mb),
        (100, 2, 384, 300)
    );
}

// req: SCH-005 (resources: secrets)
#[test]
fn secrets_count_as_memory() {
    let a = Ask::of(&group(vec![task(
        "a",
        Resources {
            memory_mb: 256,
            secrets_mb: 64,
            ..Default::default()
        },
    )]));
    assert_eq!(a.memory_mb, 320);
}

// req: SCH-005 (resources: memory_max)
#[test]
fn memory_max_defaults_to_memory() {
    let a = Ask::of(&group(vec![
        task(
            "a",
            Resources {
                memory_mb: 256,
                memory_max_mb: 1024,
                ..Default::default()
            },
        ),
        task(
            "b",
            Resources {
                memory_mb: 128,
                ..Default::default()
            },
        ),
    ]));
    assert_eq!(a.memory_max_mb, 1152);
}

fn port(label: &str, value: i64, host_network: &str) -> Port {
    Port {
        label: label.into(),
        value,
        to: 8080,
        host_network: host_network.into(),
    }
}

// req: SCH-005 (network: static and dynamic ports)
#[test]
fn static_and_dynamic_ports() {
    let mut g = group(vec![task(
        "a",
        Resources {
            networks: Some(vec![NetworkResource {
                dynamic_ports: Some(vec![port("metrics", 0, "")]),
                ..Default::default()
            }]),
            ..Default::default()
        },
    )]);
    g.networks = Some(vec![
        NetworkResource {
            reserved_ports: Some(vec![port("http", 80, "public")]),
            dynamic_ports: Some(vec![port("rpc", 0, "")]),
            ..Default::default()
        },
        // Only the first group network counts.
        NetworkResource {
            dynamic_ports: Some(vec![port("ignored", 0, "")]),
            ..Default::default()
        },
    ]);
    let want = |label: &str, value: Option<u16>, net: &str| PortAsk {
        label: label.into(),
        value,
        to: 8080,
        host_network: net.into(),
    };
    assert_eq!(
        Ask::of(&g).ports,
        [
            want("http", Some(80), "public"),
            want("rpc", None, "default"),
            want("metrics", None, "default"),
        ]
    );
}

// req: SCH-005 (devices)
#[test]
fn devices_keep_their_task() {
    let a = Ask::of(&group(vec![task(
        "gpu-task",
        Resources {
            devices: Some(vec![RequestedDevice {
                name: "nvidia/gpu".into(),
                count: 2,
                ..Default::default()
            }]),
            ..Default::default()
        },
    )]));
    assert_eq!(
        a.devices,
        [DeviceAsk {
            task: "gpu-task".into(),
            name: "nvidia/gpu".into(),
            count: 2,
            constraints: vec![],
            affinities: vec![],
        }]
    );
    // No ephemeral disk block: no disk.
    let mut g = group(vec![]);
    g.ephemeral_disk = None;
    assert_eq!(Ask::of(&g).disk_mb, 0);
}
