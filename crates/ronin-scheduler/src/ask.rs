//! What a task group asks of a node (public `resources`, `network`,
//! `device` and `ephemeral_disk` docs).
//!
//! The demand is the sum over every task of the group (how task
//! lifecycles change it is not documented, plan Q8): CPU in MHz, exclusive
//! cores, memory (`memory` plus `secrets`), `memory_max` (or `memory` when
//! unset), and the group's ephemeral disk. Ports come from the group's
//! first network block and the tasks' networks; reserved ports are
//! static, dynamic ports are chosen at placement. Devices keep the task
//! that asks for them.

use ronin_structs::{Affinity, Constraint, NetworkResource, TaskGroup};

const DEFAULT_HOST_NETWORK: &str = "default";

/// A task group's demand. See the module docs.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Ask {
    /// CPU in MHz.
    pub cpu_mhz: i64,
    /// Exclusive cores.
    pub cores: usize,
    /// Memory in MB, secrets included.
    pub memory_mb: i64,
    /// The memory limit in MB, with oversubscription.
    pub memory_max_mb: i64,
    /// Ephemeral disk in MB.
    pub disk_mb: i64,
    /// Ports to allocate.
    pub ports: Vec<PortAsk>,
    /// Devices to allocate.
    pub devices: Vec<DeviceAsk>,
}

/// A port to allocate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortAsk {
    /// The port's label.
    pub label: String,
    /// The static port, or `None` for a dynamic one.
    pub value: Option<u16>,
    /// The port inside the task's network namespace.
    pub to: i64,
    /// The host network to allocate it on (`default` when unset).
    pub host_network: String,
}

/// Devices a task asks for.
#[derive(Debug, Clone, PartialEq)]
pub struct DeviceAsk {
    /// The task.
    pub task: String,
    /// `type`, `vendor/type` or `vendor/type/model`.
    pub name: String,
    /// How many instances.
    pub count: u64,
    /// Constraints on the device.
    pub constraints: Vec<Constraint>,
    /// Affinities for the device.
    pub affinities: Vec<Affinity>,
}

impl Ask {
    /// The demand of `group`.
    #[must_use]
    pub fn of(group: &TaskGroup) -> Self {
        let mut ask = Self {
            disk_mb: group.ephemeral_disk.as_ref().map_or(0, |d| d.size_mb),
            ..Self::default()
        };
        ask.add_ports(group.networks.iter().flatten().take(1));
        for task in group.tasks.iter().flatten() {
            let Some(res) = task.resources.as_deref() else {
                continue;
            };
            ask.cpu_mhz += res.cpu;
            ask.cores += usize::try_from(res.cores).unwrap_or(0);
            ask.memory_mb += res.memory_mb + res.secrets_mb;
            ask.memory_max_mb += if res.memory_max_mb == 0 {
                res.memory_mb
            } else {
                res.memory_max_mb
            };
            ask.add_ports(res.networks.iter().flatten());
            ask.devices
                .extend(res.devices.iter().flatten().map(|d| DeviceAsk {
                    task: task.name.clone(),
                    name: d.name.clone(),
                    count: d.count,
                    constraints: d.constraints.clone().unwrap_or_default(),
                    affinities: d.affinities.clone().unwrap_or_default(),
                }));
        }
        ask
    }

    fn add_ports<'a>(&mut self, networks: impl Iterator<Item = &'a NetworkResource>) {
        for n in networks {
            let fixed = n.reserved_ports.iter().flatten().map(|p| (p, true));
            let dynamic = n.dynamic_ports.iter().flatten().map(|p| (p, false));
            for (p, is_static) in fixed.chain(dynamic) {
                self.ports.push(PortAsk {
                    label: p.label.clone(),
                    value: if is_static {
                        u16::try_from(p.value).ok()
                    } else {
                        None
                    },
                    to: p.to,
                    host_network: if p.host_network.is_empty() {
                        DEFAULT_HOST_NETWORK.to_owned()
                    } else {
                        p.host_network.clone()
                    },
                });
            }
        }
    }
}
