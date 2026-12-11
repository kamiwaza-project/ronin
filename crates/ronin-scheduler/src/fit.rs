//! Whether a group's demand fits the rest of a node's capacity (public
//! `resources` docs).
//!
//! Checked in order: exclusive cores (the lowest free reservable IDs),
//! CPU, memory, disk. Memory counts the reservation; `memory_max` never
//! counts against capacity, and is the task's limit only when the
//! scheduler allows memory oversubscription. Ports and devices are
//! assigned separately ([`crate::ports`], [`crate::devices`]). Exclusive
//! cores take their share of the CPU: each counts as the node's MHz per
//! core (the CPU concepts docs: no task runs on a core reserved for
//! another, and `cpu` tasks share what remains).
//!
//! A failure names the exhausted dimension: `cpu`, `cores`, `memory` or
//! `disk` (the exact strings Nomad reports are not documented, plan Q7).

use crate::ask::Ask;
use crate::capacity::{Capacity, Usage};

/// Dimension name: CPU.
pub const DIM_CPU: &str = "cpu";
/// Dimension name: exclusive cores.
pub const DIM_CORES: &str = "cores";
/// Dimension name: memory.
pub const DIM_MEMORY: &str = "memory";
/// Dimension name: disk.
pub const DIM_DISK: &str = "disk";

/// How a group fits on a node.
#[derive(Debug, Clone, PartialEq)]
pub struct Fit {
    /// The cores it gets.
    pub cores: Vec<u16>,
    /// The CPU it takes in MHz, cores included.
    pub cpu_mhz: i64,
    /// The memory limit in MB.
    pub memory_max_mb: i64,
    /// CPU in use after placing, as a fraction of capacity.
    pub cpu_after: f64,
    /// Memory in use after placing, as a fraction of capacity.
    pub memory_after: f64,
}

/// Fits `ask` into `cap` less `used`.
///
/// # Errors
/// The first exhausted dimension.
pub fn fit(cap: &Capacity, used: &Usage, ask: &Ask, oversubscription: bool) -> Result<Fit, String> {
    let cores: Vec<u16> = cap
        .cores
        .iter()
        .copied()
        .filter(|c| !used.cores.contains(c))
        .take(ask.cores)
        .collect();
    if cores.len() < ask.cores {
        return Err(DIM_CORES.to_owned());
    }
    let cores_mhz = i64::try_from(ask.cores)
        .unwrap_or(i64::MAX)
        .saturating_mul(cap.mhz_per_core);
    let ask_cpu = ask.cpu_mhz.saturating_add(cores_mhz);
    let cpu = used.cpu_mhz.saturating_add(ask_cpu);
    if cpu > cap.cpu_mhz {
        return Err(DIM_CPU.to_owned());
    }
    let memory = used.memory_mb + ask.memory_mb;
    if memory > cap.memory_mb {
        return Err(DIM_MEMORY.to_owned());
    }
    if used.disk_mb + ask.disk_mb > cap.disk_mb {
        return Err(DIM_DISK.to_owned());
    }
    Ok(Fit {
        cpu_mhz: ask_cpu,
        cores,
        memory_max_mb: if oversubscription {
            ask.memory_max_mb
        } else {
            ask.memory_mb
        },
        cpu_after: fraction(cpu, cap.cpu_mhz),
        memory_after: fraction(memory, cap.memory_mb),
    })
}

/// `part / whole`, full when there is no whole.
#[allow(clippy::cast_precision_loss)] // MHz and MB are far below 2^52
fn fraction(part: i64, whole: i64) -> f64 {
    if whole <= 0 {
        1.0
    } else {
        part as f64 / whole as f64
    }
}
