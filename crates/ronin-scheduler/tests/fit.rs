//! Whether a group fits on a node, and what runs out (public `resources`
//! docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeSet;

use ronin_scheduler::ask::Ask;
use ronin_scheduler::capacity::{Capacity, Usage};
use ronin_scheduler::fit::fit;

fn cap() -> Capacity {
    Capacity {
        cpu_mhz: 1000,
        memory_mb: 1000,
        disk_mb: 1000,
        cores: vec![2, 3, 4, 5],
        mhz_per_core: 0,
    }
}

fn used() -> Usage {
    Usage {
        cpu_mhz: 400,
        memory_mb: 500,
        disk_mb: 100,
        cores: BTreeSet::from([2]),
        ..Default::default()
    }
}

fn ask(cpu: i64, cores: usize, memory: i64, disk: i64) -> Ask {
    Ask {
        cpu_mhz: cpu,
        cores,
        memory_mb: memory,
        memory_max_mb: memory,
        disk_mb: disk,
        ..Default::default()
    }
}

// req: SCH-005 (resources)
#[test]
fn fits_exactly_at_capacity() {
    let f = fit(&cap(), &used(), &ask(600, 0, 500, 900), false).unwrap();
    assert!((f.cpu_after - 1.0).abs() < 1e-9);
    assert!((f.memory_after - 1.0).abs() < 1e-9);
    let f = fit(&cap(), &used(), &ask(100, 0, 0, 0), false).unwrap();
    assert!((f.cpu_after - 0.5).abs() < 1e-9);
    assert!((f.memory_after - 0.5).abs() < 1e-9);
}

// req: SCH-005 (resources: exhaustion)
#[test]
fn each_dimension_reports_exhaustion() {
    for (a, dim) in [
        (ask(601, 0, 0, 0), "cpu"),
        (ask(0, 4, 0, 0), "cores"),
        (ask(0, 0, 501, 0), "memory"),
        (ask(0, 0, 0, 901), "disk"),
    ] {
        assert_eq!(fit(&cap(), &used(), &a, false).err().as_deref(), Some(dim));
    }
    // A node without capacity fits nothing, not even an empty ask's CPU.
    assert_eq!(
        fit(
            &Capacity::default(),
            &Usage::default(),
            &ask(1, 0, 0, 0),
            false
        )
        .err()
        .as_deref(),
        Some("cpu")
    );
}

// req: SCH-005 (resources: cores)
#[test]
fn cores_pick_the_lowest_free_ids() {
    let f = fit(&cap(), &used(), &ask(0, 2, 0, 0), false).unwrap();
    assert_eq!(f.cores, [3, 4]);
    assert_eq!(
        fit(&cap(), &used(), &ask(0, 0, 0, 0), false).unwrap().cores,
        [] as [u16; 0]
    );
}

// req: SCH-005 (resources: memory_max)
#[test]
fn memory_max_does_not_count() {
    let mut a = ask(0, 0, 500, 0);
    a.memory_max_mb = 4000;
    let f = fit(&cap(), &used(), &a, true).unwrap();
    assert_eq!(f.memory_max_mb, 4000);
    // Without oversubscription the limit is the reservation.
    let f = fit(&cap(), &used(), &a, false).unwrap();
    assert_eq!(f.memory_max_mb, 500);
}

// req: SCH-005 (resources)
#[test]
fn nothing_asked_of_nothing_fits_full() {
    let f = fit(
        &Capacity::default(),
        &Usage::default(),
        &ask(0, 0, 0, 0),
        false,
    )
    .unwrap();
    assert!((f.cpu_after - 1.0).abs() < 1e-9 && (f.memory_after - 1.0).abs() < 1e-9);
}

// req: SCH-005 (resources: cores take their MHz)
#[test]
fn cores_count_their_mhz() {
    let c = Capacity {
        mhz_per_core: 100,
        ..cap()
    };
    // 400 used + 2 cores of 100 MHz = 600.
    let f = fit(&c, &used(), &ask(0, 2, 0, 0), false).unwrap();
    assert_eq!(f.cpu_mhz, 200);
    assert_eq!(
        fit(&c, &used(), &ask(450, 2, 0, 0), false).err().as_deref(),
        Some("cpu")
    );
    assert_eq!(
        fit(&cap(), &used(), &ask(100, 0, 0, 0), false)
            .unwrap()
            .cpu_mhz,
        100
    );
}
