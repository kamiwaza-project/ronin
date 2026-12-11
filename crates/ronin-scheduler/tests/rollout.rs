//! Rollout pacing: `max_parallel`, canaries and deployments (SCH-001).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_scheduler::rollout::{Progress, Rollout, plan};
use ronin_structs::UpdateStrategy;

fn strategy(max_parallel: i64, canary: i64) -> UpdateStrategy {
    UpdateStrategy {
        max_parallel,
        canary,
        ..Default::default()
    }
}

fn progress(old: usize) -> Progress {
    Progress {
        old,
        ..Default::default()
    }
}

// req: SCH-001 (max_parallel = 0 updates without a deployment)
#[test]
fn max_parallel_zero_replaces_everything() {
    let want = Rollout {
        canaries: 0,
        destructive: 5,
        needs_deployment: false,
    };
    assert_eq!(plan(Some(&strategy(0, 2)), &progress(5)), want);
    assert_eq!(plan(None, &progress(5)), want);
    assert_eq!(plan(Some(&strategy(-1, 0)), &progress(5)), want);
}

// req: SCH-001 (canaries are placed first; the rest waits for promotion)
#[test]
fn canaries_come_first_and_block_the_rest() {
    let s = strategy(2, 3);
    assert_eq!(
        plan(Some(&s), &progress(5)),
        Rollout {
            canaries: 3,
            destructive: 0,
            needs_deployment: true,
        }
    );
    let mut p = progress(5);
    p.canaries_placed = 2;
    assert_eq!(plan(Some(&s), &p).canaries, 1);
    p.canaries_placed = 4;
    assert_eq!(
        plan(Some(&s), &p),
        Rollout {
            canaries: 0,
            destructive: 0,
            needs_deployment: true,
        }
    );
    // Nothing to update: no canaries.
    assert_eq!(plan(Some(&s), &progress(0)), Rollout::default());
}

// req: SCH-001 (after promotion the rest rolls max_parallel at a time)
#[test]
fn promotion_rolls_max_parallel_at_a_time() {
    let s = strategy(2, 3);
    let mut p = progress(5);
    p.canaries_placed = 3;
    p.promoted = true;
    assert_eq!(
        plan(Some(&s), &p),
        Rollout {
            canaries: 0,
            destructive: 2,
            needs_deployment: true,
        }
    );
    let no_canary = strategy(2, 0);
    assert_eq!(plan(Some(&no_canary), &progress(5)).destructive, 2);
    assert_eq!(plan(Some(&no_canary), &progress(1)).destructive, 1);
}

// req: SCH-001 (allocations not yet healthy hold max_parallel slots)
#[test]
fn unhealthy_new_allocations_hold_the_rollout() {
    let s = strategy(3, 0);
    let mut p = progress(5);
    p.in_flight = 2;
    assert_eq!(plan(Some(&s), &p).destructive, 1);
    p.in_flight = 3;
    assert_eq!(plan(Some(&s), &p).destructive, 0);
    p.in_flight = 7;
    assert_eq!(plan(Some(&s), &p).destructive, 0);
    assert!(plan(Some(&s), &p).needs_deployment);
}

// req: SCH-001 (a failed deployment stops new placements)
#[test]
fn a_failed_deployment_stops_placing() {
    let mut p = progress(5);
    p.failed = true;
    p.place = 2;
    assert_eq!(plan(Some(&strategy(2, 1)), &p), Rollout::default());
}

// req: SCH-001 (initial placements of a group with an update block are
// tracked by a deployment)
#[test]
fn placements_need_a_deployment_with_max_parallel() {
    let mut p = progress(0);
    assert!(!plan(Some(&strategy(2, 0)), &p).needs_deployment);
    p.place = 3;
    assert_eq!(
        plan(Some(&strategy(2, 0)), &p),
        Rollout {
            canaries: 0,
            destructive: 0,
            needs_deployment: true,
        }
    );
    assert!(!plan(Some(&strategy(0, 0)), &p).needs_deployment);
}
