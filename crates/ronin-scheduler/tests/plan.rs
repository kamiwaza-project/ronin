//! The scheduler's plan and the evaluation's outcome (SCH-001, SCH-006).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::HashSet;

use ronin_scheduler::plan::{EvalStatus, Plan, PlannedAlloc, PlannedStop, stop_description};
use ronin_scheduler::reconcile::{NewDeployment, Place, StopReason};
use ronin_scheduler::score::Scores;
use ronin_scheduler::select::Placement;
use ronin_structs::{AllocMetric, PlanAnnotations};

// req: SCH-001 (evaluation statuses on the wire)
#[test]
fn eval_statuses_have_their_wire_strings() {
    assert_eq!(EvalStatus::Complete.as_str(), "complete");
    assert_eq!(EvalStatus::Failed.as_str(), "failed");
}

// req: SCH-001 (stopped allocations carry a description, plan Q19)
#[test]
fn every_stop_reason_has_a_description() {
    let all = [
        StopReason::JobStopped,
        StopReason::Shrink,
        StopReason::Destructive,
        StopReason::Migrate,
        StopReason::Lost,
        StopReason::ReconnectLoser,
        StopReason::Reschedule,
        StopReason::Canceled,
        StopReason::NodeInfeasible,
        StopReason::Preempted,
    ];
    let texts: HashSet<&str> = all.iter().map(|r| stop_description(*r)).collect();
    assert_eq!(texts.len(), all.len());
    assert!(texts.iter().all(|t| !t.is_empty()));
}

fn placed() -> PlannedAlloc {
    PlannedAlloc {
        place: Place {
            group: "g".into(),
            name: "web.g[0]".into(),
            index: 0,
            canary: false,
            previous: None,
            reschedule: false,
            node: None,
        },
        placement: Placement {
            node_id: "n1".into(),
            cpu_mhz: 0,
            memory_mb: 0,
            disk_mb: 0,
            cores: vec![],
            memory_max_mb: 0,
            ports: vec![],
            devices: vec![],
            scores: Scores::default(),
            preempted: vec![],
        },
        metric: AllocMetric::default(),
        in_deployment: false,
    }
}

/// An edit of a plan.
type Edit = Box<dyn Fn(&mut Plan)>;

// req: SCH-001 (a plan with nothing to write)
#[test]
fn an_empty_plan_is_empty() {
    let empty = Plan::default();
    assert!(empty.is_empty());
    let annotated = Plan {
        annotations: Some(PlanAnnotations::default()),
        eval_id: "e".into(),
        ..Plan::default()
    };
    assert!(annotated.is_empty());
    let edits: Vec<Edit> = vec![
        Box::new(|p| {
            p.stop.push(PlannedStop {
                alloc_id: "a".into(),
                node_id: "n".into(),
                reason: StopReason::Shrink,
                lost: false,
                description: stop_description(StopReason::Shrink),
            });
        }),
        Box::new(|p| p.place.push(placed())),
        Box::new(|p| p.in_place.push("a".into())),
        Box::new(|p| p.disconnect.push("a".into())),
        Box::new(|p| p.reconnect.push("a".into())),
        Box::new(|p| {
            p.deployment = Some(NewDeployment {
                groups: indexmap::IndexMap::new(),
            });
        }),
        Box::new(|p| p.cancel_deployment = Some("d".into())),
    ];
    for (i, edit) in edits.iter().enumerate() {
        let mut p = Plan::default();
        edit(&mut p);
        assert!(!p.is_empty(), "edit {i}");
    }
}
