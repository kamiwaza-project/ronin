//! The plan queue and the plan applier (spec 05 §3, STS-4, scheduler plan
//! Q36, Q37).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use rsmad_server::applier::{PlanQueue, PlanResult, apply};
use rsmad_server::plan_request::PlanRequest;
use rsmad_state::{Snapshot, StateStore};
use rsmad_structs::{
    AllocatedCpuResources, AllocatedResources, AllocatedTaskResources, Allocation, Job, Node,
    NodeCpuResources, NodeMemoryResources, NodeResources,
};

fn node(id: &str, status: &str) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 1000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn alloc(id: &str, node: &str, cpu: i64) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: cpu,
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

fn stopped(a: Allocation) -> Allocation {
    Allocation {
        desired_status: "stop".into(),
        ..a
    }
}

/// Nodes `n1` and `n2` (ready) and `n3` (down); `allocs` running.
fn state(allocs: Vec<Allocation>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(42).unwrap();
    txn.upsert_node(node("n1", "ready"));
    txn.upsert_node(node("n2", "ready"));
    txn.upsert_node(node("n3", "down"));
    for a in allocs {
        txn.upsert_alloc(a);
    }
    txn.commit()
}

fn request(upsert: Vec<Allocation>, stop: Vec<Allocation>) -> PlanRequest {
    let by_node = |list: Vec<Allocation>| {
        let mut m: IndexMap<String, Vec<Allocation>> = IndexMap::new();
        for a in list {
            m.entry(a.node_id.clone()).or_default().push(a);
        }
        m
    };
    PlanRequest {
        eval_id: "e1".into(),
        priority: 50,
        job: Some(Arc::new(Job::default())),
        snapshot_index: 40,
        upsert: by_node(upsert),
        stop: by_node(stop),
        ..PlanRequest::default()
    }
}

fn ids(m: &IndexMap<String, Vec<Allocation>>) -> Vec<&str> {
    m.values().flatten().map(|a| a.id.as_str()).collect()
}

// req: STS-4 (a plan without conflicts is committed)
#[test]
fn a_plan_that_fits_is_committed_whole() {
    let s = state(vec![alloc("a", "n1", 500)]);
    let req = request(vec![alloc("b", "n1", 400), alloc("c", "n2", 900)], vec![]);
    let r = apply(&s, req.clone());
    assert_eq!(r.committed, req);
    assert!(r.rejected.is_empty());
    assert_eq!(r.refresh_index, None);
}

// req: STS-4 (partial rejection of a plan, refresh index)
#[test]
fn a_full_node_loses_its_new_allocations() {
    let s = state(vec![alloc("a", "n1", 500)]);
    let req = request(
        vec![
            alloc("b", "n1", 400),
            alloc("c", "n1", 400),
            alloc("d", "n2", 400),
        ],
        vec![],
    );
    let r = apply(&s, req);
    assert_eq!(ids(&r.committed.upsert), ["d"]);
    assert!(!r.committed.upsert.contains_key("n1"));
    assert_eq!(r.rejected, [("n1".to_string(), "cpu".to_string())]);
    assert_eq!(r.refresh_index, Some(42));
}

// req: STS-4 (the plan's own stops free room on their node)
#[test]
fn the_plans_own_stops_free_room() {
    let s = state(vec![alloc("a", "n1", 800)]);
    let req = request(
        vec![alloc("b", "n1", 800)],
        vec![stopped(alloc("a", "n1", 800))],
    );
    let r = apply(&s, req.clone());
    assert_eq!(r.committed, req);
    assert_eq!(r.refresh_index, None);
}

// req: STS-4 (placements on nodes that are gone or down are rejected)
#[test]
fn a_node_that_is_gone_or_down_rejects() {
    let s = state(vec![]);
    let req = request(
        vec![
            alloc("b", "n3", 100),
            alloc("c", "gone", 100),
            alloc("d", "n2", 100),
        ],
        vec![],
    );
    let r = apply(&s, req);
    assert_eq!(ids(&r.committed.upsert), ["d"]);
    assert_eq!(
        r.rejected,
        [
            ("n3".to_string(), "node is not ready".to_string()),
            ("gone".to_string(), "node not found".to_string())
        ]
    );
    assert_eq!(r.refresh_index, Some(42));
}

// req: STS-4 (all_at_once plans commit whole or not at all)
#[test]
fn all_at_once_rejects_everything() {
    let s = state(vec![alloc("a", "n1", 900), alloc("x", "n2", 100)]);
    let mut req = request(
        vec![alloc("b", "n1", 400), alloc("c", "n2", 100)],
        vec![stopped(alloc("x", "n2", 100))],
    );
    req.all_at_once = true;
    let r = apply(&s, req);
    assert!(r.committed.upsert.is_empty());
    assert!(r.committed.stop.is_empty());
    assert_eq!(r.rejected, [("n1".to_string(), "cpu".to_string())]);
    assert_eq!(r.refresh_index, Some(42));
}

// req: STS-4 (updates of allocations that vanished are skipped)
#[test]
fn stops_and_updates_of_vanished_allocations_are_skipped() {
    let s = state(vec![alloc("a", "n1", 100)]);
    // "gone" was garbage collected after the snapshot; "a" is updated in
    // place on a node that is now down: no new room is needed.
    let mut moved = alloc("a", "n3", 100);
    moved.modify_time = 7;
    // Committed allocations carry their create index; new ones have none.
    moved.create_index = 5;
    let req = request(vec![moved.clone()], vec![stopped(alloc("gone", "n2", 100))]);
    let r = apply(&s, req);
    assert!(r.committed.stop.is_empty());
    assert_eq!(ids(&r.committed.upsert), ["a"]);
    assert!(r.rejected.is_empty());
    assert_eq!(r.refresh_index, None);
}

fn result_of(r: &PlanResult) -> Vec<&str> {
    ids(&r.committed.upsert)
}

// req: spec 05 §3 (the plan queue orders by priority)
#[test]
fn the_queue_serves_priority_then_arrival() {
    let mut q = PlanQueue::default();
    let with = |id: &str, priority| PlanRequest {
        eval_id: id.into(),
        priority,
        ..PlanRequest::default()
    };
    let t1 = q.push(with("low", 10));
    let t2 = q.push(with("high-1", 90));
    let t3 = q.push(with("high-2", 90));
    assert_ne!(t1, t2);
    assert_eq!(q.len(), 3);
    let order: Vec<_> = std::iter::from_fn(|| q.pop())
        .map(|(t, p)| (t, p.eval_id))
        .collect();
    assert_eq!(
        order,
        [
            (t2, "high-1".to_string()),
            (t3, "high-2".to_string()),
            (t1, "low".to_string())
        ]
    );
    assert!(q.is_empty());
    q.push(with("x", 1));
    q.clear();
    assert_eq!(q.pop(), None);
    // Results name their allocations.
    let s = state(vec![]);
    let r = apply(&s, request(vec![alloc("b", "n1", 1)], vec![]));
    assert_eq!(result_of(&r), ["b"]);
}
