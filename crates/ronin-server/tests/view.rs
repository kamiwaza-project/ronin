//! The scheduler's view of the committed state (spec 03 §2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_scheduler::view::ClusterView;
use ronin_server::view::StateView;
use ronin_state::StateStore;
use ronin_structs::{Allocation, Job, Node};

fn ids<'a>(it: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    it.collect()
}

// req: SCH-007 (the scheduler reads state through its own view)
#[test]
fn state_view_matches_the_state() {
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    for id in ["n1", "n2"] {
        txn.upsert_node(Node {
            id: id.into(),
            ..Default::default()
        });
    }
    for id in ["web", "api"] {
        txn.upsert_job(Job {
            id: id.into(),
            namespace: "default".into(),
            ..Default::default()
        });
    }
    for (id, node, job) in [
        ("a1", "n1", "web"),
        ("a2", "n2", "web"),
        ("a3", "n1", "api"),
    ] {
        txn.upsert_alloc(Allocation {
            id: id.into(),
            node_id: node.into(),
            namespace: "default".into(),
            job_id: job.into(),
            ..Default::default()
        });
    }
    let snap = txn.commit();
    let v = StateView::new(&snap, "global");
    assert_eq!(ids(v.nodes().map(|n| n.id.as_str())), ["n1", "n2"]);
    assert_eq!(v.node("n1").unwrap().id, "n1");
    assert!(v.node("n9").is_none());
    assert_eq!(
        ids(v.allocs_by_node("n1").map(|a| a.id.as_str())),
        ["a1", "a3"]
    );
    assert_eq!(
        ids(v.allocs_by_job("default", "web").map(|a| a.id.as_str())),
        ["a1", "a2"]
    );
    assert_eq!(v.job("default", "api").unwrap().id, "api");
    assert!(v.job("other", "api").is_none());
    assert_eq!(v.region(), "global");
}
