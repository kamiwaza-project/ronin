//! The scheduler's read-only view of the cluster (spec 03 §2: the
//! scheduler may not depend on the state store).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_scheduler::testing::MemView;
use ronin_scheduler::view::ClusterView;
use ronin_structs::{Allocation, Job, Node};

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        ..Default::default()
    }
}

fn job(id: &str) -> Job {
    Job {
        id: id.into(),
        namespace: "default".into(),
        ..Default::default()
    }
}

fn alloc(id: &str, node: &str, job: &str) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: job.into(),
        ..Default::default()
    }
}

fn ids<'a, T: 'a + AsRef<str>>(it: impl Iterator<Item = T>) -> Vec<String> {
    it.map(|s| s.as_ref().to_owned()).collect()
}

// req: SCH-007 (the scheduler reads state through its own view)
#[test]
fn memview_answers_every_query() {
    let v = MemView::new("global")
        .with_node(node("n1"))
        .with_node(node("n2"))
        .with_job(job("web"))
        .with_job(job("api"))
        .with_alloc(alloc("a1", "n1", "web"))
        .with_alloc(alloc("a2", "n2", "web"))
        .with_alloc(alloc("a3", "n1", "api"));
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
    assert!(v.allocs_by_job("other", "web").next().is_none());
    assert_eq!(v.job("default", "api").unwrap().id, "api");
    assert!(v.job("other", "api").is_none());
    assert_eq!(v.region(), "global");
}
