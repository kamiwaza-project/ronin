//! The change journal of a transaction: the objects it upserted or
//! deleted, for the event stream (H18, plan Q112).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;

use ronin_state::{Change, Object, StateStore};
use ronin_structs::variable::Variable;
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, JobSummary, Namespace, Node, NodePool,
    SchedulerConfiguration,
};

fn eval(id: &str, status: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "j".into(),
        status: status.into(),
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

fn alloc(id: &str) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "j".into(),
        ..Default::default()
    }
}

fn variable(path: &str) -> Variable {
    Variable {
        namespace: "default".into(),
        path: path.into(),
        ..Default::default()
    }
}

/// A change as `(kind, key, deleted)`, for comparing.
fn brief(c: &Change) -> (&'static str, String, bool) {
    let (kind, key) = match &c.object {
        Object::Job(j) => ("job", j.id.clone()),
        Object::Eval(e) => ("eval", format!("{}/{}", e.id, e.status)),
        Object::Alloc(a) => ("alloc", a.id.clone()),
        Object::Deployment(d) => ("deployment", d.id.clone()),
        Object::Node(n) => ("node", n.id.clone()),
        Object::NodePool(p) => ("pool", p.name.clone()),
        Object::Variable(v) => ("variable", v.path.clone()),
    };
    (kind, key, c.deleted)
}

// req: API-007 (each object once, with its last value, in the order of its
// first write; a deletion carries the deleted object)
#[test]
fn changes_keep_the_last_value_in_first_write_order() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_alloc(alloc("x"));
    txn.commit();

    let mut txn = store.txn(2).unwrap();
    assert!(txn.changes().is_empty(), "a new transaction has no changes");
    txn.upsert_eval(eval("a", "pending"));
    txn.upsert_job(job("jj"));
    txn.upsert_eval(eval("a", "complete"));
    let deleted = txn.delete_alloc("x").unwrap();
    let changes = txn.changes();
    assert_eq!(
        changes.iter().map(brief).collect::<Vec<_>>(),
        [
            ("eval", "a/complete".to_owned(), false),
            ("job", "jj".to_owned(), false),
            ("alloc", "x".to_owned(), true),
        ]
    );
    match &changes[2].object {
        Object::Alloc(a) => assert!(Arc::ptr_eq(a, &deleted), "the deleted object"),
        other => panic!("{other:?}"),
    }
}

// req: API-007 (every journaled table: an upsert, then its deletion, keeps
// one entry, deleted)
#[test]
fn every_journaled_table_upserts_and_deletes() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(job("j"));
    txn.upsert_eval(eval("e", "pending"));
    txn.upsert_alloc(alloc("a"));
    txn.upsert_deployment(Deployment {
        id: "d".into(),
        ..Default::default()
    });
    txn.upsert_node(Node {
        id: "n".into(),
        ..Default::default()
    });
    txn.upsert_node_pool(NodePool {
        name: "p".into(),
        ..Default::default()
    });
    txn.upsert_variable(variable("v"));
    let upserted: Vec<_> = txn.changes().iter().map(brief).collect();
    assert_eq!(
        upserted,
        [
            ("job", "j".to_owned(), false),
            ("eval", "e/pending".to_owned(), false),
            ("alloc", "a".to_owned(), false),
            ("deployment", "d".to_owned(), false),
            ("node", "n".to_owned(), false),
            ("pool", "p".to_owned(), false),
            ("variable", "v".to_owned(), false),
        ]
    );
    txn.delete_job("default", "j").unwrap();
    txn.delete_eval("e").unwrap();
    txn.delete_alloc("a").unwrap();
    txn.delete_deployment("d").unwrap();
    txn.delete_node("n").unwrap();
    txn.delete_node_pool("p").unwrap();
    txn.delete_variable("default", "v").unwrap();
    let deleted: Vec<_> = txn.changes().iter().map(brief).collect();
    let expected: Vec<_> = upserted
        .into_iter()
        .map(|(kind, key, _)| (kind, key, true))
        .collect();
    assert_eq!(deleted, expected);

    // An object deleted and written again is a write.
    txn.upsert_job(job("j"));
    assert_eq!(brief(&txn.changes()[0]), ("job", "j".to_owned(), false));
}

// req: API-007 (objects of the same ID in other namespaces are other
// objects)
#[test]
fn namespaced_keys_are_distinct() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job(job("j"));
    txn.upsert_job(Job {
        namespace: "other".into(),
        ..job("j")
    });
    txn.upsert_variable(variable("v"));
    txn.upsert_variable(Variable {
        namespace: "other".into(),
        ..variable("v")
    });
    assert_eq!(txn.changes().len(), 4);
}

// req: API-007 (summaries, versions, namespaces and configurations emit
// nothing; a delete of a missing object changes nothing)
#[test]
fn changes_skip_other_tables() {
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_job_summary(JobSummary {
        job_id: "j".into(),
        namespace: "default".into(),
        ..Default::default()
    });
    txn.upsert_job_version(job("j"));
    txn.upsert_namespace(Namespace {
        name: "other".into(),
        ..Default::default()
    });
    txn.set_scheduler_config(SchedulerConfiguration::default());
    txn.delete_job_summary("default", "j");
    txn.delete_job_version("default", "j", 0);
    txn.delete_namespace("other");
    assert!(txn.delete_job("default", "nope").is_none());
    assert!(txn.delete_eval("nope").is_none());
    assert!(txn.delete_alloc("nope").is_none());
    assert!(txn.delete_deployment("nope").is_none());
    assert!(txn.delete_node("nope").is_none());
    assert!(txn.delete_node_pool("nope").is_none());
    assert!(txn.delete_variable("default", "nope").is_none());
    assert!(txn.changes().is_empty(), "{:?}", txn.changes());
}
