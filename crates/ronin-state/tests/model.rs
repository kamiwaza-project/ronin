//! Property test: random write sequences against a plain `BTreeMap` model.
//! Every secondary index lists exactly what a scan of the model finds, and
//! earlier snapshots never change.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;

use proptest::prelude::*;
use ronin_state::{Snapshot, StateStore, Table};
use ronin_structs::{Allocation, Deployment, Evaluation, Node};

const IDS: [&str; 4] = ["a", "ab", "b", "c"];
const GROUPS: [&str; 3] = ["", "x", "y"];

#[derive(Debug, Clone)]
enum Op {
    Alloc {
        id: usize,
        node: usize,
        job: usize,
        eval: usize,
        dep: usize,
    },
    DeleteAlloc(usize),
    Eval {
        id: usize,
        job: usize,
    },
    DeleteEval(usize),
    Deployment {
        id: usize,
        job: usize,
    },
    DeleteDeployment(usize),
    Node {
        id: usize,
        pool: usize,
    },
    DeleteNode(usize),
    Commit,
}

fn op() -> impl Strategy<Value = Op> {
    let id = 0..IDS.len();
    let g = || 0..GROUPS.len();
    prop_oneof![
        (id.clone(), g(), g(), g(), g()).prop_map(|(id, node, job, eval, dep)| Op::Alloc {
            id,
            node,
            job,
            eval,
            dep
        }),
        id.clone().prop_map(Op::DeleteAlloc),
        (id.clone(), g()).prop_map(|(id, job)| Op::Eval { id, job }),
        id.clone().prop_map(Op::DeleteEval),
        (id.clone(), g()).prop_map(|(id, job)| Op::Deployment { id, job }),
        id.clone().prop_map(Op::DeleteDeployment),
        (id.clone(), g()).prop_map(|(id, pool)| Op::Node { id, pool }),
        id.prop_map(Op::DeleteNode),
        Just(Op::Commit),
    ]
}

#[derive(Debug, Clone, Default)]
struct Model {
    allocs: BTreeMap<String, Allocation>,
    evals: BTreeMap<String, Evaluation>,
    deployments: BTreeMap<String, Deployment>,
    nodes: BTreeMap<String, Node>,
}

fn s(i: usize) -> String {
    IDS[i].to_owned()
}

fn g(i: usize) -> String {
    GROUPS[i].to_owned()
}

fn scan<T>(m: &BTreeMap<String, T>, f: impl Fn(&T) -> bool) -> Vec<String> {
    m.iter()
        .filter(|(_, v)| f(v))
        .map(|(k, _)| k.clone())
        .collect()
}

fn listed<'a, T: 'a>(
    it: impl Iterator<Item = &'a std::sync::Arc<T>>,
    id: impl Fn(&T) -> String,
) -> Vec<String> {
    it.map(|x| id(x)).collect()
}

fn check(snap: &Snapshot, m: &Model) {
    let aid = |a: &Allocation| a.id.clone();
    assert_eq!(listed(snap.allocs(), aid), scan(&m.allocs, |_| true));
    for grp in GROUPS {
        assert_eq!(
            listed(snap.allocs_by_node(grp), aid),
            scan(&m.allocs, |a| a.node_id == grp)
        );
        assert_eq!(
            listed(snap.allocs_by_job("default", grp), aid),
            scan(&m.allocs, |a| a.job_id == grp)
        );
        assert_eq!(
            listed(snap.allocs_by_eval(grp), aid),
            scan(&m.allocs, |a| a.eval_id == grp)
        );
        assert_eq!(
            listed(snap.allocs_by_deployment(grp), aid),
            scan(&m.allocs, |a| a.deployment_id == grp)
        );
        assert_eq!(
            listed(snap.evals_by_job("default", grp), |e| e.id.clone()),
            scan(&m.evals, |e| e.job_id == grp)
        );
        assert_eq!(
            listed(snap.deployments_by_job("default", grp), |d| d.id.clone()),
            scan(&m.deployments, |d| d.job_id == grp)
        );
        assert_eq!(
            listed(snap.nodes_by_pool(grp), |n| n.id.clone()),
            scan(&m.nodes, |n| n.node_pool == grp)
        );
    }
    for p in ["a", "b", ""] {
        assert_eq!(
            listed(snap.allocs_by_prefix(p), aid),
            scan(&m.allocs, |a| a.id.starts_with(p))
        );
    }
    assert_eq!(
        listed(snap.evals(), |e| e.id.clone()),
        scan(&m.evals, |_| true)
    );
    assert_eq!(
        listed(snap.deployments(), |d| d.id.clone()),
        scan(&m.deployments, |_| true)
    );
    assert_eq!(
        listed(snap.nodes(), |n| n.id.clone()),
        scan(&m.nodes, |_| true)
    );
}

proptest! {
    // req: STS-1, STS-2
    #[test]
    fn indexes_match_a_scan_and_snapshots_never_change(ops in prop::collection::vec(op(), 0..80)) {
        let mut store = StateStore::new();
        let mut model = Model::default();
        let mut history: Vec<(Snapshot, Model)> = vec![(store.snapshot(), model.clone())];
        let mut index = 1;
        let mut txn = store.txn(index).unwrap();
        for op in ops {
            match op {
                Op::Alloc { id, node, job, eval, dep } => {
                    let a = Allocation {
                        id: s(id),
                        namespace: "default".into(),
                        node_id: g(node),
                        job_id: g(job),
                        eval_id: g(eval),
                        deployment_id: g(dep),
                        ..Default::default()
                    };
                    model.allocs.insert(a.id.clone(), a.clone());
                    txn.upsert_alloc(a);
                }
                Op::DeleteAlloc(id) => {
                    prop_assert_eq!(txn.delete_alloc(IDS[id]).is_some(), model.allocs.remove(IDS[id]).is_some());
                }
                Op::Eval { id, job } => {
                    let e = Evaluation { id: s(id), namespace: "default".into(), job_id: g(job), ..Default::default() };
                    model.evals.insert(e.id.clone(), e.clone());
                    txn.upsert_eval(e);
                }
                Op::DeleteEval(id) => {
                    prop_assert_eq!(txn.delete_eval(IDS[id]).is_some(), model.evals.remove(IDS[id]).is_some());
                }
                Op::Deployment { id, job } => {
                    let d = Deployment { id: s(id), namespace: "default".into(), job_id: g(job), ..Default::default() };
                    model.deployments.insert(d.id.clone(), d.clone());
                    txn.upsert_deployment(d);
                }
                Op::DeleteDeployment(id) => {
                    prop_assert_eq!(txn.delete_deployment(IDS[id]).is_some(), model.deployments.remove(IDS[id]).is_some());
                }
                Op::Node { id, pool } => {
                    let n = Node { id: s(id), node_pool: g(pool), ..Default::default() };
                    model.nodes.insert(n.id.clone(), n.clone());
                    txn.upsert_node(n);
                }
                Op::DeleteNode(id) => {
                    prop_assert_eq!(txn.delete_node(IDS[id]).is_some(), model.nodes.remove(IDS[id]).is_some());
                }
                Op::Commit => {
                    let snap = txn.commit();
                    prop_assert_eq!(snap.index(), index);
                    check(&snap, &model);
                    history.push((snap, model.clone()));
                    index += 1;
                    txn = store.txn(index).unwrap();
                }
            }
        }
        drop(txn);
        for (snap, m) in &history {
            check(snap, m);
            prop_assert!(Table::ALL.iter().all(|&t| snap.table_index(t) <= snap.index()));
        }
    }
}
