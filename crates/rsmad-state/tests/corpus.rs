//! Loads the records of the recorded Nomad 2.0.7 snapshot into the store and
//! checks that the indexes agree with the data (SNAP-001 groundwork).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use rsmad_state::{StateStore, Table};
use rsmad_structs::{
    Allocation, Deployment, Evaluation, Job, JobSummary, Namespace, Node, NodePool,
    SnapshotIndexEntry,
};

// req: SNAP-001, STS-2
#[test]
fn recorded_snapshot_loads_with_consistent_indexes() {
    let path = rsmad_testkit::wire::corpus_dir().join("nomad-2.0.7/snapshot.snap");
    let archive = std::fs::read(&path).unwrap();
    let records = rsmad_testkit::wire::snapshot_records(&archive, "snapshot.snap").unwrap();

    let mut store = StateStore::new();
    let mut txn = store.txn(21).unwrap();
    let mut table_indexes = Vec::new();
    for r in &records {
        let b = r.bytes.as_slice();
        match r.label.trim_start_matches("snapshot ") {
            "0" => txn.upsert_node(rsmad_codec::from_slice::<Node>(b).unwrap()),
            "1" => txn.upsert_job(rsmad_codec::from_slice::<Job>(b).unwrap()),
            "2" => table_indexes.push(rsmad_codec::from_slice::<SnapshotIndexEntry>(b).unwrap()),
            "3" => txn.upsert_eval(rsmad_codec::from_slice::<Evaluation>(b).unwrap()),
            "4" => txn.upsert_alloc(rsmad_codec::from_slice::<Allocation>(b).unwrap()),
            "7" => txn.upsert_job_summary(rsmad_codec::from_slice::<JobSummary>(b).unwrap()),
            "9" => txn.upsert_job_version(rsmad_codec::from_slice::<Job>(b).unwrap()),
            "10" => txn.upsert_deployment(rsmad_codec::from_slice::<Deployment>(b).unwrap()),
            "28" => txn.upsert_node_pool(rsmad_codec::from_slice::<NodePool>(b).unwrap()),
            "64" => txn.upsert_namespace(rsmad_codec::from_slice::<Namespace>(b).unwrap()),
            _ => {}
        }
    }
    let mut restored = 0;
    for e in &table_indexes {
        if let Some(t) = Table::from_name(&e.key) {
            txn.set_table_index(t, e.value);
            restored += 1;
        }
    }
    let s = txn.commit();

    // Every table the store has appears in the capture's index records.
    assert_eq!(restored, Table::ALL.len(), "{table_indexes:?}");
    for e in &table_indexes {
        if let Some(t) = Table::from_name(&e.key) {
            assert_eq!(s.table_index(t), e.value);
        }
    }

    assert!(s.nodes().count() > 0);
    assert!(s.allocs().count() > 0);
    assert!(s.jobs().count() > 0);
    assert!(s.namespace("default").is_some());
    assert!(s.node_pool("default").is_some());

    for n in s.nodes() {
        assert!(s.nodes_by_pool(&n.node_pool).any(|m| m.id == n.id));
    }
    for a in s.allocs() {
        assert!(
            s.node(&a.node_id).is_some(),
            "alloc {} on unknown node",
            a.id
        );
        assert!(s.allocs_by_node(&a.node_id).any(|x| x.id == a.id));
        assert!(
            s.allocs_by_job(&a.namespace, &a.job_id)
                .any(|x| x.id == a.id)
        );
        assert!(s.allocs_by_eval(&a.eval_id).any(|x| x.id == a.id));
        assert!(
            s.job_versions(&a.namespace, &a.job_id).count() > 0,
            "alloc {} of a job without versions",
            a.id
        );
    }
    for j in s.jobs() {
        assert!(s.job_version(&j.namespace, &j.id, j.version).is_some());
        assert!(s.job_summary(&j.namespace, &j.id).is_some());
    }
    for e in s.evals() {
        assert!(
            s.evals_by_job(&e.namespace, &e.job_id)
                .any(|x| x.id == e.id)
        );
    }
    for d in s.deployments() {
        assert!(
            s.deployments_by_job(&d.namespace, &d.job_id)
                .any(|x| x.id == d.id)
        );
    }
}
