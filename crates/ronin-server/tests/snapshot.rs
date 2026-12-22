//! Snapshot saves of the committed state (SNAP-001, SNAP-002; jobs HTTP API
//! plan H16, Q100).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_fsm::archive::{Configuration, Server, SnapshotMeta, read_archive};
use ronin_state::StateStore;

/// The 2.0.7 capture snapshot.
fn captured() -> Vec<u8> {
    std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
    ))
    .unwrap()
}

fn meta(index: u64) -> SnapshotMeta {
    SnapshotMeta::new(
        1,
        index,
        1_797_407_281_898,
        Configuration {
            servers: vec![Server {
                suffrage: 0,
                id: "45cb11f6-1dfe-0d41-e125-7e7f6045803e".into(),
                address: "127.0.0.1:4647".into(),
            }],
        },
        1,
    )
}

// req: SNAP-002 (a save reads back: its meta as given, its state the
// committed one; plan Q100)
#[test]
fn a_saved_snapshot_reads_back() {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let state = store.reader().snapshot();
    let bytes = ronin_server::snapshot::save(&state, &meta(state.index()), 1_797_407_281).unwrap();
    let archive = read_archive(bytes.as_slice()).unwrap();
    assert_eq!(archive.meta.id, "1-1-1797407281898");
    assert_eq!(archive.meta.index, 1);
    assert_eq!(archive.meta.peers, vec!["127.0.0.1:4647".to_owned()]);
    let mut other = StateStore::new();
    let restored = other.restore(1, &archive.state_bin).unwrap();
    assert_eq!(restored.scheduler_config(), state.scheduler_config());
    assert_eq!(restored.node_pools().count(), state.node_pools().count());
    assert_eq!(restored.namespaces().count(), 1);
}

// req: SNAP-001, SNAP-002 (a save after restoring the capture keeps the
// records ronin does not model, byte for byte; plan Q100, Q106)
#[test]
fn save_keeps_opaque_records() {
    let captured = read_archive(captured().as_slice()).unwrap();
    let mut store = StateStore::new();
    let state = store
        .restore(captured.meta.index, &captured.state_bin)
        .unwrap();
    let opaque: Vec<(u8, Vec<u8>)> = state
        .opaque_records()
        .map(|(k, v)| (k, v.to_vec()))
        .collect();
    assert!(opaque.iter().any(|(k, _)| *k == 22), "encrypted variables");
    let bytes = ronin_server::snapshot::save(&state, &meta(state.index()), 0).unwrap();
    let saved = read_archive(bytes.as_slice()).unwrap();
    let mut again = StateStore::new();
    let back = again.restore(saved.meta.index, &saved.state_bin).unwrap();
    let back_opaque: Vec<(u8, Vec<u8>)> = back
        .opaque_records()
        .map(|(k, v)| (k, v.to_vec()))
        .collect();
    assert_eq!(back_opaque, opaque);
    assert_eq!(back.jobs().count(), state.jobs().count());
}

/// The fewest decoded elements `state_bin` restores within.
fn elements(state_bin: &[u8]) -> u64 {
    let (mut lo, mut hi) = (0, 1 << 40);
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if StateStore::decode_snapshot_with_budget(state_bin, mid).is_ok() {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

// req: SNAP-001 (calibrates `ronin_state::MAX_RESTORE_ELEMENTS`: run with
// `--run-ignored only --no-capture` and keep its doc comment in step)
#[test]
#[ignore = "measurement"]
fn measure_restore_elements() {
    let captured = read_archive(captured().as_slice()).unwrap();
    println!(
        "capture: {} bytes, {} elements",
        captured.state_bin.len(),
        elements(&captured.state_bin)
    );

    // 10 000 jobs of 3 allocations each, from the capture's largest ones.
    let template = StateStore::new()
        .restore(captured.meta.index, &captured.state_bin)
        .unwrap();
    let job = template
        .jobs()
        .max_by_key(|j| kiyome_codec::to_vec(&***j).unwrap().len())
        .unwrap();
    let alloc = template
        .allocs()
        .max_by_key(|a| kiyome_codec::to_vec(&***a).unwrap().len())
        .unwrap();
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    for j in 0..10_000 {
        let id = format!("job-{j}");
        txn.upsert_job(ronin_structs::Job {
            id: id.clone(),
            ..(**job).clone()
        });
        for a in 0..3 {
            txn.upsert_alloc(ronin_structs::Allocation {
                id: format!("{j:08}-0000-0000-0000-{a:012}"),
                job_id: id.clone(),
                ..(**alloc).clone()
            });
        }
    }
    let state = txn.commit();
    let bytes = ronin_server::snapshot::save(&state, &meta(state.index()), 0).unwrap();
    let saved = read_archive(bytes.as_slice()).unwrap();
    println!(
        "10 000 jobs x 3 allocs: {} archive bytes, {} state.bin bytes, {} elements",
        bytes.len(),
        saved.state_bin.len(),
        elements(&saved.state_bin)
    );
}
