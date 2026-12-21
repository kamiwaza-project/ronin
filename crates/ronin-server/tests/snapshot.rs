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
