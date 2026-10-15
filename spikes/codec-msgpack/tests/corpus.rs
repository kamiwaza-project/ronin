//! WIRE-007 spike gate: every captured Nomad 2.0.7 message decodes and
//! re-encodes byte-identically under the Go rules.
use std::path::Path;

use spike_codec_msgpack::{corpus, round_trip};

#[test]
fn every_captured_message_round_trips() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/wire/rpc/nomad-2.0.7");
    let samples = corpus(&dir).expect("corpus loads, frames and snapshot checksums are valid");
    assert!(samples.len() > 100, "corpus too small: {}", samples.len());
    let failures: Vec<String> = samples
        .iter()
        .filter_map(|s| {
            round_trip(&s.bytes)
                .err()
                .map(|e| format!("{} {:?}: {e}", s.origin, s.method))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {} differ:\n{}",
        failures.len(),
        samples.len(),
        failures.join("\n")
    );
}

#[test]
fn connections_split_cleanly() {
    let conns =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/wire/rpc/nomad-2.0.7/conns");
    for entry in std::fs::read_dir(&conns).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "c2s") {
            let split = spike_codec_msgpack::rpc::split(
                &std::fs::read(&path).unwrap(),
                &std::fs::read(path.with_extension("s2c")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                split.preamble,
                Some(0x06),
                "{}: multiplex v2 preamble",
                path.display()
            );
            assert!(
                split.incomplete.is_empty(),
                "{}: {:?}",
                path.display(),
                split.incomplete
            );
        }
    }
}
