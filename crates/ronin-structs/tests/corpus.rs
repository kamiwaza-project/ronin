//! Every captured Nomad 2.0.7 object decodes into its generated type and
//! re-encodes byte-identically (WIRE-007, SNAP-001).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;

fn samples() -> BTreeMap<String, String> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/protocol/schema/samples.toml");
    let text = std::fs::read_to_string(path).unwrap();
    let table: toml::Table = toml::from_str(&text).unwrap();
    let mut out = BTreeMap::new();
    for (section, prefix) in [("rpc", ""), ("snapshot", "snapshot ")] {
        for (k, v) in table[section].as_table().unwrap() {
            out.insert(format!("{prefix}{k}"), v.as_str().unwrap().to_owned());
        }
    }
    out
}

// req: WIRE-007, SNAP-001
#[test]
fn typed_round_trip_is_byte_identical() {
    let samples = samples();
    let corpus = kiyome_testkit::wire::corpus().unwrap();
    let mut checked = 0;
    let mut failures = Vec::new();
    for m in &corpus {
        let ty = samples
            .get(&m.label)
            .unwrap_or_else(|| panic!("no sample type for {}", m.label));
        if ty == "-" {
            continue;
        }
        match ronin_structs::reencode_msgpack(ty, &m.bytes)
            .unwrap_or_else(|| panic!("no generated type {ty}"))
        {
            Ok(bytes) if bytes == m.bytes => checked += 1,
            Ok(bytes) => {
                let at = bytes
                    .iter()
                    .zip(&m.bytes)
                    .position(|(a, b)| a != b)
                    .unwrap_or(bytes.len().min(m.bytes.len()));
                failures.push(format!(
                    "{ty} from {}: differs at byte {at} (len {} vs {}): ours {:02x?} go {:02x?}",
                    m.origin,
                    bytes.len(),
                    m.bytes.len(),
                    &bytes[at..(at + 12).min(bytes.len())],
                    &m.bytes[at..(at + 12).min(m.bytes.len())]
                ));
            }
            Err(e) => failures.push(format!("{ty} from {}: {e}", m.origin)),
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} failed:\n{}",
        failures.len(),
        checked + failures.len(),
        failures.join("\n")
    );
    assert!(checked > 100, "only {checked} samples checked");
}
