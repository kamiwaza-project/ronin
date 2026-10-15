//! report DIR: splits the corpus and prints round-trip results.
use std::collections::BTreeMap;
use std::path::PathBuf;

use spike_codec_msgpack::{corpus, features, round_trip, round_trip_rmpv};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = PathBuf::from(std::env::args().nth(1).expect("report DIR"));
    let conns = dir.join("conns");
    for entry in std::fs::read_dir(&conns)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "c2s") {
            let split = spike_codec_msgpack::rpc::split(
                &std::fs::read(&path)?,
                &std::fs::read(path.with_extension("s2c"))?,
            )?;
            let mut types: BTreeMap<u8, usize> = BTreeMap::new();
            for m in &split.messages {
                *types.entry(m.stream_type).or_default() += 1;
            }
            println!(
                "{}: preamble 0x{:02x}, {} yamux frames, {} streams, messages per stream type {types:?}, incomplete {:?}",
                path.display(),
                split.preamble.unwrap_or(0),
                split.frames,
                split.streams,
                split.incomplete
            );
        }
    }
    let samples = corpus(&dir)?;
    let mut ours_ok = 0;
    let mut rmpv_ok = 0;
    let mut bytes = 0;
    let mut methods: BTreeMap<String, usize> = BTreeMap::new();
    let mut kinds = BTreeMap::new();
    for s in &samples {
        bytes += s.bytes.len();
        match round_trip(&s.bytes) {
            Ok(()) => ours_ok += 1,
            Err(e) => println!("MISMATCH {} {:?}: {e}", s.origin, s.method),
        }
        if round_trip_rmpv(&s.bytes) {
            rmpv_ok += 1;
        }
        if let Some(m) = &s.method {
            *methods
                .entry(m.trim_end_matches(" [header]").to_string())
                .or_default() += 1;
        }
        features(&s.bytes, &mut kinds);
    }
    println!("messages: {} ({} bytes)", samples.len(), bytes);
    println!("go rules round trip: {ours_ok}/{}", samples.len());
    println!("rmpv round trip:     {rmpv_ok}/{}", samples.len());
    println!("value kinds: {kinds:?}");
    let (sorted, unsorted) = spike_codec_msgpack::map_order(&samples);
    println!(
        "string-keyed maps with >1 entry: {sorted} in sorted key order, {} not:",
        unsorted.len()
    );
    for u in unsorted.iter().take(10) {
        println!("  {u}");
    }
    println!("methods/records ({}):", methods.len());
    for (m, n) in methods {
        println!("  {n:4}  {m}");
    }
    Ok(())
}
