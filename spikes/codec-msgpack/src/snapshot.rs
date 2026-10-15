//! Reads a `nomad operator snapshot save` archive (docs/protocol/snapshot.md):
//! gzip'd tar with `meta.json`, `state.bin` and `SHA256SUMS`; `state.bin` is
//! one msgpack header value followed by `[record type u8][msgpack value]`.

use std::collections::BTreeMap;
use std::io::Read;

use sha2::{Digest, Sha256};

use crate::msgpack::{Error, Value};

pub struct Snapshot {
    pub files: BTreeMap<String, Vec<u8>>,
    pub header: Vec<u8>,
    /// (record type, encoded value)
    pub records: Vec<(u8, Vec<u8>)>,
}

pub fn read(archive: &[u8]) -> Result<Snapshot, Box<dyn std::error::Error>> {
    let mut files = BTreeMap::new();
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(archive));
    for entry in tar.entries()? {
        let mut entry = entry?;
        let name = entry.path()?.to_string_lossy().into_owned();
        let mut data = Vec::new();
        entry.read_to_end(&mut data)?;
        files.insert(name, data);
    }
    let sums = std::str::from_utf8(files.get("SHA256SUMS").ok_or("no SHA256SUMS")?)?.to_owned();
    for line in sums.lines() {
        let (hash, name) = line.split_once("  ").ok_or("bad SHA256SUMS line")?;
        let data = files
            .get(name)
            .ok_or_else(|| format!("SHA256SUMS names missing {name}"))?;
        let actual: String = Sha256::digest(data)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        if actual != hash {
            return Err(format!("checksum mismatch for {name}").into());
        }
    }
    let state = files.get("state.bin").ok_or("no state.bin")?;
    let (_, used) = Value::decode(state)?;
    let header = state[..used].to_vec();
    let mut records = Vec::new();
    let mut pos = used;
    while pos < state.len() {
        let kind = state[pos];
        let (_, n) = Value::decode(&state[pos + 1..]).map_err(|e| match e {
            Error::Truncated => format!("record {} truncated", records.len()),
            Error::Invalid(s) => s,
        })?;
        records.push((kind, state[pos + 1..pos + 1 + n].to_vec()));
        pos += 1 + n;
    }
    Ok(Snapshot {
        files,
        header,
        records,
    })
}
