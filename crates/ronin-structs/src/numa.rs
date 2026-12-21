//! `NumaTopology.Nodes`: the IDs of a node's NUMA nodes, one byte each.
//! The 2.0.7 reference sends them as raw bytes on the msgpack wire
//! (`a1 00` in `fixtures/wire/rpc/nomad-2.0.7/conns/000.c2s`) and as a
//! number list in the API's JSON (`[0]` in `fixtures/api/recorded`). The
//! schema types the field `[]uint8`; `cargo xtask structs-gen` puts this
//! type in its place.

use std::fmt;

use kiyome_gotypes::GoZero;
use serde::de::value::SeqAccessDeserializer;
use serde::de::{SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// NUMA node IDs: raw bytes in msgpack, a number list in JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NumaNodes(pub Vec<u8>);

impl GoZero for NumaNodes {
    fn is_go_zero(&self) -> bool {
        self.0.is_empty()
    }

    fn is_empty_collection(&self) -> bool {
        self.0.is_empty()
    }
}

impl Serialize for NumaNodes {
    /// Bytes: `kiyome-codec` writes them raw and `serde_json` as a number
    /// list, both as the reference does.
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(&self.0)
    }
}

/// Raw bytes (msgpack) or a number list (JSON).
struct NodesVisitor;

impl<'de> Visitor<'de> for NodesVisitor {
    type Value = NumaNodes;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NUMA node IDs")
    }

    fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<NumaNodes, E> {
        Ok(NumaNodes(v.to_vec()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<NumaNodes, A::Error> {
        Vec::deserialize(SeqAccessDeserializer::new(seq)).map(NumaNodes)
    }
}

impl<'de> Deserialize<'de> for NumaNodes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_bytes(NodesVisitor)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;

    // req: API-002 (the node's NUMA node IDs as the reference sends them)
    #[test]
    fn raw_bytes_in_msgpack_a_number_list_in_json() {
        // The captured msgpack value: a 1-byte str holding node ID 0.
        let nodes: NumaNodes = kiyome_codec::from_slice(&[0xa1, 0x00]).unwrap();
        assert_eq!(nodes, NumaNodes(vec![0]));
        assert_eq!(kiyome_codec::to_vec(&nodes).unwrap(), [0xa1, 0x00]);
        assert_eq!(serde_json::to_string(&nodes).unwrap(), "[0]");
        let from_json: NumaNodes = serde_json::from_str("[0, 1]").unwrap();
        assert_eq!(from_json, NumaNodes(vec![0, 1]));
        let value: NumaNodes = serde_json::from_value(serde_json::json!([0])).unwrap();
        assert_eq!(
            serde_json::to_value(&value).unwrap(),
            serde_json::json!([0])
        );
        let wrong = serde_json::from_str::<NumaNodes>("5").unwrap_err();
        assert!(
            wrong.to_string().contains("expected NUMA node IDs"),
            "{wrong}"
        );
        assert!(NumaNodes::default().is_go_zero());
        assert!(NumaNodes::default().is_empty_collection());
        assert!(!nodes.is_go_zero());
        assert!(!nodes.is_empty_collection());
    }
}
