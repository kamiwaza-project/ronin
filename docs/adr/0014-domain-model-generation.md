# ADR-0014: Domain types generated from the wire schema

- Status: Accepted
- Date: 2026-10-15
- Spec: [02-clean-room.md](../spec/02-clean-room.md), [03-architecture.md](../spec/03-architecture.md) §2, [04-compatibility.md](../spec/04-compatibility.md) (WIRE-007, SNAP-001)
- Protocol: [docs/protocol/schema/](../protocol/schema/README.md)

## Context

`ronin-structs` needs Nomad's wire types: about 200 structs and 1,000 fields, which must encode byte-identically to Go in msgpack and identically in JSON. Captures alone cannot give complete types: Nomad 2.0.7 leaves most fields out while they are zero (omitempty), so fields that happened to be zero never appear.

## Decision

1. **Schema documents are the source.** The protocol team keeps machine-readable facts in `docs/protocol/schema/`:
   - a base extracted with `go/ast` from MPL-2.0 Nomad v1.6.5 (the last MPL release, checked per tag);
   - an overlay of 2.0.7 changes, every entry with evidence from captures, recordings or public docs.
2. **Code is generated from the schema.** `cargo xtask structs-gen` generates the Rust types; CI fails on a stale file (`--check`).
3. **Every capture is checked.** `cargo xtask schema-check` validates every captured msgpack object and recorded JSON response against the schema. CI fails on unexplained differences.
4. **Go semantics are explicit in the types:**
   - nil versus empty: `Option<Vec>`, `Option<IndexMap>`;
   - Go map order: `IndexMap`;
   - omitempty: the `GoZero` trait;
   - format-specific fields: generated `Serialize` impls;
   - `time.Time`, `[]byte` and `net.IP` have different forms in msgpack and JSON;
   - fields nil in every capture stay opaque (lossless) until evidence shows their type.

## Evidence

- `schema-check` is clean on all 2.0.7 samples (RPC bodies, snapshot records, API recordings).
- All 167 typed samples (every RPC body and snapshot record the schema covers) decode into the generated types and re-encode **byte-identically** (`crates/ronin-structs/tests/corpus.rs`).
- Wire facts found on the way and recorded in `docs/protocol/rpc.md`:
  - `time.Time` is 15 raw bytes;
  - nil embedded struct pointers write their promoted fields as nil;
  - a duplicate `NodePool` key in identity claims;
  - nil values in maps of pointers;
  - zero times are `null` in JSON.

## Consequences

- Changing a type means changing the schema (with evidence), then regenerating; hand edits to `generated.rs` fail CI.
- ronin's own field types (for example `NumaNodes`) are an override table in `xtask/src/structs_gen.rs`, applied after generation; an override whose anchor moves fails the generator loudly.
- Behaviour goes in hand-written code next to the generated types (`impl` blocks in other modules), not in the generator.
- A 2.0.x or 2.1 baseline bump is a new overlay file plus captures.
- `generated.rs` is exempt from line coverage (COV-6 register); its gate is the corpus round trip plus the generator's tests.
- `ronin-codec` moved to layer 0, so `ronin-structs` can keep undocumented values as the codec's lossless `Value`.
- JSON output parity (e.g. Go's float formatting) is checked by the `compat-api` suite when the HTTP layer exists. The types already produce Nomad's keys, omitempty and time/bytes forms.

## Alternatives considered

- **Hand-written types from the schema:** more flexibility per type, but 200 types of manual transcription with drift risk; the schema and checks would be needed anyway.
- **Types from captures only (no MPL source):** fields that are always zero in captures would stay unknown, and completeness would depend on how many workloads get recorded.
