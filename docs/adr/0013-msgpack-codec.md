# ADR-0013: msgpack codec

- Status: Accepted
- Date: 2026-10-15
- Spec: [04-compatibility.md](../spec/04-compatibility.md) (WIRE-001/002/004/007, SNAP-001)
- Protocol: [rpc.md](../protocol/rpc.md), [snapshot.md](../protocol/snapshot.md)

## Context

Every Nomad RPC body, Raft log entry and snapshot record is msgpack written by go-msgpack v2. rsmad must read and write it so that Go clients, Go servers and Nomad snapshots interoperate. WIRE-007 asks for decode-then-re-encode to be byte-stable against captured fixtures.

## Decision

Write the msgpack codec in-house in `rsmad-codec`:

- a serde `Serializer`/`Deserializer` pair for typed structs in `rsmad-structs`, writing go-msgpack's rules (rpc.md §3): old-spec raw strings, smallest unsigned or signed integer form by the Rust field's signedness, float width by field type, struct fields in byte-wise sorted name order;
- Go `map` fields deserialize into an order-preserving map, so a decoded value re-encodes byte-identically. Maps rsmad builds itself are written sorted;
- a generic value type (as in the spike) for the framing layers, snapshots of unknown record types, and fixture tooling.

Do not use `rmp-serde` or `rmpv` for the wire.

## Evidence

`spikes/codec-msgpack` records a Nomad 2.0.7 client and server through a TCP proxy. The workload: register, heartbeats, allocation sync, a raw_exec job with a Nomad service and a variable-backed template, `alloc status/logs/fs`, job stop, then `operator snapshot save`. It splits the recording (preamble, yamux, RPC streams; snapshot tar, checksums, records) into 161 msgpack messages covering 13 RPC methods and 16 snapshot record types:

| Check | Result |
|---|---|
| Decode every message | 161 / 161 |
| Re-encode from a generic value tree with the Go rules, byte-identical | **161 / 161** |
| The same through `rmpv` 1.3.1 | 91 / 161 (writes `str8` and unsigned forms where Go wrote raw16 and signed) |
| String-keyed maps in sorted key order | 426 struct maps sorted. 16 Go maps unsorted (random iteration order). |
| yamux framing, snapshot `SHA256SUMS` | Valid, no partial messages |

`rmp-serde` writes strings through the same `rmp` primitives as `rmpv` (`str8` for 32–255 bytes), so it fails the same way. It also writes struct fields in declaration order.

## Consequences

- WIRE-007 is restated: byte-stable modulo Go map entry order, which Go itself randomises; rsmad's own output is deterministic (spec 04).
- `rsmad-structs` fields must declare signedness exactly as on the wire (`i64` vs `u64`), because it decides the encoding.
- The capture tool (`capture.sh` plus the recording proxy) moves into `cargo xtask fixtures` in Phase 1. The corpus grows per method, and the round-trip test becomes a `rsmad-codec` test over `fixtures/wire/rpc/`.
- Not covered yet: TLS upgrade, streaming RPC, `time.Time` encoding, server-to-server forwarding (rpc.md §5).

## Alternatives considered

- **`rmp-serde` with patches:** the string-width and field-order rules sit in its core encoder and in serde derive. Patching them amounts to writing the serializer anyway, while still carrying a dependency.
- **Byte-level passthrough (keep raw bytes for forwarded messages):** helps forwarding but not FSM/snapshot writes, which must produce new values. It remains an optimisation option for RPC forwarding.
