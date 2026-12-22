# ADR-0004: Serf/memberlist implementation

- Status: Accepted; superseded in part by [ADR-0016](0016-shared-crates.md): implemented on kiyome-gossip, not in-house in `ronin-gossip` (see the note below)
- Date: 2026-10-15
- Spec: [04-compatibility.md](../spec/04-compatibility.md) (WIRE-003, WIRE-006, WIRE-008), [12-decisions.md](../spec/12-decisions.md)
- Protocol: [docs/protocol/gossip.md](../protocol/gossip.md)

## Context

WIRE-003/006 require gossip interoperability with Go Nomad: ronin servers and Go servers must share one Serf LAN pool, and regions must federate over the WAN pool, with interoperable encryption keys. Nomad 2.0.7 embeds hashicorp/memberlist v0.7.0 and serf v0.11.0.

The candidate was the `memberlist` crate 0.8.5 (with `serf` 0.5.2), a Rust port of both.

## Decision

Implement memberlist and Serf in-house in `ronin-gossip`, from `docs/protocol/gossip.md`. Do not use the `memberlist`/`serf` crates.

**Superseded in part (2026-12-22).** The protocol is implemented once in kiyome-gossip, shared with unsu (ADR-0016), not in `ronin-gossip`. `ronin-gossip` holds the Nomad layer only: the server tags, the member name, the protocol versions, the timings and limits, and the merge check. Its interop with a Nomad 2.0.7 server pool is verified by `devenv/scripts/gossip-interop.sh` (`docs/protocol/gossip.md` §6). The rest of this ADR stands.

## Evidence

`spikes/gossip-memberlist` runs Go reference nodes built from the exact library versions in Nomad 2.0.7 (`run.sh`), plus the Nomad 2.0.7 reference server (`reference.sh`):

| Check | Result |
|---|---|
| `memberlist` crate 0.8.5 joins a Go memberlist node | **Rejected.** Go: `msgpack decode error [pos 1]: only encoded map or array can be decoded into a struct`. The crates use their own protobuf-like encoding; their READMEs state they are not wire-compatible with Go. |
| In-house prototype (~700 lines: msgpack, framing, AES-GCM, LZW, CRC, push/pull, ping/ack, refutation) joins Go memberlist, and Go joins it | Pass, plaintext and encrypted |
| The same in Serf mode (tags in meta, Serf push/pull state) | Pass, plaintext and encrypted. Go sees the Rust tags, logs no errors, and still sees the member alive after 6 s of probing. |
| Join the Nomad 2.0.7 server's LAN pool | Pass once Nomad server tags are set. `nomad server members` lists the Rust member as alive; Nomad then health-checks it over RPC. Without server tags, Nomad's merge delegate rejects it (`member '…' is not a server`). |

The prototype's dependencies are all small and maintained: `aes-gcm`, `weezl` (LZW, LSB order, 8-bit literals, which decodes Go's `compress/lzw` output), `crc32fast`, `getrandom`.

## Consequences

- `ronin-gossip` owns the protocol, including probing, suspicion, indirect pings, Serf intents, events, queries and keyring queries. Those were outside the spike; see the open items in `docs/protocol/gossip.md` §7.
- The msgpack subset in ronin-gossip must write the old spec (raw strings, alphabetical struct fields), as go-msgpack does. This finding also applies to the RPC codec spike (WIRE-007).
- Interop tests against Go nodes from `spikes/gossip-memberlist/go-node` move into the Phase 1 compat suite; the reference-server join becomes a system test.
- ronin servers must publish Nomad's server tag set (`fixtures/wire/gossip/`). The `build` value is OQ-03.

## Alternatives considered

- **`memberlist`/`serf` crates:** not wire-compatible. Making them so would mean a custom transport plus re-encoding every message (the authors call it possible but "not recommended"), which leaves little of the crates in use.
- **Fork of the crates with a msgpack codec:** the message model, versioning and Serf state differ from Go's throughout; the fork would diverge from upstream immediately.
