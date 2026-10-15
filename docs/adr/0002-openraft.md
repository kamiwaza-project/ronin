# ADR-0002: openraft for consensus

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

rsmad needs Raft. Reimplementing hashicorp/raft wire-compatibly would allow mixed Go/Rust server groups but is large and risky.

## Decision

Use openraft 0.9.x (latest stable). Raft traffic is rsmad-internal over an rsmad-rpc stream type.

## Evidence (Phase 0 spike)

`rsmad-raft` wires openraft 0.9.25 to the redb log store (ADR-0003) and a stream transport that runs over tokio TCP and turmoil's simulated network. Deterministic turmoil tests cover replication, leader isolation (the isolated leader cannot commit; the majority elects a new leader and continues; the old leader discards its uncommitted entry after healing), crash and restart from disk, and snapshot install for a node that fell behind a purged log. Line coverage 98.6 %, branch coverage 100 %, mutation score 100 % excluding one documented equivalent mutant.

## Consequences

- Go and Rust servers cannot share a Raft group (NG-2); servers migrate via snapshot restore (SNAP-001/002).
- Clients and federation stay wire-compatible (WIRE-001..003).
- Upgrading to openraft 0.10 needs a new ADR and the chaos suite.

## Alternatives considered

- Own hashicorp/raft-compatible implementation.
- openraft with a hashicorp transport adapter: membership models differ, correctness not guaranteed.
- tikv `raft`: no release since 2023.
