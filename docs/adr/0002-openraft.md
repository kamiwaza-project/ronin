# ADR-0002: openraft for consensus

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

rsmad needs Raft. Reimplementing hashicorp/raft wire-compatibly would allow mixed Go/Rust server groups but is large and risky.

## Decision

Use openraft 0.9.x (latest stable). Raft traffic is rsmad-internal over an rsmad-rpc stream type.

## Consequences

- Go and Rust servers cannot share a Raft group (NG-2); servers migrate via snapshot restore (SNAP-001/002).
- Clients and federation stay wire-compatible (WIRE-001..003).
- Upgrading to openraft 0.10 needs a new ADR and the chaos suite.

## Alternatives considered

- Own hashicorp/raft-compatible implementation.
- openraft with a hashicorp transport adapter: membership models differ, correctness not guaranteed.
- tikv `raft`: no release since 2023.
