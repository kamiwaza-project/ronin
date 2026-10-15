# ADR-0004: Serf/memberlist implementation

- Status: Spike
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

WIRE-003/006 require gossip interoperability with Go Nomad (Serf over memberlist).

## Decision

Spike the `memberlist` crate (0.8.x) against Go members. If the conformance suite passes it is adopted; otherwise rsmad-gossip implements the protocol from `docs/protocol/gossip.md`.

## Consequences

- Decision recorded after the spike.

## Alternatives considered

- Always build in-house.
