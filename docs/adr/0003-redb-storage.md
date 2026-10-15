# ADR-0003: redb for Raft log and client state

- Status: Proposed (confirm in Phase 0 spike)
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

openraft needs a durable log store; the client needs a crash-safe state database.

## Decision

Use redb 4.x for both, with fsync policy configurable.

## Consequences

- One embedded engine to operate and test.
- The Phase 0 spike measures append throughput against fjall 3.x (LSM) before acceptance.

## Alternatives considered

- fjall 3.x: better for write-heavy logs, second engine to maintain.
- SQLite: C dependency, slower appends.
