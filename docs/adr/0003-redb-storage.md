# ADR-0003: redb for Raft log and client state

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

openraft needs a durable log store; the client needs a crash-safe state database. The candidates were redb 4.x (copy-on-write B-tree) and fjall 3.x (LSM tree).

## Decision

Use redb 4.x for both, with immediate durability on every commit.

## Evidence (Phase 0 spike)

- `ronin-raft::log_store::RedbLogStore` passes openraft's storage conformance suite (`openraft::testing::Suite`).
- Turmoil cluster simulations pass with redb files on disk: replication, an isolated leader that cannot commit, crash and restart from disk, and catch-up through snapshot install after log purge.
- Benchmark (`crates/ronin-raft/benches/log_append.rs`): 2048 entries of 300 bytes, fsync per commit, best of 3, dev VM (Podman machine on Apple silicon, virtio disk, about 4,200 raw fsyncs/s):

| Case | redb | fjall |
|---|---|---|
| append, batch 1 | 4,837 entries/s | 6,983 entries/s |
| append, batch 16 | 36,158 entries/s | 54,354 entries/s |
| append, batch 64 | 144,885 entries/s | 197,546 entries/s |
| range read | 72.9 M entries/s | 22.0 M entries/s |

Both engines are bound by fsync. fjall appends 1.3–1.45× faster; redb reads ranges 3.3× faster, and log replication reads ranges. At realistic batch sizes redb sustains well over 100k durable entries/s, far above the write rate of a scheduler cluster.

## Consequences

- One embedded engine for the Raft log and the client state database.
- The benchmark is re-run on Linux bare-metal CI runners before GA (NFR-2); a large regression reopens this ADR.
- Benchmarks must run on a disk that honours fsync; `/tmp` in the dev container does not.

## Alternatives considered

- fjall 3.x: faster appends, slower range reads, a second engine to operate.
- SQLite: C dependency, slower appends.
