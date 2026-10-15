# ADR-0006: exec driver isolation

- Status: Spike
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

The `exec` driver needs namespaces, cgroups v2, pivot_root, seccomp and capabilities.

## Decision

Spike youki's `libcontainer` (0.7.x) against the driver semantics in spec 06 §4. Adopt it if it covers them; otherwise implement in rsmad-sys.

## Consequences

- Decision recorded after the spike.

## Alternatives considered

- Shell out to runc/crun: external runtime dependency.
