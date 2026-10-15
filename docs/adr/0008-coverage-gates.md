# ADR-0008: Coverage gates and tooling

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

All code must be tested with measured coverage (D-09).

## Decision

cargo-llvm-cov with branch coverage on a pinned nightly; `cargo xtask coverage-gate` enforces per-crate thresholds from `coverage.toml` (90/80, 95/90 for critical crates) and forbids drops of more than 0.1 pp against `coverage-baseline.json`. Exemptions are registered by `cargo xtask exemptions`. cargo-mutants runs nightly on critical crates.

## Consequences

- Coverage from E2E and system runs is merged into the gate (COV-7).
- Skeleton crates pass as 'no code' until they contain code.

## Alternatives considered

- Workspace-wide threshold: lets small crates hide behind large ones.
