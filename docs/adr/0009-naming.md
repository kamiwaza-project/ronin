# ADR-0009: Binary name rsmad with NOMAD_* compatibility

- Status: Superseded by [ADR-0015](0015-project-name-ronin.md) (the name is now `ronin`; the rest stands)
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

Using the Nomad name would raise trademark issues (D-07).

## Decision

The binary is `rsmad`, with no `nomad` alias. `NOMAD_*` environment variables, flags and config keys are honoured.

## Consequences

- Scripts call `rsmad` instead of `nomad`; everything else is unchanged.

## Alternatives considered

- Ship a `nomad` symlink.
- Ship as `nomad`.
