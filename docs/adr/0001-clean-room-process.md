# ADR-0001: Clean-room two-team process

- Status: Accepted (counsel sign-off 2026-10-15, OQ-01)
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

Nomad ≥ 1.7 is licensed under BUSL-1.1. rsmad is Apache-2.0 and must not be a derivative work, yet it needs wire- and API-level compatibility (D-02).

## Decision

Split work into a protocol team, which documents observable behaviour and records fixtures, and an implementation team, which writes code only from those documents. A similarity scanner (`cargo xtask similarity`) runs in an isolated CI job against the BUSL tree.

## Consequences

- Implementation of an area cannot start before its protocol document exists.
- Contributors declare their team per epic (CONTRIBUTING.md).
- AI assistants are treated as possibly contaminated; prompts reference only `docs/`.

## Alternatives considered

- Port from MPL-2.0 Nomad 1.6.x: older feature set, still needs clean-room for 2.0 features.
- No process: unacceptable legal risk for distribution.
