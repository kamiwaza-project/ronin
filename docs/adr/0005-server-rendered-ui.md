# ADR-0005: Server-rendered UI with askama, htmx 4 and Tabler

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

The UI must cover the Ember UI's feature set without an SPA build chain (D-10).

## Decision

Render HTML on the server with askama templates; use htmx 4 for partial updates and SSE for live data; style with vendored Tabler 1.6. xterm.js is the only JS island (exec).

## Consequences

- UI handlers share the service layer and ACL checks with /v1.
- Strict CSP and no Node in the product build; Node is used only for Playwright tests.

## Alternatives considered

- Port the Ember UI: HashiCorp assets and code are not reusable (CR-6).
- React/Svelte SPA: duplicate authorisation logic and a JS build chain.
