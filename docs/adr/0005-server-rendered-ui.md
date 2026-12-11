# ADR-0005: Server-rendered UI with askama, htmx 4 and Tabler

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

The UI must cover the Ember UI's feature set without an SPA build chain (D-10).

## Decision

Render HTML on the server with askama templates; use htmx 4 for partial updates and SSE for live data; style with vendored Tabler 1.6. xterm.js is the only JS island (exec).

## Evidence (Phase 0 spike)

`ronin-ui` contains a pattern spike (`/ui/spike`, run with `cargo run -p ronin-ui --example spike`) built from vendored Tabler 1.6.1, Tabler Icons 3.49.0 and htmx 4.0.0:

- Full page vs fragment on `HX-Request-Type: partial`; `<hx-partial>` for a second region; 422 validation fragments; no-JS form POST with a 303 redirect.
- Live updates over SSE with `innerMorph`; a second browser sees new items without reloading.
- Strict nonce CSP with Trusted Types and the `hx-csp` extension; CSRF token cookie with header and form-field checks.
- 27 Playwright tests pass in Chromium, Firefox and WebKit with zero CSP violations and zero axe (WCAG 2.2 AA) violations in light and dark themes. The cross-browser run caught a Firefox-only CSRF bug (assets fetched before the page's cookie was stored minted a second token); only HTML responses set the cookie now.
- Rust coverage of the crate: 99.5 % lines, 100 % branches.

## Consequences

- UI handlers share the service layer and ACL checks with /v1.
- Strict CSP and no Node in the product build; Node is used only for Playwright tests.

## Alternatives considered

- Port the Ember UI: HashiCorp assets and code are not reusable (CR-6).
- React/Svelte SPA: duplicate authorisation logic and a JS build chain.
