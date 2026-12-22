# ADR-0005: Server-rendered UI with askama, htmx 4 and Tabler

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

The UI must cover the Ember UI's feature set without an SPA build chain (D-10).

## Decision

Render HTML on the server with askama templates; use htmx 4 for partial updates and SSE for live data; style with vendored Tabler (latest release; see the 2026-12-22 note below). xterm.js is the only JS island (exec).

## Evidence (Phase 0 spike)

`ronin-ui` contains a pattern spike (`/ui/spike`, run with `cargo run -p ronin-ui --example spike`) built from vendored Tabler 1.6.1, Tabler Icons 3.49.0 and htmx 4.0.0 (the versions of the time; see the 2026-12-22 note below):

- Full page vs fragment on `HX-Request-Type: partial`; `<hx-partial>` for a second region; 422 validation fragments; no-JS form POST with a 303 redirect.
- Live updates over SSE with `innerMorph`; a second browser sees new items without reloading.
- Strict nonce CSP with Trusted Types and the `hx-csp` extension; CSRF token cookie with header and form-field checks.
- 27 Playwright tests pass in Chromium, Firefox and WebKit with zero CSP violations and zero axe (WCAG 2.2 AA) violations in light and dark themes. The cross-browser run caught a Firefox-only CSRF bug (assets fetched before the page's cookie was stored minted a second token); only HTML responses set the cookie now.
- Rust coverage of the crate: 99.5 % lines, 100 % branches.

## Update

2026-12-22 (user decision): versions track the latest Tabler release and the latest htmx 4.x release; exact versions are pinned in devenv/tools.toml, which arrives from kiyome-crates with each tag bump (DEV-012; Renovate raises the pins there), and vendored with ui-vendor.sh. Bumped to Tabler 1.8.5, Tabler Icons 3.61.0, htmx 4.0.2. The Phase 0 evidence above is historical (Tabler 1.6.1, Icons 3.49.0, htmx 4.0.0); the same 27 Playwright tests pass on the new versions.

## Consequences

- UI handlers share the service layer and ACL checks with /v1.
- Strict CSP and no Node in the product build; Node is used only for Playwright tests.

## Alternatives considered

- Port the Ember UI: HashiCorp assets and code are not reusable (CR-6).
- React/Svelte SPA: duplicate authorisation logic and a JS build chain.
