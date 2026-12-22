# ronin — Specification

**ronin** is a clean-room reimplementation of the HashiCorp Nomad workload orchestrator in Rust. It is compatible with Nomad **2.0.x** at the HTTP API, jobspec, CLI and client↔server wire level. Its web UI is server-rendered and built with **Tabler** and **htmx 4**.

| | |
|---|---|
| Status | Draft v0.1 (2026-10-15) |
| Owner | René Moser |
| Compatibility baseline | Nomad **2.0.7** (latest GA on 2026-10-15), then tracking 2.0.x fix releases |
| License | Apache-2.0 |
| Toolchain | Rust **1.99.0** stable, edition **2024** |

## Documents

| # | Document | Contents |
|---|---|---|
| 01 | [Goals & scope](01-goals-scope.md) | Goals, non-goals, feature inventory, platform matrix |
| 02 | [Clean-room process](02-clean-room.md) | Legal guardrails for reimplementing a BUSL-licensed product |
| 03 | [Architecture](03-architecture.md) | Workspace layout, runtime model, crate boundaries |
| 04 | [Compatibility](04-compatibility.md) | HTTP API, jobspec, CLI, wire protocol, snapshots, plugins, how compatibility is proven |
| 05 | [Server](05-server.md) | Raft (openraft), FSM, state store, scheduler, ACL, variables, federation |
| 06 | [Client](06-client.md) | Fingerprinting, alloc/task runners, drivers, networking, volumes, templates |
| 07 | [Web UI](07-ui.md) | Tabler + htmx 4 UI, route map, interaction patterns |
| 08 | [Testing & quality](08-testing.md) | Test pyramid, coverage gates, mutation and fuzz testing, CI |
| 09 | [Dependencies](09-dependencies.md) | Pinned versions and update policy |
| 10 | [Security & operations](10-security-ops.md) | Threat model, TLS, observability, packaging |
| 11 | [Roadmap](11-roadmap.md) | Phases, milestones, exit criteria |
| 12 | [Decisions & open questions](12-decisions.md) | Decision log (ADR index) and unresolved items |
| 13 | [Development environment](13-dev-environment.md) | Podman dev image, `./dev` wrapper, devcontainer, compose profiles |

## Decisions made so far

| ID | Decision |
|---|---|
| D-01 | **Scope:** Full open-source (non-Enterprise) Nomad 2.0.x feature parity. |
| D-02 | **Compatibility:** HTTP API `/v1/*`, jobspec (HCL2 + JSON), CLI commands/flags/output, and the wire protocol (msgpack-RPC, Serf). |
| D-03 | **Raft:** Use **openraft** rather than reimplementing hashicorp/raft. As a result, Go and Rust **servers** cannot share one Raft group. Go **clients** can join Rust servers, Rust clients can join Go servers, and Go/Rust **regions** can federate. Servers migrate by snapshot restore. |
| D-04 | **On-disk:** Only `operator snapshot` files are interchangeable with Go Nomad. Data dirs are not. |
| D-05 | **Legal:** Clean-room implementation built from public docs and black-box observation. No BUSL source is read or ported. |
| D-06 | **License:** Apache-2.0. |
| D-07 | **Naming:** The binary is `ronin` with no `nomad` alias. `NOMAD_*` environment variables, flags and config keys are still honoured. |
| D-08 | **Platforms:** Linux client is the reference. Server/CLI build for Linux, macOS, Windows. macOS/Windows clients come in a later phase. |
| D-09 | **Quality gate:** ≥90 % line / ≥80 % branch coverage per crate, enforced in CI, plus mutation testing on critical crates. |
| D-10 | **UI:** Tabler (latest) + htmx 4 (latest 4.x), server-rendered, keeping the Ember UI's `/ui/*` URL structure. |
| D-11 | **Dependencies:** Use the latest stable versions. Pre-release crates are allowed only with an ADR. |
| D-12 | **Dev tooling:** All dev tools run in a pinned Podman image (used by `./dev`, devcontainer and CI). The host needs only Podman. |
| D-13 | **Task isolation:** The `exec` driver uses youki's `libcontainer`; client binaries link libseccomp dynamically (no fully static clients). |

## Conventions in this spec

- **MUST / SHOULD / MAY** follow RFC 2119.
- Every requirement has an ID (`API-012`, `SCH-004`, …) so tests can reference it with `#[doc = "req: SCH-004"]` / `// req: SCH-004`. CI produces a requirement→test traceability report (see [08-testing](08-testing.md#traceability)).
- "Nomad" means HashiCorp Nomad 2.0.7. "Reference binary" means the official `nomad` 2.0.7 release binary, used **only** as a black box.
