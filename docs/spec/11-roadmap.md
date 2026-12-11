# 11 — Roadmap

Each phase ends with exit criteria verified by CI and by traceability reports. Phases overlap. The protocol team runs ahead.

## Phase 0 — Foundations
- Legal review of the clean-room process (OQ-01, signed off 2026-10-15). Team assignment.
- Repo bootstrap: workspace, toolchain pin, lints, CI with all gates live from day one (coverage gate active on empty crates).
- Dev environment ([13](13-dev-environment.md)): dev image, `./dev` wrapper, devcontainer, compose profiles, and their tests (DEV-010).
- Protocol team: `protocol/http-api.md` + fixtures for jobs/allocs/nodes/evals, `rpc.md`, `snapshot.md`.
- Spikes (each ends with an ADR): openraft + redb + turmoil harness; msgpack codec golden compatibility; htmx 4 + Tabler + askama fragment/SSE pattern; Serf interop (`memberlist` crate vs own); `libcontainer` for `exec`.
- **Exit:** ADRs 001–008, 011 and 013 accepted. A fresh machine with only Podman runs `./dev test` green (DEV-011). CI green with gates, codec decodes 100 % of captured RPC fixtures.

## Phase 1 — Single-region control plane
- structs, codec, jobspec, state store, FSM, openraft cluster, eval broker, generic + system schedulers, plan applier, HTTP API for jobs/evals/allocs/nodes/deployments, blocking queries, CLI core (`job`, `node`, `alloc status`, `eval`, `status`, `operator raft`), snapshot save/restore.
- **Exit:** `compat-api` ≥ 80 % of scenarios pass for covered routes. SNAP-001 passes. Scheduler scenario corpus at parity (SCH-004). Coverage gates hold.

## Phase 2 — Linux client + mixed clusters
- Client agent, fingerprinting, alloc/task runners, `raw_exec`, `exec`, `docker`, logs/fs/exec APIs, bridge networking, host volumes, restart/reschedule, client state restore.
- Wire compatibility: Go clients → ronin servers and ronin clients → Go servers (WIRE-001/002).
- **Exit:** mixed-cluster lifecycle suite green. Crash-restart suite green. Go `api` SDK suite ≥ 70 % pass.

## Phase 3 — UI, ACL, Variables, Identity
- Full ACL incl. OIDC/JWT, workload identity, keyring, variables, native service discovery, templates (`ronin-gotemplate` + consul-template functions), event stream.
- Web UI (all routes in 07) + Playwright/axe suites.
- **Exit:** ACL matrix 100 %. UI E2E green with zero axe violations. Template conformance ≥ 98 %.

## Phase 4 — Ecosystem integrations
- Consul (services, Connect, gateways), Vault, CSI, dynamic host volumes, CNI modes, external plugins (go-plugin host), device plugins, `java`/`qemu`, artifacts sandbox, federation + ACL replication, deployments/canaries complete, sysbatch/periodic/parameterized completed, operator debug, KMS keyring providers.
- **Exit:** all compat suites ≥ 98 %. Terraform provider + nomad-pack + autoscaler suites green. Migration playbook validated end-to-end.

## Phase 5 — Hardening & GA
- Performance NFRs, chaos/linearizability suites, security review/pentest, fuzzing campaign, docs site, packaging. macOS/Windows client (`raw_exec`, `docker`).
- **Exit (1.0 GA):** 100 % of MUST requirements traced to passing tests. NFR-1…6 met. No open P0/P1 issues. External security audit closed.

## Tracking the baseline
After GA, every Nomad 2.0.x fix release is triaged within 2 weeks. The protocol team records behavioural deltas in fixtures, and the implementation follows. A minor-baseline bump (e.g. 2.1) is a new mini-phase with its own ADR. 2.1 removes `server.retry_join` etc. and requires `agent:write` for joins.
