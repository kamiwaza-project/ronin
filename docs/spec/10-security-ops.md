# 10 — Security & Operations

## 1. Threat model (summary)

Assets: cluster state, variables, ACL tokens, workload identities, keyring, host OS of clients. Adversaries: unauthenticated network peers, workloads escaping isolation, low-privilege token holders, malicious jobspecs/artifacts/templates, malicious UI content (XSS via job names, logs, meta).

| ID | Control |
|---|---|
| SEC-001 | mTLS on RPC and HTTP when `tls {}` is configured. Server identity via `server.<region>.nomad` SAN with `verify_server_hostname`. Certificate reload on SIGHUP. |
| SEC-002 | Gossip encryption (AES-GCM keys, rotation via `operator gossip keyring`). |
| SEC-003 | ACLs default-deny when enabled. Every endpoint has an ACL test matrix (anonymous / insufficient / sufficient / management). |
| SEC-004 | Secrets (tokens, variables, keys) use `secrecy`-style wrappers: zeroize on drop, never `Debug`/logged. A CI lint greps for secret types used in `tracing` fields. |
| SEC-005 | Client: task isolation (namespaces, cgroups v2, seccomp, dropped capabilities, `no_new_privs`), path traversal hardening (`openat2` `RESOLVE_BENEATH`) on fs/log/template/artifact paths, artifact sandbox with landlock, template `file` sandboxing. |
| SEC-006 | Join and other agent-write endpoints require `agent:write` (aligns with the 2.1 hardening; configurable compatibility mode for 2.0 behaviour, default **secure**). This needs confirmation (OQ-09). |
| SEC-007 | UI: auto-escaping templates, strict CSP, CSRF tokens, `SameSite=Strict` cookies, websocket origin check (honours `http_disable_websocket_origin_check`). |
| SEC-008 | Fuzzing of every parser that takes untrusted input (see 08). |
| SEC-009 | Release artifacts: SBOM, Sigstore signatures, SLSA level-3 provenance. |
| SEC-010 | Security disclosure policy (`SECURITY.md`). Advisories via GHSA. |

## 2. Observability

- Metrics: Nomad-compatible metric names (`nomad.*` prefix retained for dashboard compatibility; configurable prefix) for Prometheus and statsd/dogstatsd, `/v1/metrics`.
- Logs: `tracing` with text/JSON output (`log_json`), `log_level`, `log_file` rotation as in Nomad config. `rsmad monitor` / `/v1/agent/monitor` stream.
- Tracing: OpenTelemetry OTLP export (an rsmad addition), with spans for RPC, raft apply, scheduling, task lifecycle.
- `rsmad operator debug` produces a bundle with the same layout as Nomad's (profiles: tokio-console snapshot + pprof CPU/heap via `pprof`/jemalloc on Linux).

## 3. Packaging

- Linux binaries: the CLI and server also ship as fully static musl builds; the client (agent) is a glibc build that links libseccomp (LGPL-2.1) dynamically, as required by the `exec` driver (D-13, ADR-0006). macOS universal, Windows MSI later. Built with `cargo-dist`.
- Container image (distroless), systemd unit with `sd_notify`, Debian/RPM packages, Helm-free install docs.
- `rsmad version` prints the rsmad version plus the compatible Nomad API version.
