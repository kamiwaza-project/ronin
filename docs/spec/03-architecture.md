# 03 — Architecture

## 1. Principles

- **ARC-1** One Cargo workspace producing **one binary** (`ronin`) that runs as CLI, server agent, client agent or dev agent (`ronin agent -dev`), like Nomad.
- **ARC-2** **Functional core, imperative shell.** Scheduling, reconciliation, the FSM, ACL evaluation, jobspec parsing/validation and diffing are pure, synchronous and deterministic. I/O (network, disk, OS, clocks, randomness) sits behind traits injected at the edges. Most coverage comes cheaply from this split.
- **ARC-3** Async runtime: **tokio** (multi-threaded). Blocking OS work goes through `spawn_blocking` or a dedicated thread. No other runtime.
- **ARC-4** No `unsafe` outside `ronin-sys` (OS bindings). Every `unsafe` block carries a `// SAFETY:` comment and is covered by a test, including Miri where feasible.
- **ARC-5** Errors: `thiserror` in libraries, `anyhow` only in the binary crate. Any error that reaches the API maps to Nomad's HTTP status + body (see [04](04-compatibility.md)).
- **ARC-6** No panics on input paths. Crates enable `clippy::unwrap_used`, `expect_used`, `panic`, `indexing_slicing` as `deny` outside tests.
- **ARC-7** Time, randomness, and IDs come through injected `Clock`, `Rng`, `IdGen` traits so tests and simulation are deterministic.

## 2. Workspace layout

```
ronin/
├─ Cargo.toml                      # [workspace], lints, profiles, shared deps
├─ dev                             # Podman wrapper script, a copy from kiyome-crates (see 13)
├─ devenv/                         # dev.conf, image.lock, tools.toml (shared); compose.yaml, scripts, reference configs
├─ .devcontainer/                  # devcontainer.json (same image digest)
├─ rust-toolchain.toml             # channel = "1.99.0"
├─ crates/
│  ├─ ronin/                       # bin: argument dispatch only
│  ├─ ronin-structs/               # domain model: Job, TaskGroup, Alloc, Node, Eval, Deployment…
│  │                               #   serde for JSON (API) + msgpack (wire), wire-name attributes
│  ├─ ronin-jobspec/               # HCL2 + JSON jobspec → structs; variables, locals, functions
│  ├─ ronin-gotemplate/            # Go text/template-compatible engine (no maintained crate exists)
│  ├─ ronin-rpc/                   # connection preamble, yamux mux, TLS upgrade, msgpack-RPC client/server, streaming RPC
│  ├─ ronin-gossip/                # Serf/memberlist-compatible membership, encryption, keyring
│  ├─ ronin-state/                 # MVCC in-memory state store (imbl persistent maps), indexes, watch sets
│  ├─ ronin-fsm/                   # snapshot archive encode/decode (Nomad-compatible); the log's state machine is ronin-server's raft::Machine
│  ├─ ronin-scheduler/             # pure: generic/system/sysbatch schedulers, reconciler, feasibility, ranking, preemption
│  ├─ ronin-server/                # leader loops, eval broker, plan applier, deployment watcher, drainer, endpoints
│  ├─ ronin-acl/                   # policy parse/compile/evaluate, tokens, roles, auth methods (OIDC/JWT)
│  ├─ ronin-identity/              # workload identity signing, JWKS, keyring, variables encryption
│  ├─ ronin-client/                # client agent: fingerprint, alloc runner, task runner + hooks, state DB, GC
│  ├─ ronin-drivers/               # driver trait + built-ins: docker, exec, raw_exec, java, qemu
│  ├─ ronin-plugin-host/           # go-plugin protocol host (gRPC over tonic): external drivers, devices
│  ├─ ronin-csi/                   # CSI client (controller/node), volume manager
│  ├─ ronin-network/               # CNI invocation, bridge setup, port mapping, netns
│  ├─ ronin-sys/                   # Linux syscalls: cgroups v2, namespaces, pivot_root, seccomp, landlock, mounts
│  ├─ ronin-consul/                # Consul API client: services, checks, Connect, KV, tokens
│  ├─ ronin-vault/                 # Vault client via workload identity
│  ├─ ronin-template/              # template runner: sources (vars/consul/vault), render, change modes
│  ├─ ronin-artifact/              # go-getter-compatible fetcher, sandboxed
│  ├─ ronin-http/                  # axum router: /v1 API, blocking queries, auth, compression, CORS, websockets
│  ├─ ronin-ui/                    # axum routes for /ui: askama templates, htmx 4, vendored Tabler assets
│  ├─ ronin-api/                   # Rust API client (mirror of Go `api` pkg), used by CLI + tests
│  ├─ ronin-cli/                   # all `ronin` subcommands; output formatting compatible with Nomad
│  ├─ ronin-config/                # agent HCL/JSON config parsing, merging, reload
│  └─ ronin-telemetry/             # metrics (Nomad-compatible names), tracing, OTel export
├─ tests/                          # cross-crate integration & compat suites (see 08)
├─ fixtures/                       # protocol team outputs (api/, wire/, cli/, jobspec/, snapshot/)
├─ ui/                             # vendored front-end assets + Playwright tests (no bundler)
├─ xtask/                        # cargo xtask: kiyome-xtask's gates + gotemplate-golden, fixtures cli-*
├─ xtask.toml                    # kiyome-xtask configuration (product, similarity, schema, fixtures)
├─ coverage.toml                 # coverage thresholds (COV-2/3); coverage-baseline.json (COV-5)
├─ bench/                          # criterion/divan benches + cluster-scale benchmarks
├─ fuzz/                           # cargo-fuzz targets
└─ docs/ (spec, protocol, adr)
```

Dependency direction: `{kiyome-core, kiyome-codec, kiyome-gotypes, kiyome-bexpr}` ← `structs` ← `{jobspec, state, scheduler, acl}` ← `{fsm, rpc, kiyome-raft}` ← `{server, client}` ← `{http, ui}` ← `ronin`. `ronin-scheduler` MUST NOT depend on tokio or any I/O crate. CI enforces this with `cargo xtask layers`, which checks the layer map in `xtask/layers.toml` and forbidden transitive dependencies (e.g. tokio in `ronin-scheduler`).

### Shared crates

Protocol-neutral code lives in the public repository [kiyome-crates](https://github.com/kiyome-project/kiyome-crates) and is shared with unsu ([ADR-0016](../adr/0016-shared-crates.md)). ronin depends on it by git tag in `[workspace.dependencies]` (`kiyome-<name> = { git = "https://github.com/kiyome-project/kiyome-crates", tag = "vX.Y.Z" }`); local work against a checkout uses a `[patch."https://github.com/kiyome-project/kiyome-crates"]` section in `.cargo/config.toml`, never committed.

| Crate | Holds |
|---|---|
| `kiyome-core` | Clock/Rng/IdGen traits (ARC-7), task supervisor |
| `kiyome-codec` | msgpack codec matching Go's wire encoding |
| `kiyome-testkit` | test-only: fake clock, seeded RNG, sequential IDs, wire fixtures |
| `kiyome-raft` | openraft integration: network, log store, snapshots; re-exports openraft (RFT-001) |
| `kiyome-gotypes` | Go value semantics of the wire types (`GoZero`, `GoTime`, `Bytes`, durations); re-exported as `ronin_structs::{go, duration}` |
| `kiyome-bexpr` | go-bexpr filter expressions; re-exported as `ronin_structs::filter` |
| `kiyome-http` | HTTP helpers without a web framework: request bodies as Go's JSON decoder reads them, content codings, `?pretty` |
| `kiyome-xtask` | the repository gates behind `cargo xtask`, configured by `xtask.toml` |

`cargo xtask layers` checks ronin's own crates; kiyome-crates checks the layers of its crates. A change to a shared crate is made in kiyome-crates, released as a new tag and taken up here by bumping the tag (with `./dev` and `devenv/tools.toml`, see [13](13-dev-environment.md)).

## 3. Process model

```
                ┌───────────────────────── ronin agent ─────────────────────────┐
 HTTP :4646 ──▶ │ ronin-http / ronin-ui ──▶ endpoints ──▶ (forward | local)      │
 RPC  :4647 ──▶ │ ronin-rpc (preamble → mux/TLS) ──▶ endpoints / raft network    │
 Serf :4648 ◀─▶ │ ronin-gossip ──▶ server discovery, region routing              │
                │                                                                │
                │  SERVER: openraft ─▶ FSM ─▶ StateStore (MVCC) ─▶ watchers       │
                │          leader: eval broker, plan applier, workers, watchers   │
                │  CLIENT: fingerprint ─▶ node register/heartbeat                 │
                │          alloc watcher ─▶ alloc runners ─▶ task runners ─▶ drivers│
                └────────────────────────────────────────────────────────────────┘
```

- Ports, defaults and config keys are the same as Nomad (4646/4647/4648).
- Each long-running subsystem is a tokio task under a **supervisor** with structured cancellation (`tokio_util::sync::CancellationToken` + `TaskTracker`). Shutdown is ordered and tested.
- **Leadership-scoped** subsystems start and stop on openraft leadership-change notifications. One test covers each transition.

## 4. State store

- **STS-1** Immutable snapshots via persistent maps (`imbl`). Readers get a consistent `Snapshot` at index N without locks. The writer (FSM) swaps the root with `arc-swap`.
- **STS-2** Tables and secondary indexes mirror Nomad's queryable surface (jobs by namespace/ID/prefix, allocs by node/job/eval/deployment, evals by job, nodes by pool, …). Prefix search and fuzzy search support `/v1/search`.
- **STS-3** **Watch sets.** Each table/index key has a notifier. Blocking queries register interest and wake on change or timeout. Semantics match `X-Nomad-Index` (see [04](04-compatibility.md#blocking-queries)).
- **STS-4** The scheduler works on a snapshot plus an optimistic **plan**. The plan applier re-validates against the latest state before committing (same optimistic concurrency model as Nomad).

## 5. Persistence

| Data | Engine | Notes |
|---|---|---|
| Raft log + vote + membership | `redb` 4.x | Implements openraft `RaftLogStorage`. Fsync policy configurable. |
| Raft snapshots | files under `data_dir/server/snapshots` | Internal format = Nomad-compatible snapshot (D-04) plus one record of ronin's own (`protocol/snapshot.md` §3), so `operator snapshot save` is a copy without that record, plus metadata. |
| Restored archives | files under `data_dir/server/restores` | As they were sent, named by their SHA-256. The Raft log names them; one it does not name is deleted at the next start from a stored snapshot. |
| Client state (allocs, task handles, driver state) | `redb` 4.x | Schema-versioned with migrations. Restoring after an agent restart re-attaches to running tasks. |
| Keyring | files, encrypted (AES-256-GCM via `aws-lc-rs`) | Same on-disk/KMS options as Nomad OSS where documented. |

## 6. Configuration

`ronin-config` parses the agent HCL/JSON config with the same block structure as Nomad (`server {}`, `client {}`, `acl {}`, `tls {}`, `telemetry {}`, `plugin "x" {}`, `consul {}`, `vault {}`, …). Multiple `-config` files/directories merge with Nomad's precedence rules. `SIGHUP` and `PUT /v1/agent/reload` reload the reloadable subset. Unknown keys produce the same warning/error behaviour as Nomad.
