# ronin

A clean-room reimplementation of the Nomad workload orchestrator in Rust. The goal is compatibility with Nomad 2.0.x at the HTTP API, jobspec, CLI and client↔server wire level, with a server-rendered web UI built on Tabler and htmx 4.

> **Status: Phase 0 (foundations).** The repository contains the dev environment, workspace, quality gates and tooling. No Nomad-compatible functionality exists yet: that work starts after the clean-room protocol documents and the legal sign-off ([OQ-01](docs/spec/12-decisions.md)).

ronin is an independent project. It is not affiliated with or endorsed by HashiCorp or IBM. "Nomad" is a trademark of HashiCorp, used here only to describe compatibility.

## Getting started

The only prerequisite is [Podman](https://podman.io/) ≥ 6.1. On macOS or Windows, start a `podman machine` with at least 8 GiB of memory. All toolchains run in the pinned dev image ([spec 13](docs/spec/13-dev-environment.md)).

```sh
./dev image pull      # pull the dev image pinned in devenv/image.lock
./dev test            # run all tests
./dev cov             # coverage with the CI gates
./dev shell           # shell inside the dev container
./dev --help          # all commands
```

## Repository layout

| Path | Contents |
|---|---|
| [docs/spec/](docs/spec/README.md) | The specification: scope, architecture, compatibility, testing, roadmap |
| [docs/adr/](docs/adr/) | Architecture decision records |
| `crates/` | The Cargo workspace (one crate per component, see [spec 03](docs/spec/03-architecture.md)) |
| `xtask/`, `xtask.toml` | Repository tooling: the shared `kiyome-xtask` gates (`cargo xtask layers`, `coverage-gate`, `exemptions`, `trace`, `similarity`, …) and ronin's own commands |
| `devenv/` | Dev environment: pinned image digest and tool versions, compose profiles, scripts |
| `dev` | The dev wrapper script, shared with kiyome-crates |

Protocol-neutral crates (`kiyome-core`, `kiyome-codec`, …; `kiyome-raft` is added when ronin wires Raft), the dev image and `./dev` live in [kiyome-crates](https://github.com/kiyome-project/kiyome-crates) and are shared with unsu ([ADR-0016](docs/adr/0016-shared-crates.md)).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). The clean-room rules in [spec 02](docs/spec/02-clean-room.md) are mandatory.

## License

[Apache-2.0](LICENSE)
