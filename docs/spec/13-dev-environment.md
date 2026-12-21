# 13 — Development Environment (Podman)

All development tooling (Rust toolchains, cargo tools, Node/Playwright, protoc, test dependencies) runs inside a **pinned Podman container image**. The host needs only Podman (D-12). CI runs the same image, so "works in `./dev`" means "works in CI".

The image and the `./dev` wrapper are shared with unsu and maintained in [kiyome-crates](https://github.com/kiyome-project/kiyome-crates) ([ADR-0016](../adr/0016-shared-crates.md)): the image `ghcr.io/kiyome-project/kiyome-dev` is built, signed and tested there (Containerfile, bats suite for `./dev`, smoke test). ronin pins its digest and keeps byte-identical copies of `dev` and `devenv/tools.toml` from the kiyome-crates tag that `Cargo.toml` pins; CI's `dev-sync` job checks that they match (DEV-012). Product values for `./dev` live in `devenv/dev.conf`.

## 1. Requirements

| ID | Requirement |
|---|---|
| DEV-001 | **Host prerequisite:** Podman ≥ 6.1 (rootless by default). On macOS/Windows this means `podman machine`, which provides a Linux VM. No Rust, Node or other toolchain is required on the host. |
| DEV-002 | **One dev image** `ghcr.io/kiyome-project/kiyome-dev`, built in kiyome-crates from its `devenv/Containerfile` on a Debian 13 (trixie) slim base. Contents: Rust 1.99.0 + the pinned coverage nightly with `rustfmt`, `clippy`, `llvm-tools`, `miri`, `rust-src`. Cargo tools from [09](09-dependencies.md#dev--test-crates--tools). Musl and aarch64 cross targets. `protoc`. Node 24 LTS + Playwright with Chromium/Firefox/WebKit (UI E2E only). `diff-cover`, `bats`, `hadolint`, `shellcheck`, git. Every version is pinned. Rust tools are installed with `cargo binstall --locked` (falling back to `cargo install --locked`). |
| DEV-003 | **Pinning by digest:** the image is referenced by `sha256` digest in `devenv/image.lock`, and every entry point reads it from there. Renovate bumps tool versions and the digest together, under the dependency policy (DEP-2). The image is rebuilt weekly for base-OS security fixes and signed with Sigstore. Pulls verify the signature. |
| DEV-004 | **`./dev` wrapper** (POSIX sh) runs `podman run --rm` with the pinned image. The repo is mounted at `/work` (SELinux `:Z`), with `--userns=keep-id` so files stay owned by the host user. Named volumes: `kiyome-cargo-registry`, `kiyome-cargo-git`, `kiyome-cargo-advisory-dbs` (shared by the kiyome repositories), `ronin-target` (kept off the host bind mount for macOS I/O speed), `ronin-playwright` (the `ronin-` prefix is `product` in `devenv/dev.conf`). Env passthrough: `CARGO_TERM_COLOR`, `RUST_LOG`, `RUST_BACKTRACE`, `NEXTEST_PROFILE`, `CARGO_BUILD_JOBS`, `CI`, `GITHUB_ACTIONS`, `UPDATE_BASELINE`. Subcommands: `./dev <cmd…>` (arbitrary), `shell`, `test`, `cov`, `compat-<suite>` (runs `devenv/scripts/compat-<suite>.sh`: `compat-api`, `compat-cli`), `e2e`, `fuzz <target>`, `compose <args>`, `image pull\|build\|verify\|sync`. |
| DEV-005 | **Dev Containers:** `.devcontainer/devcontainer.json` uses the same image digest, `"runArgs": ["--userns=keep-id"]` and the same named volumes. The editor is configured for Podman (`dev.containers.dockerPath = "podman"`). rust-analyzer and the recommended extensions run inside the container. |
| DEV-006 | **Multi-service environments:** `devenv/compose.yaml` (podman-compose) defines profiles for compatibility and system tests: `reference` (Nomad 2.0.7 server + client as a black box), `consul`, `vault`, `csi` (hostpath driver), `mixed` (Go servers + ronin clients and vice versa), `federation` (Go region ↔ ronin region). Started via the record scripts' `egress_start` (`fixtures/README.md`, "Network isolation"); a bare `./dev compose --profile <profile> up -d` is safe only because the compose file isolates every agent (runs host `podman compose`, so the host also needs a compose provider such as podman-compose). `testcontainers` uses the Podman socket (`DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock`, Ryuk disabled or privileged per Podman docs). |
| DEV-007 | **Privileged tests:** client, driver and system tests that need cgroups v2 delegation, network namespaces, CNI or nested containers run via `./dev --privileged …` (rootful Podman, `--privileged --cgroupns=private`) on Linux hosts, inside the rootful `podman machine` VM on macOS, or on CI VM runners. Unprivileged unit and integration tests MUST NOT need privileges. |
| DEV-008 | **No host-native builds** are supported for development. Exception: macOS and Windows **release** binaries (Phase 5) are built natively on CI runners, using `rust-toolchain.toml` with the same pinned versions as the image. |
| DEV-009 | **CI parity:** every CI job that compiles or tests runs in the dev image by digest (GitHub Actions `container:` or `./dev` on VM runners). CI fails if a job's image digest differs from `devenv/image.lock`. |
| DEV-010 | **The dev environment is code and is tested:** `hadolint` on the Containerfile, `shellcheck` + a `bats` suite for `./dev` (argument handling, mounts, env passthrough, privileged flag, digest pinning), and an image smoke test in CI (`./dev cargo --version` and `./dev rustc --version` match `rust-toolchain.toml`, and every pinned tool reports its expected version). These run in kiyome-crates, where the image and the wrapper are built; ronin's CI runs `shellcheck` on its own scripts. |
| DEV-011 | **Onboarding:** a fresh machine with only Podman installed runs `git clone … && ./dev test` successfully without further setup. This is the Phase 0 exit criterion. |
| DEV-012 | **Shared wrapper in sync:** `dev` and `devenv/tools.toml` are byte-identical to the copies at the kiyome-crates tag pinned in `Cargo.toml`, and `devenv/image.lock` pins `ghcr.io/kiyome-project/kiyome-dev`. CI checks both (`dev-sync` and `dev image` jobs). A wrapper or tool change is made in kiyome-crates and arrives with the next tag bump. |

## 2. Layout

```
ronin/
├─ dev                        # wrapper script (DEV-004), copy from kiyome-crates (DEV-012)
├─ devenv/
│  ├─ dev.conf                # product values for ./dev (product = "ronin")
│  ├─ image.lock              # kiyome-dev image digest (DEV-003)
│  ├─ tools.toml              # pinned tool versions, copy from kiyome-crates (DEV-012)
│  ├─ compose.yaml            # podman-compose profiles (DEV-006)
│  ├─ scripts/                # coverage.sh, mutants.sh, compat-<suite>.sh, …
│  ├─ reference/              # reference agent configuration
│  └─ gotemplate-harness/     # Go harness for the gotemplate goldens
└─ .devcontainer/
   └─ devcontainer.json       # DEV-005
```

## 3. Typical usage

```sh
./dev image pull              # pull + verify signature of pinned digest
./dev test                    # cargo nextest run --workspace
./dev cov                     # coverage with gates (as in CI)
./dev cargo clippy --all-targets
./dev e2e                     # Playwright UI suite against instrumented ronin
fixtures/api/record.sh        # records against Nomad 2.0.7, after the egress probe
./dev --privileged test -p ronin-drivers --features system-tests
./dev shell                   # interactive shell in the container
```
