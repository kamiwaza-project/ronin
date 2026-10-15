# ADR-0011: Podman dev container is the required toolchain

- Status: Accepted
- Date: 2026-10-15
- Spec: [12-decisions.md](../spec/12-decisions.md)

## Context

Reproducible builds and CI parity need identical toolchains on every machine (D-12).

## Decision

All dev tools run in a pinned Podman image (devenv/Containerfile, devenv/tools.toml) used by `./dev`, the devcontainer and CI. The host needs only Podman.

## Consequences

- devenv/image.lock pins the image by digest; Renovate updates tools and digest together.
- Host-native builds are unsupported except macOS/Windows release builds in CI.

## Alternatives considered

- Native toolchains via rust-toolchain.toml only.
- Nix flake.
