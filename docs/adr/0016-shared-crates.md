# ADR-0016: Shared crates in kiyome-crates

- Status: Accepted
- Date: 2026-12-20
- Spec: [03-architecture.md](../spec/03-architecture.md) §2, [13-dev-environment.md](../spec/13-dev-environment.md), [12-decisions.md](../spec/12-decisions.md)
- Adopts: unsu [ADR-0006](https://github.com/kiyome-project/unsu/blob/main/docs/adr/0006-shared-crates.md) (code shared with ronin)
- Amends: [ADR-0011](0011-podman-dev-container.md) (where the image is built), [ADR-0015](0015-project-name-ronin.md) (the remaining `rsmad` names)

## Context

unsu, a Consul reimplementation, needs much of what ronin has built and gated: the msgpack codec matching Go's wire encoding, the injected clock, RNG and IDs, the raft integration, Go value semantics, go-bexpr filters, the test kit, the repository gates behind `cargo xtask`, the fixture recorder, the dev image and the `./dev` wrapper. unsu ADR-0006 decides to share this code instead of copying it, in a separate public repository with product-neutral names.

## Decision

ronin takes its protocol-neutral code from [kiyome-crates](https://github.com/kiyome-project/kiyome-crates):

- `ronin-core`, `ronin-codec`, `ronin-testkit` and `ronin-raft` became `kiyome-core`, `kiyome-codec`, `kiyome-testkit` and `kiyome-raft` (not yet a dependency; added when ronin wires Raft); the Go value semantics and the duration format of `ronin-structs` became `kiyome-gotypes`, its filter expressions `kiyome-bexpr`. `ronin-structs` re-exports them as `go`, `duration` and `filter`, so paths inside ronin stay the same.
- The repository gates (layers, coverage-gate, exemptions, trace, similarity, mutation-score, ui-vendor, schema-check, structs-gen, fixtures record/diff) are `kiyome-xtask`, configured by `xtask.toml`. ronin's `xtask` binary keeps the ronin-only commands (`gotemplate-golden`, `fixtures cli-proxy|cli-plan|cli-assemble`, and `structs-gen`, which applies ronin's field type overrides to the shared generator's output) and hands everything else to `kiyome_xtask::run`.
- The dev image is `ghcr.io/kiyome-project/kiyome-dev`, built and signed in kiyome-crates. `dev` and `devenv/tools.toml` are byte-identical copies from kiyome-crates; product values live in `devenv/dev.conf`.

ronin depends on a tag (`kiyome-<name> = { git = "https://github.com/kiyome-project/kiyome-crates", tag = "vX.Y.Z" }`). Taking up a new tag also copies `dev` and `devenv/tools.toml` from it and re-pins the image when it changed; CI's `dev-sync` job fails otherwise. Local work against a kiyome-crates checkout uses a `[patch."https://github.com/kiyome-project/kiyome-crates"]` section in `.cargo/config.toml`, never committed. kiyome-crates' `downstream` workflow runs ronin's suite against every change to the shared crates.

## Consequences

- A change to shared code is made, reviewed and released in kiyome-crates, then taken up here by bumping the tag. It must keep ronin and unsu green.
- The shared crates keep ronin's coverage thresholds (COV-2, and COV-3 for `kiyome-codec`) and their tests; the tests of the moved code run there, not in ronin's coverage report.
- Shared code follows the clean-room rules of every product that uses it (CR-7).
- The `rsmad` names listed in ADR-0015 are gone: the image, its variables (`KIYOME_*`) and the cache volumes (`kiyome-cargo-*`, `ronin-target`, `ronin-playwright`) are renamed with the move to kiyome-dev.
- ronin no longer builds an image, so its CI drops hadolint, the `./dev` bats suite and the image smoke test; they run in kiyome-crates.

## Alternatives considered

See unsu ADR-0006: a monorepo with both products (couples release cycles and CI), git dependencies on ronin's crates (`ronin-*` names in unsu, every unsu need becomes a ronin change), and copying (two diverging copies of the hardest code).
