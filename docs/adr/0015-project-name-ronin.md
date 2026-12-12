# ADR-0015: Project and binary name ronin

- Status: Accepted
- Date: 2026-12-11
- Spec: [12-decisions.md](../spec/12-decisions.md) (D-07)
- Supersedes: [ADR-0009](0009-naming.md) (the name only)

## Context

The project was called `rsmad`. The maintainers decided to rename it to `ronin`.

## Decision

The project, its binary and its crates are called `ronin`:

- the binary is `ronin`, with no `nomad` alias;
- the crates are `ronin` and `ronin-*` (`ronin_*` in Rust paths);
- prose, specs, plans and the Go helper modules (`ronin.dev/...`) use the new name.

ADR-0009 stands otherwise: `NOMAD_*` environment variables, flags and config keys are honoured. No wire-visible string carries the name; the recorded fixtures are Nomad's and are unchanged.

## Consequences

Some names belong to things outside this repository. They keep `rsmad` until those things are renamed:

- the published dev image `ghcr.io/moser-systems/rsmad-dev` (pinned in `devenv/image.lock` and `.devcontainer/devcontainer.json`, built by `.github/workflows/dev-image.yml`), and the variables baked into it: `RSMAD_NIGHTLY` and `RSMAD_DEV_IMAGE`;
- the Podman cache volumes `rsmad-cargo-registry`, `rsmad-cargo-git`, `rsmad-target` and `rsmad-playwright`. Renaming them only costs a cold cache, so they move together with the image;
- the GitHub repository, renamed to `moser-systems/ronin` on 2026-12-12: the `repository` URL in `Cargo.toml` now names it, and the cosign identity in `./dev` accepts the `ronin` and the `rsmad` workflow until an image signed from the renamed repository is pinned.

To finish the rename:

1. rename the GitHub repository and update those two places (done 2026-12-12; the cosign identity drops `rsmad` with step 3);
2. rebuild and publish the dev image as `ronin-dev` with `RONIN_*` variables;
3. re-pin the image, and rename the volumes and variables in `./dev`, `devenv/`, `.devcontainer/`, the workflows and `devenv/tests/dev.bats`.

## Alternatives considered

- Rename everything at once. Rejected: `./dev` would point at an image that does not exist, and every gate would stop working until it is published.
