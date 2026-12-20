# Contributing to ronin

## Clean-room rules (mandatory)

ronin reimplements software whose current source is under the Business Source License. Read [docs/spec/02-clean-room.md](docs/spec/02-clean-room.md) before contributing. In short:

- **Implementation contributors must not read Nomad source code** released under BUSL (Nomad ≥ 1.7), including the Go `api` package. Work only from `docs/`, public documentation and recorded fixtures.
- **Protocol contributors** document behaviour in `docs/protocol/` and record fixtures, and do not write ronin code for the same area.
- Declare your team per epic in the PR description (`Clean-room team: protocol | implementation`).
- Do not prompt AI assistants with Nomad source code. CI runs a similarity scanner (CR-4).
- The shared crates in [kiyome-crates](https://github.com/kiyome-project/kiyome-crates) (`kiyome-*`, [ADR-0016](docs/adr/0016-shared-crates.md)) follow the clean-room rules of every product that uses them, ronin's included (CR-7). Change them there, not here.

## Developer Certificate of Origin

Every commit must carry a `Signed-off-by:` trailer (`git commit -s`), certifying the [DCO](https://developercertificate.org/).

## Development environment

Everything runs in the pinned Podman image ([spec 13](docs/spec/13-dev-environment.md)). The host needs only Podman. The image `ghcr.io/kiyome-project/kiyome-dev` and the `./dev` wrapper come from kiyome-crates: `dev` and `devenv/tools.toml` are copies from the kiyome-crates tag that `Cargo.toml` pins (CI checks them, `dev-sync`), so change them in kiyome-crates.

```sh
./dev image pull                   # once, or after devenv/image.lock changes
./dev test                         # cargo nextest run --workspace
./dev cov                          # coverage + gates
./dev cargo clippy --workspace --all-targets -- -D warnings
./dev cargo fmt --all
./dev cargo xtask layers           # crate layering
./dev cargo xtask trace            # requirement traceability report
./dev compat-api                   # API compatibility suite (devenv/scripts/compat-api.sh)
```

To work on a shared crate together with ronin, point the git dependencies at a local kiyome-crates checkout in `.cargo/config.toml` (do not commit it):

```toml
[patch."https://github.com/kiyome-project/kiyome-crates"]
kiyome-codec = { path = "../kiyome-crates/crates/kiyome-codec" }
```

## Definition of done

From [spec 08 §1](docs/spec/08-testing.md#1-definition-of-done-per-pr):

1. Unit tests for every new or changed function, including error paths.
2. Requirement IDs touched are referenced by at least one test (a `req: XXX-nnn` comment).
3. Coverage gates pass: ≥ 90 % line / ≥ 80 % branch per crate (higher for critical crates), patch coverage ≥ 90 %, no drop against `coverage-baseline.json`.
4. `fmt`, `clippy -D warnings`, `cargo deny`, `cargo machete`, `cargo audit`, `typos`, `shellcheck` all pass.
5. Compatibility fixtures are updated when a wire or API surface changes.
6. The spec or an ADR is updated when a decision changes.

Coverage exemptions need `#[cfg_attr(coverage_nightly, coverage(off))]` plus a comment with the exemption marker and a reason. Regenerate the register with `./dev cargo xtask exemptions`.

When coverage improves, record the new baseline: `UPDATE_BASELINE=1 ./dev cov`.

## Commits

Use [Conventional Commits](https://www.conventionalcommits.org/) (`feat(scope): …`, `fix: …`, `build: …`, `docs: …`), one logical change per commit.
