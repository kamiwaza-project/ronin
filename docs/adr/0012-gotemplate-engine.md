# ADR-0012: Go template engine

- Status: Accepted
- Date: 2026-10-15
- Spec: [06-client.md §7](../spec/06-client.md#7-templates) (TPL-001), [04-compatibility.md §3](../spec/04-compatibility.md#3-cli) (CLI-003)

## Context

rsmad needs Go `text/template` semantics for byte-identical CLI `-t` output and for task templates. The options were writing an engine, or adopting `gotmpl` (MIT, a Rust port of `text/template`, first released April 2026, one maintainer).

## Decision

Adopt `gotmpl` behind the `rsmad-gotemplate` crate, which is the only place rsmad depends on it. Fix gaps in a fork under `moser-systems`, used via `[patch.crates-io]`, and offer every fix upstream; drop each patch once upstream releases it.

Conformance is measured, not assumed: `crates/rsmad-gotemplate/tests/conformance.rs` renders every case in `fixtures/gotemplate/cases` and compares output and error text with goldens produced by Go 1.27 (`devenv/gotemplate-harness`, `cargo xtask gotemplate-golden`). Remaining differences are listed with reasons in `fixtures/gotemplate/deviations.toml`; the test fails on unlisted differences and on stale entries.

## Evidence

gotmpl 0.6.1 matches Go on 92 of 126 cases (73 %). The 34 differences:

| Group | Cases | Fix |
|---|---|---|
| Parser accepts invalid templates (stray `{{end}}`, missing `{{end}}`, `08`) | 3 | Parser validation |
| Semantics: `{{template "t"}}` passes dot instead of nil; `%v` float formatting; `%O`, `%T` | 4 | Executor and printf fixes |
| Error text lacks Go's `template: NAME:LINE:COL: executing "NAME" at <…>: error calling X:` context; parse error wording | 22 | Carry node positions and context into execution errors; Go wording |
| No struct value type (struct formatting, unknown-field and nil-pointer errors) | 5 | `Value::Struct` with ordered fields; serde maps structs to it |

## Progress

| Date | Engine | Cases matching Go |
|---|---|---|
| 2026-10-15 | gotmpl 0.6.1 | 92 / 126 |
| 2026-10-15 | fork: parser validation, `{{template}}` nil data, `%v` floats, `%O` | 95 / 126 |
| 2026-10-15 | fork: Go parse error format and parse-time name checks; execution errors with Go's location and node context | 120 / 126 |
| 2026-10-15 | fork: `Value::Struct` (serde structs keep Go type name and field order; Go formatting, field errors, comparison); 11 struct cases added | 132 / 137 |

The five remaining deviations come from two gaps Rust data cannot express through serde:

- **Typed nil pointers** (2 cases): serde serializes `None` without its type, so a nil pointer field prints `<no value>` instead of `<nil>`, and Go's `nil pointer evaluating *main.Job.ID` cannot name the type.
- **Sized integer types** (3 cases): gotmpl has one signed and one unsigned integer type, so `%T` and `%!s(uint64=…)` cannot name `int8` or `uint64`.

Both are accepted for now. Nomad's `-t` output and task templates rarely format nil pointers or Go type names; revisit if a recorded fixture shows otherwise.

## Consequences

- Fixes land in three steps (bugs, error text, structs), each removing entries from `deviations.toml`. Target: all cases match, or a short list of reasoned deviations.
- cargo-deny must allow the fork as a git source while the patch is in place.
- Upstream issues and pull requests are prepared by the project and submitted by the maintainers.

## Alternatives considered

- **Own engine:** full control, but a lexer, parser, executor and Go `fmt` subset that gotmpl already provides at 73 % conformance.
- **Upstream only, no fork:** keeps one codebase, but leaves rsmad blocked on a single maintainer's timeline for changes that reach into gotmpl's core.
