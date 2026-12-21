# 02 — Clean-Room Process

> ⚠️ **Not legal advice.** Counsel signed off this process on 2026-10-15 (OQ-01).

## 1. Background

Nomad's source has been licensed under **BUSL-1.1** since v1.7. Versions ≤ 1.6.x are MPL-2.0. BUSL prohibits offering the software, *or derivative works*, as a competitive hosted/embedded product until the change date. ronin's baseline (2.0.x) is BUSL. ronin is Apache-2.0. It therefore MUST NOT be a derivative work of BUSL code.

Wire compatibility (D-02) needs precise knowledge of message formats that the documentation does not fully describe. A **two-team clean-room** handles this.

## 2. Roles

| Role | May access | May not access | Output |
|---|---|---|---|
| **Protocol team** ("dirty") | Public docs, reference binaries, packet captures, API responses, public SDK *usage*. MPL-2.0 Nomad source (only tags whose `LICENSE` is MPL-2.0: up to v1.6.5; v1.6.6 and later 1.6 patches are BUSL) and MPL/MIT/BSD dependencies (hashicorp/memberlist, serf, yamux, go-msgpack, go-plugin are MPL-2.0) MAY be read with attribution. | Writing ronin code. | Protocol specs in `docs/protocol/` (prose, tables, captured fixtures). No code is copied. |
| **Implementation team** ("clean") | Everything in `docs/`, public docs, fixtures. | Nomad source of any version under BUSL. Go SDK source under BUSL. | ronin code + tests. |
| **Reviewer** | Both | — | Signs off each protocol doc for "facts not expression". |

Rules:
1. **CR-1** Every protocol doc cites its sources: doc URL, capture file, or MPL-licensed file + commit.
2. **CR-2** Fixtures (`fixtures/wire/`, `fixtures/api/`) are *recorded outputs* of the reference binary with non-deterministic fields normalised. They are facts, not code.
3. **CR-3** Contributors sign a DCO and declare which team they are on per epic. Nobody switches team within an epic.
4. **CR-4 (AI tooling).** LLM coding assistants may have been trained on Nomad source. Mitigations:
   - prompts reference only `docs/` material;
   - CI runs a **similarity scanner** (token-level winnowing, e.g. a MOSS-style fingerprint) against the BUSL Nomad tree. It fails on any match ≥ 30 tokens that is not in an allow-list of trivial idioms. The scanner runs in an isolated CI job that holds the Nomad source. Its output is a pass/fail plus a pointer, never source text;
   - identifiers in ronin follow Rust conventions and ronin's own domain model. Wire-visible names are the exception (JSON keys, msgpack field names, CLI flags), because they are interface facts.
5. **CR-5** Black-box test suites MAY run against ronin as long as they are not distributed with it: the Terraform provider (MPL-2.0), nomad-pack, and Nomad's Go `api` package (BUSL, used non-productively). Confirmed by counsel (OQ-01).
6. **CR-6** No HashiCorp logos, icons, color palettes or UI copy. The UI is designed from scratch on Tabler.
7. **CR-7 (shared code).** Crates shared with unsu in kiyome-crates ([ADR-0016](../adr/0016-shared-crates.md)) stay clean for both products: a change to a shared crate follows the clean-room rules of every product that uses it, and its protocol facts cite the protocol doc of the product they come from.

## 3. Deliverables of the protocol team (Phase 0–1)

| Doc | Contents |
|---|---|
| `protocol/http-api.md` + `fixtures/api/**` | Every `/v1` route: method, params, headers, request/response JSON (field names, casing, nullability, omitempty behaviour, zero values), status codes, error bodies, blocking-query semantics. |
| `protocol/rpc.md` | Connection preamble bytes, multiplexing (yamux), TLS upgrade, msgpack codec settings (struct-as-map, time encoding, raw/str handling, nil vs empty), RPC method names, request/response structs per method, streaming RPCs, forwarding and region routing headers. |
| `protocol/gossip.md` | Serf/memberlist usage: tags Nomad puts on members, keyring/encryption, event types, protocol versions. |
| `protocol/snapshot.md` | `operator snapshot save` archive layout, metadata, snapshot record types and payload structs, checksums. (The Raft log and FSM message type IDs are ronin-internal, ADR-0017.) |
| `protocol/plugins.md` | go-plugin handshake, magic cookie, gRPC services for driver/device/base plugins (message definitions written as fresh `.proto` files from observation and public docs). |
| `protocol/jobspec.md` | HCL2 grammar surface, block/attribute schema, defaults, the function library, JSON jobspec mapping. |
| `protocol/cli.md` + `fixtures/cli/**` | Every command, flag, env var, exit code, and text/`-json`/`-t` output format. |
| `protocol/identity.md` | Workload identity JWT claims, JWKS, OIDC discovery doc, `aud` defaults. |
| `protocol/template.md` | consul-template function set and semantics used by Nomad templates. |
