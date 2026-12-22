# Snapshot restore hardening Implementation Plan

**Status: complete for the record budget and the streamed body; decoded memory is not bounded (see Residual).**

**Residual:**
- The R2 budget stops top-level record floods only. Since kiyome-crates v0.5.0, a declared collection length can no longer force a huge allocation: kiyome-codec caps pre-allocation by the remaining input. Decoded memory is still amplified per input byte, because each empty map becomes a default-filled struct: about 768× measured for empty `TaskGroups` maps and about 1535× for nested `Tasks`, against a `state.bin` limit of 4 GiB. kiyome-codec's element budget (`max_elements`) does not help at 2·len, as the codec charges at most 2 units per input byte, so ronin does not use it. The real bound is one absolute element cap shared across the whole `state.bin`, through kiyome-codec's shared `kiyome_codec::Budget` and `from_slice_partial_budget` (v0.6.0; a failed call keeps its charge, so clone the budget to retry), calibrated on a real large snapshot first. It stays a follow-up in `docs/protocol/http-api.md`, due before ACLs land or before a non-loopback default bind, as does a stalled upload holding the restore lock.
- `restores_are_serialised` catches a missing lock only when the timing allows: its 100 `yield_now` calls may end before the second reader starts. It cannot fail falsely.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a snapshot restore (`PUT|POST /v1/operator/snapshot`) no longer buffers its body whole, and decoding refuses a `state.bin` with too many top-level records. Decoded memory is not bounded (see Residual). Two gaps get closed:
- The request body is currently buffered whole and unbounded. Stream it instead.
- A small `state.bin` can expand enormously when decoded, because each tiny record (an empty msgpack map is one byte) becomes a default-filled struct. Decoding gets a budget.

**Architecture:**
- The route stops collecting the body into a `Vec<u8>`. It hands the body stream to the log as a blocking `Read` (`tokio_util::io::SyncIoBridge` over `StreamReader`).
- `Log::restore` reads it with `kiyome_snapshot::archive::read_archive_with_limits`, which bounds the total stream.
- A semaphore allows one restore at a time.
- `StateStore::decode_snapshot` counts decoded records and refuses once the count passes a budget derived from the `state.bin` length.

**Tech Stack:** Rust 1.99, axum 0.8.9, tokio and tokio-util (workspace), kiyome-snapshot v0.3.1.

**Spec:** `docs/spec/04-compatibility.md` SNAP-001/002 and `docs/spec/10-security-ops.md`. Facts: `docs/protocol/http-api.md` (snapshot restore, line ~167, with the follow-up note added on 2026-12-21).

## Global Constraints

- **Clean room:** do not read HashiCorp Nomad or Consul source.
- **Coverage and mutation:**
  - COV-2/3: ronin-state stays at 100/100. ronin-http and ronin-server must not drop more than 0.1 pp.
  - Mutants: at least 85 % on new code, with `-j 1` and `CARGO_TARGET_DIR` unset.
- **Gates before each commit:** fmt, clippy `-D warnings`, `./dev test`, layers, machete, typos, trace, deny, schema-check, `./dev cov` (commit the baseline), `./dev compat-api` (it includes the snapshot scenario), `./dev compat-cli`.
- **Round-trip:** `devenv/scripts/snapshot-roundtrip.sh` still passes. Run it only through `egress_start`, with the probe passing.
- **No wire change for valid snapshots:** the same answers, status codes and texts. New refusals use the existing restore error answer and text (`ERR_RESTORE` in `ronin-http/src/snapshot.rs`). Any new detail text is provisional.
- **Isolation:** never start a Nomad agent except through the record scripts. Never put the user's internal hosts or IPs in tracked files.
- **Commits:** on main, conventional commits, no attribution lines.

## Rulings (controller, 2026-12-21)

- **R1. One restore at a time.** A second restore that arrives while one is running waits; it is not refused. Nomad's behaviour here is unrecorded, so waiting is the conservative choice.
- **R2. Record budget.** Decoding refuses a `state.bin` that holds more records than `state_bin.len() / MIN_RECORD_BYTES`. `MIN_RECORD_BYTES` is a provisional named constant, 16. It rests on recorded data: a real record carries a type byte and a map that holds at least an ID, so the recorded corpus (`fixtures/wire/rpc/nomad-2.0.7/` snapshot and `ronin-state/tests/corpus.rs`) lies far above the bound. Check that before you settle the number. Refusals use the existing decode error path.

## Review Focus

- **A huge or endless request body.** Memory stays bounded by the stream cap, and the request fails without a panic (Task 1, `oversized_body_is_refused_while_streaming`).
- **A client that disconnects mid-upload.** The restore fails cleanly and the semaphore is released (Task 1).
- **Two restores at once.** They run one after the other; the state is never interleaved (Task 1).
- **A tiny `state.bin` full of empty records.** It is refused by the budget before memory explodes (Task 2, `empty_record_bomb_is_refused`).
- **Valid Nomad 2.0.7 snapshots.** These include the corpus and the round-trip capture, and they still restore byte for byte the same (Tasks 1 and 2).

### Task 1: Stream the restore body

**Files:** `crates/ronin-http/src/snapshot.rs` (the restore route), `crates/ronin-server/src/log.rs` (the `restore` trait method and `LocalLog`), and their tests.

- [x] **Red tests first:**
  - `oversized_body_is_refused_while_streaming`: a body larger than a small test `Limits` is refused, and peak buffering stays bounded. Assert that the reader stops early, for example by counting the bytes pulled from the stream.
  - `aborted_upload_fails_cleanly`.
  - `restores_are_serialised`.

  Show them red against today's code.
- [x] **Change `Log::restore` to take the body as a reader.** Pick the smallest shape the existing callers allow, for example `Box<dyn std::io::Read + Send>`, or a type that bridges in `spawn_blocking`. Read it with `read_archive_with_limits(reader, limits)`. `limits` defaults to `Limits::DEFAULT`; tests can pass smaller ones.
- [x] **Change the route.** Turn the axum body stream into that reader (`StreamReader` plus `SyncIoBridge`), without collecting it. Take the R1 semaphore around the restore.
- [x] Run every gate and the round-trip. Commit `fix(http): stream the snapshot restore body`.

### Task 2: Record budget while decoding

**Files:** `crates/ronin-state/src/store.rs` or the module holding `decode_snapshot`, and `crates/ronin-state/tests/snapshot.rs`.

- [x] **Red test first:** `empty_record_bomb_is_refused` decodes a `state.bin` made of many one-byte empty-map records, above the R2 budget, and must be refused. Also add a test that the recorded corpus still decodes. It already exists; keep it.
- [x] **Implement R2.** Count the records as they are applied and refuse once the count passes the budget. Add one `SnapshotError` variant with a provisional text and map it to the existing restore error answer.
- [x] Run every gate, then commit `fix(state): a record budget for snapshot decoding`.
- [x] Update `docs/protocol/http-api.md`: replace the follow-up note with the new behaviour, both bounds provisional. Mark this plan complete.
