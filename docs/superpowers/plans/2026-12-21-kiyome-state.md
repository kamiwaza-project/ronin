# ronin-state onto kiyome-state Implementation Plan

**Status: complete.**

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** fix ronin-state's lost-wakeup bug, bump ronin to kiyome-crates v0.3.1, then move ronin-state's store engine onto the shared `kiyome-state` and ronin-fsm's snapshot archive onto `kiyome-snapshot`. Downstream crates should change by a handful of `use` lines at most.

**Architecture:**
- **What moves to kiyome-state:** the MVCC engine, `Store<D, T>`. It covers the root pointer, the watch hub, transaction index checks, install and fire, the `Reader`, `Snapshot`, `Watch`, `WatchSet` and `KEY_BUCKETS`.
- **What stays in ronin-state (product data `Data`):** tables and secondary indexes, read methods, the journal and `Change`s, the `state.bin` snapshot codec, the `UNINSTALLED` mapping and `WatchKey`.
- **How ronin wraps kiyome:**
  - `State`, `StateReader`, `Snapshot` and `WatchSet` become type aliases over `<Data, Table>`.
  - `StateStore` and `Txn` become thin wrappers that keep today's methods.
  - `max_index` and `write_snapshot` move into a `StateExt` trait. Rust forbids inherent methods on the foreign `State`, so a trait is needed.

**Tech Stack:** Rust 1.99 (edition 2024), kiyome-crates v0.3.1 (tag `30ade5c`; plan written against v0.2.2, `74b4dd0`), `imbl`, `arc-swap` (dropped if unused).

**Spec:** `docs/spec/03-architecture.md` §4 (STS-1, STS-2, STS-3), ARC-8 (shared crates, ADR-0016), `docs/spec/04-compatibility.md` (SNAP-001/002).

## Global Constraints

- **Clean room:** do not read HashiCorp Nomad or Consul source code. ronin and kiyome-crates are our own code. Nothing here changes wire behaviour.
- **Coverage:** ronin-state must stay at its baseline of 100 % line and 100 % branch, with at most a 0.1 pp drop (COV-3 floor 95/90). Patch coverage must be at least 90 %.
- **Mutants:** ronin-state is a COV-3 crate. New glue needs a mutation score of at least 85 % (`cargo mutants -j 1`, CARGO_TARGET_DIR unset).
- **Every gate before each commit:** fmt, clippy `-D warnings`, `./dev test`, layers, machete, typos, trace, deny, schema-check, `structs-gen --check`, `exemptions --check`, `./dev cov` (commit the baseline), `./dev compat-api`, `./dev compat-cli`.
- **Tests stay:** keep every existing ronin-state test, and every `// req:` line with it. They are the contract. The only exception is the two `key_index` asserts named in Task 3.
- **Isolation:** never start a Nomad agent except through `egress_start` (record scripts), with the probe passing. Never put the user's internal hostnames or IPs in tracked files.
- **Commits:** on main, conventional commits, no attribution lines.

## Facts

- **The lost wakeup.** `crates/ronin-state/src/store.rs:134-136` evaluates `&self.root.load()` as an argument before `Watch::new` registers the waiter (`watch.rs:215-221`). A commit that publishes and fires between the two wakes nobody, and the blocking query sleeps until its deadline. kiyome-state registers first, then loads (`kiyome-state/src/store.rs:113-123`).
- **What else the bump brings (v0.1.4 → v0.2.2).**
  - `dev` is already identical to the new version.
  - `devenv/tools.toml` differs: it gains sha256 pins and `rustup_version`. Copy it byte for byte, because the CI `dev-sync` job compares it.
  - `devenv/image.lock` changes to `sha256:c8287067b82283c761851d4fcf9e859c8ed1d6e76fd74b93e78429c95b639492`. Afterwards, update `.devcontainer/devcontainer.json` with `./dev image sync`.
  - In `Cargo.toml`, all six `kiyome-*` tags move together, and `Cargo.lock` follows.
  - structs-gen output stays byte-identical: ronin's schema has no dotted type names and sets no codec.
  - The new testkit error labels can't fire, because ronin's RPC corpus has no error replies.
  - kiyome-xtask now skips empty 200 CLI bodies, which lets the `cli-cluster/remove-peer-id` step come back.

## Behaviour differences after Task 3 (each one tested)

- **B1, backwards install.** A watch registered before a backwards install, one whose index is above the store's, becomes ready at once in kiyome. In ronin today it waits until its deadline, because `restored_at` floors the comparison. Not reachable through `PUT /v1/operator/snapshot`, which always installs above the current index; only `Fsm::restore`, which has no production caller yet, installs lower. It becomes reachable once a Raft install path uses it. kiyome's behaviour is the correct one.
- **B2, which waiters a commit wakes.** A commit wakes only the waiters whose index is below the commit's. Waiters at the commit's own index stay registered. `ronin-http/tests/blocking.rs` (around lines 449-534), which compares `watch_registrations()` counts, must still pass.
- **B3, install with index 0.** kiyome reports `Error::ZeroIndex`. ronin maps it to `SnapshotError::ZeroIndex` with `map_err`; an unreachable match arm would cost branch coverage.
- **B4, key buckets after install.** kiyome clears them, while ronin today sets them to the install index. Watches behave the same in both, because `restored_at` is the floor. Only the test helper `State::key_index` sees the difference, so the two asserts that use it move to `WatchSet::changed_after`.
- **B7, untyped watch keys.** `WatchSet::key` and `Txn::touch_key` accept any `Hash`. A wrong key type compiles and never wakes, and no gate catches it. Everything in ronin passes `&WatchKey`, so review checks this.

## Review Focus

- **A commit that lands between a watch's load and its registration.** The watch must become ready. Task 1's stress test checks this, and it can never fail on correct code.
- **A blocking query in flight when a snapshot is restored to a lower index.** It must answer at once, not at its deadline (Task 3, B1).
- **A restored snapshot whose tables have data but no index record.** The `UNINSTALLED` mapping before install keeps them, and `write_snapshot` writes the same records (Task 3; `tests/corpus.rs`, snapshot round-trip).
- **Many waiters on one table across many commits.** Every woken watch sees the change on the latest snapshot. No waiter is lost, and none is woken without a change (Task 3, B2).
- **The bump's tooling.** `dev-sync` passes. The new image runs every gate (Task 2).

---

### Task 1: Lost-wakeup regression test and fix

**Files:** `crates/ronin-state/tests/watch.rs`, `crates/ronin-state/src/store.rs`, `crates/ronin-state/src/watch.rs`.

- [ ] **Write the test `a_commit_between_load_and_register_wakes_the_watch`.**
  - One writer thread commits indexes 1..N, each touching `Table::Jobs`. After each `commit()` returns, it stores the index in an `AtomicU64 done`.
  - K reader threads loop: take a snapshot `s`, stop at `s.index() == N`, call `reader.watch(&set_jobs, s.index())`, spin until `done > s.index()`, then poll the watch once with a no-op waker. The poll must be Ready.
  - Tune N and K (start with 4 readers and about 100 000 commits) until today's code fails within a few runs. Record those red runs in the report.
- [ ] **Fix it in ronin as the code stands.** Register the waiter first, then load the root and check it. That is about 6 lines in `Shared::watch` and `Watch::new`.
- [ ] Run every gate, then commit `fix(state): register a watch before reading the state`.

### Task 2: Bump kiyome-crates to v0.3.1

**Files:** `Cargo.toml` (the 6 tags), `Cargo.lock`, `devenv/tools.toml`, `devenv/image.lock`, `.devcontainer/devcontainer.json`.

- [ ] Copy `devenv/tools.toml` from v0.3.1 byte for byte (and `dev` if it differs). Set `image.lock` to the v0.3.1 digest, then run `./dev image pull`, `./dev image verify` and `./dev image sync`.
- [ ] Move the tags and update the lockfile.
- [ ] Run every gate, plus `structs-gen --check` and a local `dev-sync` check (`cmp dev` and `devenv/tools.toml` against the v0.3.1 checkout).
- [ ] Re-add the step `cli-cluster/remove-peer-id`. kiyome-xtask v0.2.1 and later accept its empty 200 body.
  - Record it through `fixtures/cli/record.sh` with the `reference-cluster` profile. The run must go through `egress_start` with the egress probe passing.
  - ronin already prints `Removed peer with id "<id>"`. Take the provisional mark off that text in Q23 and in `cli.md`.
  - If the recording shows a different text, change ronin to match.
- [ ] Commit `build: kiyome-crates v0.3.1` and `feat(fixtures): record the successful remove-peer`.

### Task 3: ronin-state on kiyome-state

**Files:** everything in `crates/ronin-state/src/`, plus `crates/ronin-state/Cargo.toml` and `Cargo.toml` (`kiyome-state` dependency). Add one `use ronin_state::StateExt;` line in each of `ronin-http/src/reads.rs`, `ronin-http/src/search.rs`, `ronin-server/tests/commit.rs`, `ronin-fsm/src/apply.rs` and `ronin-server/src/snapshot.rs`. In ronin-state's tests, replace the two `key_index` asserts (`tests/watch.rs` ~94, ~367).

**Interfaces** (downstream names stay the same):
- `pub struct Data` (`Debug`, `Clone`, `Default`) holds every product field and read method of today's `State`. It must not define `index`, `table_index`, `restored_at` or `table_indexes`, because those come through `Deref`.
- The aliases:
  - `pub type State = kiyome_state::State<Data, Table>;`
  - `pub type Snapshot = kiyome_state::Snapshot<Data, Table>;`
  - `pub type StateReader = kiyome_state::Reader<Data, Table>;`
  - `pub type WatchSet = kiyome_state::WatchSet<Table>;`
- The re-exports: `pub use kiyome_state::{Error, Watch, KEY_BUCKETS};`.
- `pub struct StateStore(kiyome_state::Store<Data, Table>)` keeps `new`, `snapshot`, `reader`, `restore`, `decode_snapshot`, `install`, `txn` and `next_txn`.
- `pub struct Txn<'a>` wraps `kiyome_state::Txn` together with the journal, and keeps every `upsert_*`/`delete_*`, `touch_table`, `set_table_index`, `changes`, `state` and `commit`.
- `Decoded` is built on a scratch store with `txn(u64::MAX)`. `UNINSTALLED` is mapped to the install index before `install`.
- `pub trait StateExt { fn max_index(&self, tables: &[Table]) -> u64; fn write_snapshot(...); }` is implemented for `State`.
- `WatchKey::bucket` delegates to `kiyome_state::bucket`.

- [ ] **Write two red tests first.**
  - `a_watch_from_before_a_backwards_restore_is_ready`: commit up to 100, restore at 50, then `watch(set, 100)` must be ready at once. This one is deterministic.
  - `a_woken_watch_sees_the_change`: several async waiters loop snapshot → `watch(snapshot index)`. Once woken, `changed_after(latest, seen)` must hold. Don't copy kiyome's test code, port only its behaviour.
- [ ] **Migrate as the interfaces above say.** Delete ronin's engine code from `store.rs` and `watch.rs`. Drop `arc-swap` if nothing else uses it.
- [ ] **Run every gate.** In particular `./dev cov` (ronin-state 100/100), mutants on the glue code, `ronin-http/tests/blocking.rs`, the snapshot tests in `tests/corpus.rs` and `ronin-fsm/tests/archive.rs`, compat-api and compat-cli.
- [ ] Commit `refactor(state): store engine from kiyome-state`.
- [ ] Tell the unsu session that ronin now runs on kiyome-state.

### Task 4: ronin-fsm's snapshot archive onto kiyome-snapshot

**Why:** ronin-fsm's `read_archive` (`crates/ronin-fsm/src/archive.rs`) does not bound memory. It reads a member before checking its size, and the tar reader buffers GNU long-name and PAX entries without any limit. A restored snapshot is untrusted input (`PUT /v1/operator/snapshot`), so a gzip bomb can exhaust memory. `kiyome-snapshot` (v0.3.1) is the same container code with these limits:
- `read_archive_with_limits(input, Limits { state_bin, small_member })`, with `Limits::DEFAULT` of 4 GiB for `state_bin` and 1 MiB for `small_member`;
- a cap on the whole decompressed stream.

- [ ] **Red tests first, in ronin-fsm's archive tests:**
  - an archive whose member claims more than `small_member` is refused before it is read;
  - a gzip stream that decompresses past the cap is refused, using a small synthetic bomb.
- [ ] **Migrate.**
  - ronin-fsm re-exports or wraps `kiyome_snapshot`, so downstream names stay. `Archive.state` becomes `state_bin`: update every caller.
  - Use `StateBin::parse`/`Records` only where they replace ronin's own framing code one for one. Nomad's empty-map header is `Records::new(bytes, 1)`.
  - Delete ronin's copy.
- [ ] **Gates.** Run every gate, including `ronin-fsm/tests/archive.rs`, `ronin-state/tests/corpus.rs`, the snapshot compat scenario and `devenv/scripts/snapshot-roundtrip.sh`. That script runs on the host through `egress_start`, with the probe passing.
- [ ] **Commit** `fix(fsm): bounded snapshot reading from kiyome-snapshot`.

### Not in this plan

These are optional follow-ups upstream: `State::max_index` and `key_index` in kiyome-state, and a typed key parameter for `WatchSet` (B7).
