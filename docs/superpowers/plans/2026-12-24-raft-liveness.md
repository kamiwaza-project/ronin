# Raft liveness (R2d: snapshot transfers, timers, bounded writes, entry size) Implementation Plan

**Status:** done 2026-12-24. It follows R2c (`2026-12-23-raft-safety.md`). R2e, a later plan, takes what R2c listed for R2d and this plan does not:
- **first:** a server that joins after a snapshot restore silently lacks the restored state (seen 2026-12-24 with one restored server and a learner). The restore keeps the old log, and the joiner replays that instead of getting the snapshot;
- **high:** on a link under about 500 Mbit/s a large entry, or a follower's backlog sent as one request of up to 16 MiB, never arrives (kiyome-raft plans smaller batches after a timeout);
- a log from before the limit of Task 6 that holds an entry over 16 MiB: it never reaches another server, and a group of several can stop (kiyome-raft is to send such an entry alone, and to pause after `entry too large`);
- a membership change restarts all replication in openraft, and with it a snapshot on its way to another server;
- multi-server snapshot restore through a replicated path (the migration path SNAP-001 on a cluster, so before the Phase 1 exit);
- a documented way out for a group that lost its majority for good;
- a graceful leave that removes the server from Raft first, also when it stops between guard and commit;
- a `-config` file with `advertise {}` and default-interface advertise selection, which needs an HCL parser;
- forwarding the event stream and snapshot routes;
- R1's parked items; a restored state that lives only in snapshots;
- a crashed server that comes back on a new serf address (record 2.0.7 first);
- the stale own address of a single-voter group;
- openraft's warnings (a voter that lost confirmed entries, for one) reach nobody, since ronin has no `tracing` subscriber;
- `stream_byte` for Phase 2 clients; the RPC listener stopping last while forwarded writes are untracked;
- `HoldBack::observe` with a stale membership snapshot restarting a hold-back;
- a server removed between its first snapshot and learning the group ID, which is never added again (reasoned, not seen);
- an unnamed leader taking the tag of a member rebuilt with bootstrap under its old node ID;
- `Ronin.Elect` names neither the server nor the group it is for, unlike a forwarded request since Task 7 (a server that leads alone ignores it);
- drains, deployment writes, expired nodes and lapsed locks over 16 MiB halt the log, and the parts of a collection are bounded by count, not by bytes;
- many periodic launches due at once are committed one after another, and plans wait behind them (not measured);
- a finished batch job that gets a new evaluation in the middle of a large collection can run part of it again (reasoned; before the split the whole job could);
- disconnects and follow-ups of an older job version keep their job in the plan's entry;
- both followers crash and one returns on a new port within 2 s: a readdress that cannot commit; its recovery is untested;
- a follower that goes down during a transfer gets the old snapshot in full first; a membership change also restarts a transfer that is complete but not acknowledged;
- an empty body is refused only after the 5 s wait without a leader; 2.0.7 refuses it first;
- to record first: `POST /v1/var/:path` (405 here, 400 in 2.0.7), `GET /v1/var/a//b` without a leader, and 2.0.7's limit for a request body (2 MB here, axum's default);
- an unreadable snapshot pair is never deleted, and nothing on stderr says so;
- tests that free a port and bind it again;
- a leader without a group ID that also moves a voter ends a joint configuration only once the group is named.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a ronin cluster keeps its leader while it is healthy, and answers in bounded time when it is not:
- a long snapshot transfer costs no election and does not start over for ever; neither does a long install on a voter (Q1, from Task 5 on);
- one dropped exchange or a short stall costs no election;
- an HTTP write that waits on a leader without a majority is answered, not held for ever;
- no entry is proposed that the peers cannot take;
- a forwarded write is applied only by the leader it was meant for.

**Architecture:**
- **kiyome-crates v0.11.0 brings the shared parts:** a heartbeat before each snapshot chunk, pauses between failed exchanges, a pool that sees early refusals, and a header deadline. ronin pins it and sets the timers. v0.12.1 (Task 5) adds: no election while a voter installs a snapshot, and a refill for a voter that lost its log.
- **The bound on writes is a middleware around the HTTP handlers**, not in `RaftLog`: only the answer is cut short. The handler runs on in its own task, and the leader's own subsystems keep waiting, because both must learn the real outcome.
- **The entry limit sits in `RaftLog`**, the one place every entry passes.

**Tech Stack:** Rust, openraft 0.9.26 through `kiyome_raft::openraft`, kiyome-crates v0.11.0, axum, tokio.

**Spec:** `docs/spec/05-server.md` RFT-001, RFT-002, RFT-004; `docs/spec/04-compatibility.md` WIRE-004; `docs/protocol/http-api.md`, `rpc.md`, `gossip.md`; `docs/adr/0017-internal-raft-log.md`.

## Global Constraints

The Global Constraints of `2026-12-23-raft-safety.md` bind this plan word for word: clean room, production network, no mixed Raft groups, RFT-001, cancel-safety, privacy, gates before each commit, traceability, commits, disk. Read that section first.

## Open Questions (provisional decisions)

- **Q1. Timers.** Heartbeat setting 60 ms (sent every 90 ms), election 500 to 1000 ms, `install_snapshot_timeout` 30 s.
  - openraft looks at the heartbeat only on its tick, every 1.5 times the setting, so 60 gives one every 90 ms (the old 50 gave 75). One lost heartbeat then keeps a contact within about 180 ms, under `LastContactThreshold` (default 200 ms). A setting of 100, chosen first, gave 150 ms, and one lost heartbeat made a healthy server unhealthy in `autopilot/health`.
  - The setting is also openraft's timeout of one AppendEntries. A slow follower costs a repeated request, not an election: it has heard from the leader all the same.
  - A follower calls an election only after the lease (the upper bound) plus its own timeout, checked once a tick: 1.5 to 2.1 s after the last contact. That stays below `LEADER_WAIT = 5 s`.
  - `install_snapshot_timeout` bounds one chunk including, for the last one, the install. openraft's 200 ms is shorter than installing a large state. 30 s is `REQUEST_DEADLINE`, after which the listener ends the exchange anyway.
  - **Snapshot chunks are 512 KiB** (`RaftLogConfig::snapshot_chunk`; openraft's default is 3 MiB). During a transfer the leader sends no heartbeat, and only an arriving chunk resets the follower's timer. So one chunk must arrive within the shortest wait before an election, 1.5 s: about 350 KiB/s instead of 2 MiB/s.
  - **Limit: a long install.** While a voter installs the snapshot (3.3 to 3.8 s were measured for an archive of 100 MB) nothing resets its timer, so it calls an election afterwards. It loses that election if entries came after the snapshot, which is the usual case; its higher term still makes the leader step down, and a second election follows. Measured: with three voters the term rises by 1 or 2, with a leader again after at most 1.1 s; with five voters by 2 or 3, after at most 1.9 s, because the others refuse votes while they still hear the old leader. Accepted: it happens only when a voter that fell behind the kept log catches up, the snapshot is installed by then, and the group has a leader again within seconds. A learner calls none, so a joining server costs nothing. The remedy belongs in kiyome-raft's `respond` (no election while an install runs).
  - **The limit goes with kiyome-crates v0.12.1** (amended 2026-12-24, Task 5): `respond` switches elections off with openraft's `runtime_config().elect()` until the install has ended. Nothing else in ronin may use that switch. What stays: a vote request or an append that arrives during the install is answered after it, and after the install the voter refuses other candidates for up to one lease (1 s), also when the leader died meanwhile.
- **Q2. Header deadline.** `RpcLimits::deadline` (30 s) also bounds a request header.
- **Q3. Last contact during a transfer.** An accepted `InstallSnapshot` counts as contact, like an accepted AppendEntries.
- **Q4. Bounded writes.** An HTTP write whose server leads but had no majority for `QUORUM_LOST` (2 s) is the recorded 500 `leadership lost while committing log` (`lost-quorum.json`). The write is not called off and may still commit, as in 2.0.7.
  - The whole handler runs in its own task (amended 2026-12-24), so neither the bound nor a client that goes away stops it between two writes: a node purge or a scale whose first write commits late still writes its evaluation.
  - The handler sees no error for it, so nothing is requeued or written a second time.
  - The same 500 comes after 5 s in a row (`LEADER_WAIT`) in which the server has no confirmed lead and knows no other leader: its leader stepped down and none followed (amended 2026-12-24).
- **Q5. Large entries** (amended 2026-12-24, before Task 6).
  - One AppendEntries has `heartbeat_interval` for the whole exchange (openraft `replication/mod.rs:452`), and an entry cannot be split. With 60 ms an entry over about 7 MB never crosses a link of 1 Gbit/s, and one over 700 KB none of 100 Mbit/s (calculated). It is sent again for ever, and every later write waits behind it.
  - So the timeout and the heartbeat are taken apart: `heartbeat_interval` becomes 300 ms, and ronin sends the heartbeats itself, `raft.trigger().heartbeat()` every 90 ms while it leads. The tick, and with it the check for an election, comes every 450 ms: a follower elects 1.5 to 2.5 s after the last contact.
  - `MAX_ENTRY = 16 MiB` of encoded entry, the size of `MAX_VALUE`. It needs a link of about 450 Mbit/s. A larger write fails before it is proposed: `the write is too large for the Raft log (<n> bytes, at most 16777216)`, a 500 (provisional).
  - Limit, documented: on a slower link an entry between what 300 ms carry and `MAX_ENTRY` still blocks the group.
  - **Plans** (amended after the first measurements). A failed write of the outbox halts the log and ends the agent (Q31 of the jobs plan), and the next leader or the restarted server would compute the same plan again. Each allocation of a plan carried its whole job, so about 325 allocations of a 50 KB job reached the limit.
    - A plan's entry carries its job once: `writes_of` leaves the job out of every allocation whose commit can restore it, and the commit puts it back.
    - A plan or an evaluation write that is still too large does not halt the log: its ticket fails, the worker nacks, and the broker's delivery limit ends the evaluation as failed.
    - What grows with the cluster goes in several entries (amended after the milestone's review: one large entry ended one leader after another): each periodic launch by itself, a garbage collection in parts of at most 10,000 objects of a kind, cancelled and failed evaluations 100 at a time. A collection writes an evaluation no earlier than its allocations, so every part is sound by itself.
    - Drains and deployment writes stay one entry each, because their marks and evaluations belong together. Over the limit they still halt the log.
  - Measured: 16 MiB need about 500 Mbit/s. A heartbeat waits behind an exchange in flight, so one hung exchange gives a contact age of about 390 ms and a large entry up to 670 ms: `autopilot/health` shows the server unhealthy for that moment. Accepted; no election follows.
- **Q6. A joiner and two groups.** A fresh server that voted for another group's leader can answer ours with a higher vote and make it step down once. Accepted: it costs one election per fresh server, and once it knows a group ID the listener refuses the other group. Refusing the answer instead would leave a server whose stray leader is gone out of the group for ever. Task 5 pins "at most one".

- **Q7. Who a forwarded request is for** (added 2026-12-24). A follower forwards to the address of the leader it last knew. A leader that lost its data directory and was started again with `-bootstrap-expect=1` leads a new group at that address at once, and until the followers elect another leader it would acknowledge their writes and lose them.
  - `HttpRequest` carries the leader's Raft node ID and the sender's group ID (`None` while it knows none). A server answers only when the node ID is its own and the groups are equal or one is unknown. Otherwise it applies nothing and answers 500 `No cluster leader`.
  - Both fields are ronin-internal (ADR-0017). A server from before this change cannot forward to one after it; the other way round the request is answered without the check (`rpc.md` §1); since kiyome-raft 0.10 such a group is upgraded by restarting all its servers together anyway.

## Review Focus

- A state so large that its transfer takes longer than an election timeout, in a group without other writes: the follower gets it, the term stays the same. (Task 2)
- A leader cut off from both followers while an HTTP register waits: a 500 after about 2 s; the job is there once a follower is back. (Task 3)
- A deployment promotion whose write lost its majority: it is written once, not twice. (Task 3)
- A single-server group: never a 500 for a lost majority. (Task 3)
- An entry of 16 MiB on a link that needs 250 ms for it: it commits, and nobody calls an election. (Task 6)
- A write over 16 MiB: a clear 500, and the next write works. (Task 6)

---

### Task 1: Split the two large test files

**Files:**
- Split: `crates/ronin/tests/cluster.rs` (about 3200 lines) into `cluster_plan.rs` (candidates, bootstrap, reconcile and cleanup planning: no agents), `cluster.rs` (forming, replication, restart, readdress), `cluster_groups.rs` (group ID, joining, bootstrap waits), `cluster_ops.rs` (forwarding, remove-peer, transfer, autopilot).
- Create: `crates/ronin/tests/support/cluster.rs` for the helpers more than one of them uses.
- Split: `crates/ronin-server/tests/raft_log.rs` (about 2200 lines) by the same rule: opening and data directory, replication and snapshots, listener and groups.

**Interfaces:**
- Produces: the file names above; later tasks put their tests there.

- [ ] **Step 1: Record the test names.** `./dev cargo nextest list -p ronin -p ronin-server`, test names only, sorted, to a file in the plan's workspace.
- [ ] **Step 2: Move.** Tests and helpers move unchanged: no renames, no edits beyond imports and visibility. Update every path to the old files in scripts, CI and nextest configuration (`grep -rn "raft_log\|--test cluster"`).
- [ ] **Step 3: Compare.** The list from Step 1 is identical but for the binary names. `./dev test` passes; the cluster binaries pass 5 times in a row.
- [ ] **Step 4: Commit.** `test: split the cluster and raft log tests`

### Task 2: kiyome-crates v0.11.0 and the timers

**Files:**
- Modify: `Cargo.toml`, `Cargo.lock` (tag v0.11.0)
- Modify: `crates/ronin-server/src/raft/log.rs` (`RaftLogConfig::default`, `Config` in `open`)
- Modify: `crates/ronin-server/src/raft/listener.rs` (`SessionConfig`, `in_group`)
- Modify: `docs/protocol/rpc.md`, `docs/protocol/http-api.md`
- Test: `crates/ronin-server/tests/` (the listener and snapshot files of Task 1)

**Interfaces:**
- Produces: `RaftLogConfig { heartbeat_ms: 60, election_timeout_ms: (500, 1000), .. }`; `Heard` is also touched by an accepted snapshot chunk.

- [ ] **Step 1: Write the failing tests.**
  - `the_timers_are_those_of_the_plan`: the running `Config` has heartbeat 60, election 500 and 1000, `install_snapshot_timeout` 30000.
  - `a_slow_snapshot_costs_no_election`: two voters, a third added as a learner over a connector that delays each chunk by a quarter of the longest wait before an election; small chunks, at least 8 of them, so the transfer takes longer than that wait; no writes meanwhile. The learner is then promoted and gets a second snapshot the same way after its log was purged. Term and leader are unchanged, and the snapshot is installed with one transfer.
  - `a_long_install_costs_at_most_two_elections`: a voter that lags behind the purged log, whose install takes longer than the longest wait. Afterwards the group has a leader within 10 s, the term rose by at most 2 when entries follow the snapshot and by at most 1 when none does, the voter applied the state and was sent the snapshot once.
  - `a_snapshot_chunk_counts_as_contact`: during that transfer `heard().since()` stays below two chunk delays.
  - `a_stalled_header_ends_its_stream`: with `deadline` 200 ms, half a request header gets a FIN without a reply; an idle stream does not.
- [ ] **Step 2: Run them.** Expected: the first and the last two fail. If `a_slow_snapshot_costs_no_election` already passes with the old pin, the test is wrong; fix it before going on.
- [ ] **Step 3: Implement.** Pin the tag, set the values of Q1 and Q2, touch `heard` on `Response::Snapshot(Ok(_))` whose vote is not higher than the request's.
- [ ] **Step 4: Recheck what the old timers shaped.** `UP_WITHIN`, `QUORUM_LOST` (both 2 s) and `LEADER_WAIT` (5 s) stay; say in the report how long a failover takes with three servers (10 runs, minimum and maximum). It must stay under 4 s.
- [ ] **Step 5: Docs.** `rpc.md` "Timeouts": the timers, the header deadline, the pauses of v0.11.0, and that a refused large request now fails at once. Remove what they replace.
- [ ] **Step 6: Gates, 5× cluster run, mutants, commit.** `feat(raft): longer timers, and no election during a snapshot`

### Task 3: Bounded writes

**Files:**
- Modify: `crates/ronin-server/src/raft/log.rs` (`majority_lost`; `QUORUM_LOST` moves here from `crates/ronin-http/src/raft.rs`)
- Create: `crates/ronin-http/src/bounded.rs`
- Modify: the place that layers the routes, inside the wait for a leader of `forward.rs`
- Modify: `docs/protocol/http-api.md` (the deviation bullet of `lost-quorum.json`)
- Test: `crates/ronin-http` unit tests, `crates/ronin/tests/cluster_ops.rs`

**Interfaces:**
- Produces:
  - `pub const QUORUM_LOST: Duration` in `ronin_server::raft::log`;
  - `pub async fn RaftLog::majority_lost(&self)`: ends once this server leads and `confirmed()` is `QUORUM_LOST` ago or more, or after `LEADER_WAIT` in a row without a confirmed lead or another known leader; never for the only voter;
  - a middleware in `bounded.rs` for every request but `GET` and `HEAD`, the paths each server answers itself, and `/v1/operator/raft/*`, which has its own limit of 10 s: it spawns the handler and races it against `majority_lost`, the handler first. When the majority is lost it answers the 500 `leadership lost while committing log` and lets the handler run on. A handler that panicked is a 500.

- [ ] **Step 1: Write the failing tests.**
  - `a_write_without_a_majority_is_answered` (cluster): three servers, both followers crash, a register sent at once. It is the 500 `leadership lost while committing log` within 4 s. One follower restarts: the job is there, once.
  - `a_forwarded_write_without_a_majority_is_answered`: the same through a follower that still reaches the leader, using the mute-voter helper.
  - `a_lone_server_never_loses_its_majority`: `majority_lost` is pending after 5 s of paused time.
  - `a_lost_write_is_written_once`: a deployment promotion that lost its majority: once a follower is back the state has its change and its evaluation once, and the watcher's queue is empty.
  - `a_lost_node_purge_still_writes_its_evaluations`: the same for a route of two writes.
  - `a_dropped_request_still_commits`: the client goes away while the write waits; the job is there.
- [ ] **Step 2: Run them.** Expected: all but the lone server fail.
- [ ] **Step 3: Implement.** List in the report every route of more than one write.
- [ ] **Step 4: Gates, 5× cluster run, mutants, commit.** `fix(http): answer a write whose leader lost its majority`

### Task 4: Unknown paths and refused methods without a leader

**Files:**
- Modify: `devenv/scripts/` (the recording script behind `no-leader.json`), `fixtures/api/probes/no-leader.json` or a new `no-leader-paths.json`
- Modify: `crates/ronin-http/src/forward.rs`, `docs/protocol/http-api.md`
- Test: `crates/ronin-http/src/forward.rs`

**Interfaces:**
- Consumes: the isolation of `lost-quorum.json`'s recording (`egress_start`, `down_all`).

- [ ] **Step 1: Record 2.0.7 without a leader:** `GET /v1/nope`, `GET /v1/job`, `DELETE /v1/jobs`, `POST /v1/operator/autopilot/configuration`, each with status, body, headers and elapsed time; then the same with a leader. Egress probe and inspection pass first; nothing is left afterwards.
- [ ] **Step 2: Write the failing test** `paths_no_route_serves_do_not_wait`: each recorded case with the recorded status and body, and under 1 s if the recording was at once. If the recording waits 5 s as ronin does, there is no code change: drop the "provisional" from http-api.md and skip Step 3.
- [ ] **Step 3: Implement** in `forward.rs`: a request no route or method matches is answered locally. Use axum's own routing; no second route table.
- [ ] **Step 4: Gates and commit.** `docs(http): record …` for the fixture, `fix(http): answer unknown paths without a leader` for the code.

### Task 5: Loose ends of the membership code

**Files:**
- Modify: `crates/ronin-server/src/raft/listener.rs` (`Serve::first`), `crates/ronin/src/cluster.rs` (`tend`'s failure key), `crates/ronin-server/src/raft/machine.rs` (unreadable pairs), `crates/ronin/src/cluster/plan.rs`
- Modify: `Cargo.toml`, `Cargo.lock` (tag v0.12.1), `crates/ronin-server/src/raft/log.rs` (module docs), `docs/protocol/rpc.md`
- Modify: `docs/protocol/gossip.md`
- Test: `crates/ronin-server/tests/raft_replication.rs`, `cluster_groups.rs`, `cluster_plan.rs`, `crates/ronin-server/tests/raft_machine.rs`, `crates/ronin/tests/agent.rs`

- [ ] **Step 0: kiyome-crates v0.12.1, as its own commit** (added 2026-12-24).
  - First change the test: `a_long_install_costs_at_most_two_elections` becomes `a_long_install_costs_no_election`; in both cases (no entries after the snapshot, three entries) the term and the leader are unchanged. It fails on v0.11.0. Then pin the tag; it passes, 10 runs in a row and 10 beside 20 busy loops.
  - `git grep 'runtime_config'` finds no use in ronin outside comments.
  - Replace the limit in `rpc.md` §1 and in the module docs of `log.rs` with what stays of it (Q1). Keep the 30 s for the last chunk with its install, and the archive size that follows from it.
  - `gossip.md`, "Lost Raft state": the bullet on `node-id` kept alone. With openraft's `loosen-follower-log-revert` the leader refills such a server, and a debug build no longer panics. It stays unsafe, and the text says why: the server has forgotten its vote and the entries it confirmed. No test of ronin may rely on that panic.
  - Commit: `fix(raft): a long install calls no election`.
- [ ] **Step 1: Write the failing tests.**
  - `refusals_are_remembered_for_1024_peers`: the 1025th IP clears the set; no more than 1024 entries are kept.
  - `a_failing_tag_is_reported_once`: `set_tags` fails while `propose_group` succeeds; one line, not one per second.
  - `an_unreadable_newer_pair_is_kept`: its `.json` is renamed to `.json.unreadable`, not deleted; the older pair loads and openraft is served the older one.
  - `a_joint_configuration_left_behind_is_finished`: a membership of two sets with nothing else to do plans one change that ends it, guarded as every other.
  - `a_joiner_wanted_by_two_groups_costs_one_election` (Q6): the healthy group's term rises by at most one.
- [ ] **Step 2: Run them.** Expected: the first four fail. The fifth pins Q6; if it fails, stop and report NEEDS_CONTEXT with the terms seen.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: The flake `retry_join_joins_once_the_peer_answers`.** Find the cause first: 100 runs under load, with the failing output in the report. Fix the cause; no longer timeout without one. Seen once on 2026-12-24: `Address already in use`, since the test frees a port and binds it again 250 ms later.
- [ ] **Step 5: Gates, 5× cluster run, mutants.**
- [ ] **Step 6: Commit.** One commit per item, `fix(raft): …`, `fix(cluster): …`, `test(agent): …`.

### Task 6: Large entries

**Files:**
- Modify: `crates/ronin-server/src/raft/log.rs` (`MAX_ENTRY`, `write`, `propose_group`, `RaftLogConfig`, the heartbeat task)
- Modify: `docs/protocol/rpc.md`, `docs/protocol/http-api.md`
- Test: `crates/ronin-server/tests/raft_replication.rs`, `raft_log.rs`

**Interfaces:**
- Consumes: `RaftLogConfig` as Task 2 left it; the slowed connector of its snapshot tests.
- Produces: `pub const MAX_ENTRY: usize = 16 << 20`; `RaftLogConfig { heartbeat_ms: 90, append_timeout_ms: 300, .. }`: `heartbeat_ms` is now what ronin sends, `append_timeout_ms` is openraft's `heartbeat_interval`.

- [ ] **Step 1: Write the failing tests.**
  - `a_large_entry_is_replicated`: two voters over a connector that needs 250 ms for an entry of `MAX_ENTRY`. The write commits, the term stays the same, the entry is sent at most twice.
  - `an_entry_over_the_limit_is_refused`: `MAX_ENTRY + 1` encoded bytes give the text of Q5 and no log entry; exactly `MAX_ENTRY` is written; the next write works.
  - `an_idle_leader_sends_its_heartbeats`: over 2 s an idle leader sends at least 15 AppendEntries to a follower; a follower sends none.
  - `the_timers_are_those_of_the_plan` has the new values.
- [ ] **Step 2: Run them.** Expected: all fail. The first shows today's behaviour: put the number of repeated requests and the terms into the report.
- [ ] **Step 3: Implement.** Check the size on the encoded entry, before a waiter is registered. The heartbeat task ends with the log and does nothing on a server that does not lead.
- [ ] **Step 4: Measure** an idle group of three for 30 s (heartbeat interval, largest contact age: under 200 ms) and the failover (10 runs: under 4 s). Compare with the numbers in Task 2's report.
- [ ] **Step 5: Docs.** `rpc.md` "Timeouts": the two timers, the new election wait, the entry limit and the link speed it needs.
- [ ] **Step 5b: Plans carry their job once** (Q5, amended). Tests:
  - `a_plan_carries_its_job_once`: a plan of 1000 new allocations of a job with 50 KB of templates encodes to less than 4 MiB; after the commit each allocation has the job, equal to the state before this change. The same for 1000 stops of an older job version.
  - `a_plan_that_is_too_large_fails_its_evaluation`: the log does not halt, the next write works, the evaluation ends as failed after the delivery limit.
- [ ] **Step 6: Gates, 5× cluster run, mutants.**
- [ ] **Step 7: Commit.** `fix(raft): give a large entry time to cross the link`, `fix(raft): refuse an entry the peers cannot take`

### Task 7: Forwarded requests name their leader

**Files:**
- Modify: `crates/ronin-rpc/src/lib.rs` (`HttpRequest`), `crates/ronin-http/src/forward.rs` (`Forwarder::leader`, where the request is built), `crates/ronin/src/rpc.rs` (`Methods`, `PoolForwarder`)
- Modify: `docs/protocol/rpc.md`, `docs/protocol/http-api.md`
- Test: `crates/ronin/tests/cluster_ops.rs`, unit tests in `rpc.rs`

**Interfaces:**
- Produces: `HttpRequest { leader: u64, group: Option<[u8; GROUP_LEN]>, .. }`, set in `PoolForwarder::forward` from the same metrics the address comes from.

- [ ] **Step 1: Write the failing tests.**
  - `a_new_group_at_the_leaders_address_takes_no_forwarded_write`: three servers; the leader crashes, its data directory is emptied, and it starts on the same ports with `-bootstrap-expect=1` before the followers elect. Every write a follower acknowledged from the crash on is in the state of the two others afterwards; the new group holds none of them.
  - `a_request_for_another_leader_is_refused`, a table on `Methods`: another node ID; another group; a group unknown on one side, which is served; both right, which is served. Refused is a 500 `No cluster leader`, and nothing is applied.
- [ ] **Step 2: Run them.** Expected: both fail; put the number of lost writes into the report. The first must not depend on who wins a race: say in the report what guarantees that the new group leads before the followers' election, or make the followers unable to elect until then.
- [ ] **Step 3: Implement.** The check comes before the request is decoded further or spawned. Reads are checked too.
- [ ] **Step 4: Docs.** `rpc.md` §1 (`Ronin.Http`), the Forwarding bullet of `http-api.md`.
- [ ] **Step 5: Gates, 5× cluster run, mutants.** Set this plan's Status line to done, with the R2e list.
- [ ] **Step 6: Commit.** `fix(rpc): a forwarded request names the leader it is for`
