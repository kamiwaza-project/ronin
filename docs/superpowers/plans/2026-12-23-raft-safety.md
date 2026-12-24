# Raft safety (R2c: group identity, membership guard, forwarding semantics, RPC limits) Implementation Plan

**Status:** Tasks 1 to 7 done, final review open (2026-12-24). It follows R2b (`2026-12-22-raft-operations.md`). R2d, a later plan, takes:
- first: a follower gets no heartbeat while a snapshot is on its way to it (openraft 0.9.26), so in a group without commits it calls an election after 450 to 600 ms and the transfer starts over, possibly for ever. The fix belongs in kiyome-raft; ronin reconsiders its Raft timeouts (heartbeat 50 ms, election 150 to 300 ms) at the same time;
- a bound for writes that wait on a leader which lost its majority;
- a documented way out for a group that lost its majority for good;
- multi-server snapshot restore, which needs a replicated restore path;
- a `-config` file with `advertise {}` and default-interface advertise selection, which needs an HCL parser;
- forwarding the event stream and snapshot routes;
- R1's parked items;
- a crashed server that comes back on a new serf address (gossip reclaim; record Nomad 2.0.7's behaviour first);
- the stale own address of a single-voter group;
- a graceful leave that removes the server from Raft first;
- `stream_byte` for Phase 2 clients;
- the RPC listener stopping last while spawned forwarded writes are untracked;
- `HoldBack::observe` with a stale membership snapshot restarting a hold-back.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a ronin cluster cannot be disturbed by another group's servers, never wedges itself on a membership change, and answers reads without a leader the way Nomad 2.0.7 does:
- Raft traffic carries a group ID, and a server refuses Raft requests from another group.
- Servers of another group in the same region are not added.
- No membership change starts unless its joint configuration can commit, and none blocks the reconcile loop.
- A dead voter that gossip pruned is cleaned up.
- Forwarded requests are marked in a way a client cannot forge.
- Reads with no known leader, and `X-Nomad-LastContact` on followers, match the 2.0.7 reference.
- The RPC listener has one memory budget, and long-polls cannot starve forwarded writes.
- A snapshot install that fails or is interrupted leaves a data directory that opens again.

**Architecture:**
- **The group ID is 16 random bytes.** The bootstrapper creates it before `initialize`; a leader of an older group without one creates it on its next tick. Every server persists it in `<data_dir>/server/raft-group`.
  - After the `0x52` byte, the dialer writes the 16 bytes (all zero while it knows none). The listener reads them before `kiyome_raft::network::serve`.
  - A server that knows no ID adopts the sender's once it follows that sender as a member of its own membership (Q2). A server that knows one refuses a different non-zero ID.
  - Gossip carries the ID as the tag `ronin_group`, and reconcile ignores candidates of another group.
- **One guard decides every joint change.** `commits(old, new, up)` requires a majority of both the old and the new voter set that lately answered Raft (Q4). Promote, remove-left, readdress, cleanup and `remove-peer` all pass through it. Every membership change is spawned and awaited at most `CHANGE_TIMEOUT`, so `tend` never stalls.
- **Forwarding marks with a request extension.** The leader inserts `Forwarded` into the request it answers for a follower. The middleware reads only the extension, and `?stale` keeps only GET and HEAD local.
- **kiyome-crates brings the shared parts** (v0.10.1: `serve_with`, target node IDs, `durable::pair`). The group prefix lives in ronin's `RpcConnector` and listener, both of which own the stream before kiyome-raft does.

**Tech Stack:** Rust, openraft 0.9.26 through `kiyome_raft::openraft`, kiyome-crates v0.10.1 (`kiyome-rpc`, `kiyome-raft`, `kiyome-gossip`), axum, tokio.

**Spec:**
- `docs/spec/05-server.md` RFT-002, RFT-004, RFT-005;
- `docs/spec/04-compatibility.md` WIRE-004, WIRE-005;
- `docs/adr/0017-internal-raft-log.md`;
- `docs/protocol/gossip.md`, `rpc.md`, `http-api.md`.

## Global Constraints

- **Clean room (02 §2).** Never read HashiCorp Nomad or Consul source: BUSL code after v1.6.5, GitHub main, the Go SDK, or pages that quote them.
  - Facts come from:
    - `docs/`;
    - recordings;
    - public docs pages;
    - black-box probes of the 2.0.7 reference.
  - The group prefix, the `ronin_group` tag and `Forwarded` are ronin-internal (ADR-0017).
  - kiyome-crates and openraft may be read.
- **Production network (binding).**
  - Rust tests bind and dial `127.0.0.1` only.
  - Any run with a real Nomad uses the `devenv/scripts/gossip-interop.sh` isolation:
    - internal podman network;
    - no DNS search domains;
    - IP joins only;
    - fresh gossip key;
    - `egress_start` with the probe and inspection passing;
    - `down_all` on every exit.
  - Never touch anything on the user's network.
- **No mixed Raft groups (D-03, ADR-0017, WIRE-005).** Forwarding goes only to the leader of our own Raft group. Membership changes touch only ronin servers of our own group.
- **RFT-001.** Reach openraft only through `kiyome_raft::openraft`, and kiyome-rpc only through `kiyome-rpc`.
- **Cancel-safety (kiyome-rpc).** A `Router` future is dropped when the client resets its stream. A write or a membership change in flight is spawned, so a dropped future cannot abort it halfway.
- **Privacy.** The repo is public. No internal hostnames, IPs or personal details go into tracked files. Before each push, run the privacy grep over the added lines of `git log -p origin/main..HEAD`; its pattern is kept outside the repo. It must print nothing.
- **Gates before each commit:**
  - fmt, clippy `-D warnings`, `./dev test`;
  - layers, machete, typos, trace, deny, `structs-gen --check`, `exemptions --check`;
  - schema-check whenever a scenario gains a step;
  - `UPDATE_BASELINE=1 ./dev cov`, committing the baseline. The drop stays at most 0.1 pp per crate over the whole plan.
  - `./dev compat-api` and `./dev compat-cli`;
  - for new logic, mutants with `-j 1`, `--timeout 300`, `CARGO_TARGET_DIR` unset, `RONIN_REVISION` set to a full 40-character hash, and `--test-package` for every covering crate;
  - cluster integration tests run 5 times in a row; a flake is fixed at its cause.
- **Traceability.** Tests carry `// req: <ID>`: RFT-002, RFT-004, RFT-005, WIRE-004, WIRE-005 or API-003.
- **Commits.** On main, conventional commits, no attribution lines. Tracked files never cite `.superpowers/`. Run cargo only inside `./dev`. Stage only your own files.
- **Disk.** Stop when the podman VM has less than 10 GB free. Delete nothing yourself.

## Open Questions (provisional decisions)

- **Q1. Group ID.**
  - It is 16 bytes from `uuid::Uuid::new_v4().into_bytes()`. All zero means "unknown".
  - The file `<data_dir>/server/raft-group` holds 32 lowercase hex characters and a newline. It is written to a temporary file and renamed. `-dev` keeps the ID in memory only.
  - **Who creates it:** the bootstrapper, before `initialize`; followers adopt it from the leader's first request (Q2).
  - **An initialized group with no ID** (an R2a or R2b data dir) gets one through the log, because two leaders in a row could otherwise create two different IDs.
    - Its leader proposes a ronin-internal log entry carrying a new ID (`crates/ronin-server/src/raft/entry.rs`, applied in `machine.rs`).
    - Applying it sets and persists the ID on every server that knows none. The first applied entry wins, and later ones are ignored.
    - A leader takes its ID from that apply, never from its own proposal.
    - Before it proposes, a leader with no ID looks at the `ronin_group` tags of the servers in its own membership. If an alive one gossips an ID, it takes that one: its group already has an ID that this server lost.
    - It proposes only once gossip has shown every other member and none carries an ID. Until then it waits, and the group runs without an ID, as before this plan. A restarted leader that proposed at once split its group for good.
  - **The file counts only with an initialized Raft log.**
    - `raft-group` present, `raft.db` missing: the server lost its log and does not start (`LostLog`). A crash cannot cause this, because `raft.db` is created and synced first. Such a server would keep its old ID but forget its vote and the entries it confirmed.
    - `raft.db` present but holding no vote, no entry and no purge mark: a bootstrap crashed before `initialize`. The file is deleted at open and the directory synced; otherwise the old ID would count again as soon as a vote is stored. A bootstrapper always draws a new ID.
  - **A failed store** leaves the ID in memory, marked as not stored. Every tick retries the write until it succeeds. The failure is logged once, not per attempt.
- **Q2. Wire.**
  - The dialer writes the 16 bytes right after `0x52`; the kiyome-raft frame follows unchanged.
  - The listener reads exactly 16 bytes within `REQUEST_DEADLINE`, then compares:
    - both IDs are known and differ: close without a reply. Log `rpc: refused <peer>: Raft group <theirs> is not ours` once per peer IP for the listener's lifetime;
    - otherwise (equal, or either is unknown): serve.
  - **Adoption comes after the answer, not from the prefix.** A server that knows no ID adopts a non-zero one, and logs `raft: joined group <hex>`, only when both hold:
    - it answered an AppendEntries of that connection with `Success` or `PartialSuccess`;
    - its own Raft state, read afterwards with `with_raft_state`, names the leader it follows as a member of its own effective membership.
    - `Success` alone is too weak: a new leader's empty heartbeat with no previous log ID always succeeds. Node IDs come from agent UUIDs, so a foreign leader is not in our membership unless its log has already replaced ours.
    - So a stray connection, a vote, or a foreign leader's heartbeat or conflicting append adopts nothing. A fresh server adopts once the log it received contains the membership.
    - A lagging server whose group entry was compacted into a snapshot learns the ID from the first append after the install.
    - Remaining gap: a fresh server at an address that a foreign leader still dials can be filled by that leader. The target node ID in kiyome-raft v0.10.0 closes it.
- **Q3. Gossip.**
  - Tag `ronin_group=<32 hex>`, announced once the ID is known.
  - Tag `ronin_raft=1` is announced once the server's effective membership is not empty. A vote alone is no membership: a new server stores one with the first heartbeat, long before its first snapshot is installed. If it leaves the configuration in between, it must still look like a fresh server, or it is never added again.
  - `eligible` also requires: the candidate's group is unknown, or ours is unknown, or they are equal.
  - While our own ID is unknown, a leader adds no server that gossips a `ronin_group` and is not a member yet. Otherwise it could add another group's server and then take that group's ID (Q1).
  - Task 5 replaces that rule with a stricter one: a leader adds a non-member only if it gossips our known `ronin_group`, or gossips neither `ronin_group` nor `ronin_raft`, which means it has no Raft log yet. Any other server already belongs to some group, named or not. It is skipped and warned about once: `cluster: not adding server <name>: it already belongs to a Raft group`.
  - A server of another group is warned about once: `cluster: ignoring server <name>: Raft group <hex> is not ours`.
- **Q4. The guard.**
  - `up` = `me` plus every member, voter or learner, that answered a Raft request within `UP_WITHIN = 2 s` (provisional), from the leader's `Contacts`. IDs are distinct.
    - Only Raft contact decides whether a change can commit. Gossip status and `LastContactThreshold` do not: a leaving server still answers for a moment, so of two voters the leaver can be removed, and a threshold of 0 must not block every change.
    - One exception: contact is known by address, so when two members have the same address, one other than `me` is `up` only if gossip shows it alive. Otherwise the dead ID of a server that came back with an empty data directory would count through its successor.
    - `plan_cleanup` keeps its own autopilot health checks and passes the guard as well.
  - `commits(old, new, up)` = `2·|old ∩ up| > |old|` and `2·|new ∩ up| > |new|`.
  - `old` is the last set of the effective membership, `get_joint_config().last()`, never the union: openraft builds the next change from it, also when an earlier leader left a joint configuration behind.
  - `up` and the guard are judged again right before each joint change starts, not once per tick.
  - A refusal in reconcile or cleanup is logged once per ID.
  - The guard applies to:
    - promote (`AddVoterIds`);
    - remove-left (`RemoveVoters`);
    - readdress;
    - cleanup;
    - operator `remove-peer`.
  - `add_learner` makes no joint change and is not guarded.
  - Readdress skips an ID that gossip shows at more than one address.
- **Q5. Timeouts.**
  - `CHANGE_TIMEOUT = 10 s` (provisional). Every `change_membership`/`add_learner` is spawned and its handle awaited at most that long.
  - On timeout, reconcile reports it once per ID and moves on; the spawned change keeps running.
  - `remove-peer` answers 500 in two provisional cases:
    - when the guard refuses: `removing <id> would leave no healthy majority`;
    - on timeout: `the membership change did not commit within 10s`.
- **Q6. Pruned voter.** `plan_cleanup` treats a voter with gossip status `none` (pruned or reaped) like `failed`: same stabilization time and same guard. Provisional; Nomad's behaviour is unrecorded.
  - Cleanup never removes a voter that is `up` or that answered Raft within `ServerStabilizationTime`, whatever gossip says: a restarted server's own gossip can be empty or partial while Raft works, and a short gap in contact is not a dead server. The exception for a shared address in Q4 applies here too.
  - This is judged again right before each removal, not once per tick.
- **Q7. Without a known leader** (recorded in Task 2, `fixtures/api/probes/no-leader.json`, http-api.md ~70-74):
  - A request that would be forwarded — a default read, a blocking read, a write, and `/v1/status/leader` and `/v1/status/peers` — first waits up to `LEADER_WAIT = 5 s` for a leader. If a leader appears, it is forwarded (the status routes are then answered locally as today). Otherwise it answers 500 `No cluster leader` (text) with no `X-Nomad-Index`, `X-Nomad-KnownLeader` or `X-Nomad-LastContact`.
  - A blocking read without a leader is the same 500 after 5 s, whatever its `wait`.
  - A `?stale` read is answered locally at once with `X-Nomad-KnownLeader: false`; a `?stale` blocking read waits its `wait` as usual.
  - **A leader without a majority counts as no leader.** openraft 0.9.26 never steps down, so a server that leads but had no quorum acknowledgement for `QUORUM_LOST = 2 s` (provisional) is answered for as above: 500 after `LEADER_WAIT`, `?stale` reads with `X-Nomad-KnownLeader: false`. Its last contact is the time since that acknowledgement. A write that was already waiting for its commit keeps waiting and may still commit; bounding it is R2d's.
- **Q8. LastContact.**
  - Header: a follower's `X-Nomad-LastContact` on a `?stale` read is the milliseconds since its leader last contacted it (recorded: 63 with a leader, 330655 long after the leader stopped). A forwarded or leader-served read has `0`.
  - Source: openraft's `vote_last_modified()`. Verify in Task 3 that every accepted AppendEntries touches it; if not, record the contact in the listener's Raft arm instead.
  - `/v1/agent/self` `stats.raft.last_contact` is the same time as a Go duration string (recorded `5m40.8s`); the leader keeps today's value.
  - Header sites: `blocking.rs` `with_last_contact`, `job_routes.rs` revert, `search.rs`.
- **Q9. RPC limits.**
  - One `Arc<Semaphore>` of `RPC_READ_BUDGET = 256 MiB` per listener is shared by every `0x06` session (`SessionConfig::budget`).
  - Replies of `Ronin.Http` hold permits of a second `RPC_REPLY_BUDGET = 256 MiB` semaphore sized to the reply, through `Router::call_charged` and `Body::hold`.
  - **No answer waits for room.** Permits are taken only if they are free at once:
    - a `GET` without room is refused at once and its answer freed; a read is safe to repeat;
    - any other method's answer is always sent, uncharged if there is no room, because its write is already committed and an error would invite a second one.
    - A waiting answer would sit in memory outside the budget, and one stalled peer's answers would hold up everyone else's.
    - Cost: more than 256 MiB of unread long-poll answers at once give some 500s.
  - The follower forwards GETs carrying `index` over a second pool, `blocking_pool`, so long-polls never take a stream from writes.
  - `forward_pool` times a call out after `FORWARD_TIMEOUT = 90 s`: 30 s for the body, the commit, 30 s for the reply. `blocking_pool` keeps the long-poll timeout. A refused large request otherwise hangs its caller for that long, since kiyome-rpc ends the stream without a reset.
  - All values are provisional.
- **Q10. Forwarded marker.**
  - `pub struct Forwarded;` is inserted into the request extensions by `Local::answer`. `forward::forwards` checks the extension, never a header.
  - The follower no longer sends `X-Ronin-Forwarded`, and a client's header is ignored.
  - `?stale` keeps only GET and HEAD local. Recorded deviation: 2.0.7 keeps `PUT /v1/system/gc?stale` on the server (200 at once even without a leader) while a `?stale` job register is forwarded; ronin forwards every `?stale` write, so only `gc?stale` without a leader differs (500 after 5 s). Document it in http-api.md as a ronin deviation.

- **Q11. Log purge and snapshot install.** openraft 0.9.26 purges the log durably while the state machine is still installing the snapshot that covers it (`following_handler/mod.rs:321-325`, `raft_core.rs:1662`).
  - If the install, or an apply queued before it, then fails, the data directory holds neither the log nor the snapshot, and `Raft::new` fails at every later start.
  - The fix is shared: kiyome-raft (`kiyome_raft::durable::pair`, since v0.9.2) offers a waiting log store and a wrapper around the state machine, passed to `Raft::new` as a pair. ronin writes no wrapper of its own.
  - While a purge waits, openraft's core on that server answers nothing. Task 7 measures how long that is.

## Review Focus

- An R2b data dir with no `raft-group` file keeps working: the leader creates an ID and the followers adopt it (Task 4 `an_old_group_gets_an_id`).
- A restarted server keeps its group ID and still serves its group (Task 4 `the_group_survives_a_restart`).
- Two voters, one left and gone from Raft: no `RemoveVoters` starts, and the reconcile loop keeps ticking (Task 5 `a_left_voter_of_two_starts_no_change`).
- A client sending `X-Ronin-Forwarded: 1` to a follower is still forwarded (Task 3 `a_client_cannot_forge_the_forwarded_mark`).
- A leader dialling a reused address now served by another group's server leaves that server's log untouched (Task 4 `a_foreign_leader_is_refused`).

---

### Task 1: Released-port flakes

**Files:**
- Modify:
  - `crates/ronin/tests/agent.rs` (`the_server_gossips_its_rpc_port_and_the_ronin_tag` ~2420, `a_halted_log_ends_the_agent` ~671);
  - `crates/ronin-cli/src/commands/status.rs` (`matches_list_refuse_or_wait` ~444);
  - `crates/ronin-cli/src/commands/mod.rs` (`serve` ~1130) if the fix needs it.

**Interfaces:** none produced.

- [ ] **Step 1: Remove every assertion that a released port refuses.**
  - In the agent tests, assert instead that `stop()` returned, which already joins the listeners.
  - In `matches_list_refuse_or_wait`, keep the fake server bound until the test ends. After its bodies are consumed it accepts and drops every connection. Assert the CLI error ronin-cli gives for a closed connection; read it from the code, do not guess.
- [ ] **Step 2: Run** `./dev test` three times; both tests pass each time.
- [ ] **Step 3: Gates and commit** `test: stop assuming a released port stays unused`.

### Task 2: Probe Nomad 2.0.7 without a leader

**Files:**
- Create: `fixtures/api/probes/no-leader.json`.
- Modify: `docs/protocol/http-api.md`, near line 63 and the forwarding paragraph near line 67.

**Interfaces:**
- Produces: the recorded facts that Task 3 matches, and the fixture.

- [ ] **Step 1: Start the reference cluster** with the `reference-cluster` compose profile under the full isolation of `devenv/scripts/gossip-interop.sh`. `egress_start` must pass its probe and inspection, and `down_all` must run on every exit.
- [ ] **Step 2: Record through the loopback relay to `nomad-server1`, with a leader.**
  - Transfer leadership away from `nomad-server1`.
  - Record `GET /v1/jobs`, `GET /v1/jobs?stale` and `PUT /v1/system/gc?stale` on it.
- [ ] **Step 3: Record with no leader.**
  - Stop `nomad-server2` and `nomad-server3`, and wait until `/v1/status/leader` on `nomad-server1` answers `""`.
  - Record:
    - `GET /v1/jobs`;
    - `GET /v1/jobs?stale`;
    - `GET /v1/jobs?index=1&wait=2s`;
    - `PUT /v1/system/gc`;
    - `GET /v1/agent/self`, keeping its `stats.raft.last_contact` only.
- [ ] **Step 4: Write the fixture** as `{"exchanges":[{"request":{"method","path"},"status","headers":{only x-nomad-*},"body"}]}`, with every request and the time it took.
- [ ] **Step 5: Write the facts into `http-api.md`.**
  - Cover: status and body for each case, `X-Nomad-KnownLeader`, `X-Nomad-LastContact` (value or shape), and how long the blocking read waited.
  - Mark each fact "probed 2026-12-23 against 2.0.7".
- [ ] **Step 6: Commit** `docs(http): record how 2.0.7 answers without a leader`.

### Task 3: Forwarding semantics

**Files:**
- Modify:
  - `crates/ronin-http/src/forward.rs`;
  - `crates/ronin-http/src/blocking.rs`, `job_routes.rs`, `search.rs`, `agent.rs` (LastContact);
  - `crates/ronin-http/src/lib.rs` (`ClusterStatus`), `crates/ronin-http/src/raft.rs` (`RaftCluster`);
  - `docs/protocol/http-api.md`.
- Test: `crates/ronin-http/tests/forward.rs`, `crates/ronin/tests/cluster.rs`.

**Interfaces:**
- Consumes: Task 2's recorded answers.
- Produces:
  - `pub struct Forwarded;` in `ronin_http::forward`;
  - `ClusterStatus::last_contact(&self) -> Duration`, which is zero on the leader;
  - `pub const LEADER_WAIT: Duration = Duration::from_secs(5);` in `ronin_http::forward`.

- [ ] **Step 1: Failing tests** (req: WIRE-004, API-003):
  - `a_client_cannot_forge_the_forwarded_mark`: a follower forwards a GET that carries `X-Ronin-Forwarded: 1`.
  - Rewrite `a_forwarded_request_is_not_forwarded_again`: the leader's `Local::answer` marks the request with `Forwarded`, and a request carrying the extension is answered locally.
  - `stale_keeps_only_reads_local`: `PUT ...?stale` on a follower is forwarded, and `GET ...?stale` is answered locally.
  - Replace `without_a_leader_nothing_is_forwarded` with `a_default_read_without_a_leader` (500 `No cluster leader`, none of the three headers, after `LEADER_WAIT`), `a_blocking_read_without_a_leader_waits_five_seconds_not_wait`, `status_routes_without_a_leader_answer_500`, `a_leader_appearing_within_the_wait_is_used`, and `a_stale_read_without_a_leader_is_answered` (200, `X-Nomad-KnownLeader: false`). Make the wait injectable so tests do not sleep 5 s each.
  - `a_follower_reports_its_last_contact`: cluster test; a stale GET on a follower has `X-Nomad-LastContact` below 1000, the leader's is `0`, and the follower's `/v1/agent/self` `stats.raft.last_contact` parses as a Go duration.
- [ ] **Step 2: Implement per Q7, Q8 and Q10.** Delete `HEADER_FORWARDED`, and update the doc comments at `forward.rs:1-19` and `blocking.rs:11-13`.
- [ ] **Step 3: Gates and mutants.**
- [ ] **Step 4: Commit** `fix(forward): mark forwarded requests internally and answer reads without a leader like 2.0.7`.

### Task 4: Raft group identity

**Files:**
- Modify:
  - `crates/ronin-rpc/src/lib.rs`: `Group`, and `RpcConnector` writing the prefix;
  - `crates/ronin-server/src/raft/log.rs`, `entry.rs`, `machine.rs`: load, persist, create and adopt, and the upgrade entry;
  - `crates/ronin-server/src/raft/listener.rs`: read and check the prefix;
  - `crates/ronin-gossip/src/lib.rs`: the `ronin_group` tag;
  - `crates/ronin/src/cluster.rs`: create at bootstrap and on upgrade; `eligible`;
  - `crates/ronin/src/agent.rs`: wiring;
  - `docs/protocol/rpc.md` (around line 16), `docs/protocol/gossip.md` (the tag table around 166-175, and line 179).
- Test:
  - `crates/ronin-rpc` unit tests;
  - `crates/ronin-server/tests/raft_log.rs`;
  - `crates/ronin-gossip` tests;
  - `crates/ronin/tests/cluster.rs`.

**Interfaces:**
- Produces:
  - `pub const GROUP_LEN: usize = 16;`
  - `#[derive(Clone, Default, Debug)] pub struct Group` in `ronin_rpc`, with:
    - `get(&self) -> Option<[u8; GROUP_LEN]>`;
    - `set(&self, id: [u8; GROUP_LEN]) -> bool` (true only if it was unknown; it never overwrites);
    - `hex(&self) -> Option<String>`;
  - `RpcConnector::with_group(self, Group) -> Self`;
  - `RaftLog::group(&self) -> &Group`;
  - `RaftLog::found_group(&self) -> io::Result<[u8; GROUP_LEN]>`, which creates and persists an ID if none is known and returns the current one;
  - `RaftLog::join_group(&self, id: [u8; GROUP_LEN]) -> io::Result<bool>`, which sets and persists;
  - `RaftLog::propose_group(&self) -> BoxFuture<'_, Result<(), LogError>>`, which writes the Q1 log entry when the group is initialized and knows no ID;
  - `ServerTags.group: Option<String>`.
  - `serve_rpc`, `serve_raft`, `serve_raft_with` and `serve_rpc_with` take `log: Arc<RaftLog>` where they now take the openraft handle.

- [ ] **Step 1: Failing tests** (req: RFT-002, WIRE-005):
  - `a_raft_dial_writes_the_group_after_the_raft_byte`: the bytes are `0x52`, then 16 group bytes, then the frame.
  - `an_unknown_group_dials_zeros`.
  - `a_foreign_group_is_refused`: the listener closes, the openraft log is unchanged, and exactly one refusal line appears for repeated dials.
  - `an_unknown_server_adopts_the_first_group`: the file holds the hex.
  - `the_group_survives_a_restart`.
  - `ronin_group_round_trips_in_the_tags`, and an absent tag parses as `None`.
  - `a_second_group_in_the_region_is_not_added`: cluster test, two single-server groups gossip-joined; neither adds the other, and both keep their own leader.
  - `an_old_group_gets_an_id`: start a group whose data dirs have no `raft-group`. Within 10 s every server's file holds the same ID.
  - `a_foreign_leader_is_refused`.
- [ ] **Step 2: Implement per Q1–Q3.**
- [ ] **Step 3: Gates, the 5× cluster run, and mutants.**
- [ ] **Step 4: Commit** `feat(raft): a group ID on the Raft transport and in gossip`.

### Task 5: Membership guard, timeouts and pruned voters

**Files:**
- Modify:
  - `crates/ronin/src/cluster.rs` (`plan_reconcile`, `readdress`, `removal`, `plan_cleanup`, `tend`, `RaftControl::remove`);
  - `crates/ronin-http/src/raft.rs` (the `remove-peer` route);
  - `docs/protocol/gossip.md` (line 181 and around 183), `docs/protocol/http-api.md` (`remove-peer` around 173, autopilot around 179).
- Test: `crates/ronin/tests/cluster.rs`.

**Interfaces:**
- Produces:
  - `pub(crate) fn commits(old: &BTreeSet<u64>, new: &BTreeSet<u64>, up: &BTreeSet<u64>) -> bool`;
  - `pub(crate) const CHANGE_TIMEOUT: Duration = Duration::from_secs(10);`

- [ ] **Step 1: Failing tests** (req: RFT-004, RFT-005):
  - Pure tests for `commits`:
    - 3 voters with 1 down: removing the down one passes, removing an up one fails;
    - 2 voters with 1 down: every change fails;
    - 5 voters with 2 down: removing one down passes;
    - a promotion where the new voter is down fails.
  - `a_left_voter_of_two_starts_no_change`: one that left and no longer answers Raft. The reconcile plan is empty, and the cluster test sees `tend` keep announcing.
  - `a_leaving_voter_of_two_is_removed`: one that left and still answers. The survivor leads alone afterwards and commits a write.
  - `readdress_skips_an_id_at_two_addresses`.
  - `only_our_group_or_a_fresh_server_is_added`: a pure test over our group known or unknown, and a candidate that is fresh, of our group, of another group, or with `ronin_raft` but no group. It replaces the `withhold_grouped` filter.
  - `a_leader_without_an_id_adds_no_grouped_server` also adds an ungrouped fresh server and waits until it is a member, which proves that reconcile ran.
  - `a_group_without_quorum_queues_one_group_entry`: `propose_group` runs under `CHANGE_TIMEOUT` like a membership change, and a retry does not append another entry while one is pending.
  - `a_pruned_dead_voter_is_cleaned_up`: cluster test; crash a server, `force-leave -prune` it, and it leaves the configuration.
  - `remove_peer_without_a_healthy_majority_is_refused`: 500 with the Q5 text.
  - `a_stuck_change_does_not_stall_reconcile`: unit test with a change that never resolves; the loop moves on after `CHANGE_TIMEOUT`.
- [ ] **Step 2: Implement per Q4–Q6.** `plan_cleanup` keeps its own checks and calls `commits`.
- [ ] **Step 3: Gates, the 5× cluster run, and mutants.**
- [ ] **Step 4: Commit** `fix(cluster): guard every joint change and bound it in time`.

### Task 6: RPC session limits

**Files:**
- Modify:
  - `crates/ronin-server/src/raft/listener.rs`: read budget; fix the `serve_raft_with` doc (its `deadline` is also the write deadline);
  - `crates/ronin/src/rpc.rs`: `Methods::call_charged`, `blocking_pool`, `PoolForwarder`;
  - `docs/protocol/rpc.md`.
- Test: `crates/ronin-server/tests/raft_log.rs`, `crates/ronin/tests/cluster.rs` or a `crates/ronin` unit test.

**Interfaces:**
- Produces: `RPC_READ_BUDGET` and `RPC_REPLY_BUDGET` (`usize`, 256 MiB each), and `forward_pool()` plus `blocking_pool()`.

- [ ] **Step 1: Failing tests** (req: WIRE-004):
  - `sessions_share_one_read_budget`: with a small budget set through the `_with` path, a second session's read over the budget fails, and the first session keeps working.
  - `a_forwarded_reply_holds_its_charge_until_written`: the reply semaphore's available permits drop while a reply waits on a non-reading peer, and come back when the write deadline cuts it.
  - `a_long_poll_does_not_hold_up_a_write`: with the pools' stream limit lowered for the test, the forwarded long-polls fill `blocking_pool`, and a forwarded write still succeeds.
  - Tests that kill the surviving `listener.rs` mutants: a value over `max_value` is refused; connections over `max_conns` are refused; a stopping listener drains within `drain`.
- [ ] **Step 2: Implement per Q9.**
- [ ] **Step 3: Gates and mutants.**
- [ ] **Step 4: Commit** `feat(rpc): one memory budget per listener and a separate pool for long-polls`.

### Task 7: Durable snapshot install

Pins kiyome-crates v0.10.1 (v0.10.0 plus an additive change to kiyome-snapshot). Since v0.9.1 it adds `kiyome_raft::durable`, and every Raft request frame names its target node, which `serve_with` checks. That closes the remaining gap in Q2. There is no fallback to older frames, so all servers of a cluster upgrade together, as the group prefix already requires.

**Files:**
- Modify:
  - the kiyome-crates pins, with the byte copies `dev`, `devenv/tools.toml` and `devenv/scripts/mutants.sh`;
  - `crates/ronin-server/src/raft/log.rs`: open the pair and pass it to `Raft::new`; the start check;
  - `crates/ronin-server/src/raft/machine.rs`: `persist`.
- Test: `crates/ronin-server/tests/raft_log.rs`, `machine.rs` unit tests.

**Interfaces:**
- Consumes: the waiting log store and the state-machine wrapper of kiyome-raft. Take the signatures from the tag.

- [ ] **Step 1: Failing tests** (req: RFT-003):
  - `a_failed_install_leaves_a_directory_that_opens`: a follower with log entries gets a snapshot whose install fails; it opens again on the same directory and catches up.
  - `an_apply_failing_before_an_install_leaves_a_directory_that_opens`.
  - `a_purged_log_without_its_snapshot_is_refused_clearly`: `RaftLog::open` fails with kiyome-raft's text, not with openraft's missing-entries error.
  - `a_request_for_another_node_id_is_not_answered` (req: RFT-002): a vote sent through `RpcConnector` to a target ID the server does not have gets no reply, and the server's vote and log are unchanged.
  - `a_follower_replaced_at_its_address_leaves_the_leader_running` (cluster test, req: RFT-002): the leader has replicated to a follower that is crashed and comes back with an empty data directory at the same address, without a leadership transfer. The leader stays leader, commits a write, and the group ends with three voters. On v0.9.1 the new server answers for the old ID with an empty log, and openraft panics in the leader (`follower log reversion is not allowed`). The checked target ID must prevent that; the openraft feature `loosen-follower-log-revert` stays off, because it would accept a voter that forgot its log.
  - `a_snapshot_without_its_log_is_refused` (req: RFT-002): `raft.db` is deleted, the snapshots and `raft-group` stay. `RaftLog::open` fails with a clear text. Otherwise the server starts from the snapshot's membership, which can name it as the only voter: it leads under the right group ID and acknowledges writes beside the live group.
  - `a_group_file_without_its_log_is_ignored` (req: RFT-002, Q1): `raft-group` beside an empty `raft.db`. The file is gone after the start; a bootstrap start draws a different ID; a start without bootstrap knows no ID, also after a vote was stored and it opened again.
  - `a_group_file_without_raft_db_is_refused` (req: RFT-002, Q1): `raft.db` is deleted, `raft-group` stays, no snapshot exists. `RaftLog::open` fails with `LostLog`.
  - `an_old_pair_that_cannot_be_deleted_does_not_fail_the_snapshot`: the new pair is durable, so `persist` logs the failed cleanup and returns `Ok`.
- [ ] **Step 2: Implement per Q11 and Q1.** The two start checks read the log store once, before `Raft::new`. The vote is what tells a lost log from a crash: a fresh follower that stored its first snapshot and crashed before the purge has a vote and no entries, and must start. gossip.md documents what cannot be detected: an old copy of the whole `server/` directory put back, and a `node-id` kept alone, without `raft.db`, `raft-group` and the snapshots. `Machine::open` also syncs the snapshot directory once before it reads the stored pairs. Update the Q2 gap note in `rpc.md` and `gossip.md`.
- [ ] **Step 3: Measure** the install time of a 100 MB snapshot archive, and write it into the report and into the `log.rs` module doc if it exceeds the election timeout.
- [ ] **Step 4: Gates, the 5× cluster run, and mutants.** Update this plan's Status line to done, with the R2d list.
- [ ] **Step 5: Commit** `fix(raft): keep the log until a snapshot install is durable`.
