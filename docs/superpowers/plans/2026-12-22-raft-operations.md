# Raft operations (R2b: forwarding, peer view, operator raft, autopilot) Implementation Plan

**Status:** done 2026-12-23 (Tasks 1–5). It follows R2a (`2026-12-22-raft-cluster.md`). R2c, a later plan, takes:
- Raft transport group identity: carry a group or cluster ID in the `0x52` preamble or the request frame and refuse a mismatch; otherwise a stale peer address reused by another cluster's server can get AppendEntries or InstallSnapshot from our leader;
- multi-server snapshot restore, which needs a replicated restore path;
- a `-config` file with `advertise {}` and default-interface advertise selection, which needs an HCL parser;
- a group-identity tag, so that a second group in one region is detected;
- `LastContact` for a stale or unreachable follower;
- forwarding the event stream and snapshot routes;
- R1's parked items;
- a crashed server that comes back on a new serf address (gossip reclaim; record Nomad 2.0.7's behaviour first);
- the stale own address of a single-voter group;
- adopting kiyome-crates v0.9.0: `SessionConfig::write_deadline` on the `0x06` session, `stream_byte` for Phase 2 clients, and with them a listener-wide RPC session memory budget (`SessionConfig::budget`);
- the flakes `the_server_gossips_its_rpc_port_and_the_ronin_tag` and `status::tests::matches_list_refuse_or_wait`, which assume a released port stays unused;
- local reads with no known leader answer 200 instead of an error;
- a dead voter whose gossip member was pruned (`force-leave -prune`) is never cleaned up;
- one shared guard for cleanup and readdress: never start a membership change whose joint configuration cannot commit;
- marking forwarded requests with a request extension instead of the client-forgeable `X-Ronin-Forwarded` header, before ACLs.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a three-server ronin cluster behaves like one server to clients and operators:
- Any server answers writes and consistent reads by forwarding to the leader.
- `operator raft list-peers` shows every server's UUID and node name.
- `remove-peer` and `transfer-leadership` work.
- A crashed server is cleaned up by autopilot, and one that comes back on a new address is re-addressed.

**Architecture:**
- **The RPC port carries a msgpack-RPC session.** Port 4647 gains the observed multiplexed preamble `0x06`, served by `kiyome_rpc::serve_session`. Two ronin-internal methods (ADR-0017 style, never seen by Nomad) are served on it:
  - `Ronin.Http` forwards a whole HTTP request to the leader's router.
  - `Ronin.Elect` asks a server to start an election.
- **Forwarding is one middleware in `ronin-http`.** It sits behind a `Forwarder` trait, as `Membership` and `ClusterStatus` do, so `ronin-http` has no transport. The agent implements the trait with a `kiyome_rpc::Pool`.
- **Operator routes resolve servers through gossip.**
  - `RaftCluster` joins the Raft membership with the gossip pool (`raft_id(tags.id) == node`) to show UUIDs and node names.
  - `remove-peer` and `transfer-leadership` call openraft's membership API and `Ronin.Elect`.
- **Per-peer last contact is measured where it happens.** The Raft connector records the time of every Raft response by peer address. Autopilot health and dead-server cleanup read it.

**Tech Stack:**
- Rust 1.99 (edition 2024).
- kiyome-crates v0.8.1:
  - `kiyome-rpc`: `serve_session`, `Router::call_body`, `Pool`;
  - `kiyome-raft`;
  - `kiyome-codec`.
- openraft 0.9.26, through `kiyome_raft::openraft`.
- `tokio`, `tokio-util`.

**Spec:**
- `docs/spec/05-server.md`: RFT-002, RFT-004 and RFT-005.
- `docs/spec/04-compatibility.md`: WIRE-004 and WIRE-005.
- `docs/protocol/rpc.md` §1–2.
- `docs/protocol/http-api.md`: status, operator raft and autopilot rows.
- `docs/protocol/cli.md`: the `cli-cluster` rows.
- `docs/adr/0017-internal-raft-log.md`.
- Public docs (developer.hashicorp.com): consistency modes (default vs `stale`), and the autopilot configuration and health fields.

## Global Constraints

- **Clean room (02 §2).** Never read HashiCorp Nomad or Consul source: BUSL code after v1.6.5, GitHub main, the Go SDK, or pages that quote them.
  - Facts come from:
    - `docs/`;
    - recordings;
    - public docs pages;
    - black-box probes of the 2.0.7 reference.
  - Method names, the forwarding envelope and the election request are ronin-internal (ADR-0017, WIRE-004).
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
- **No mixed Raft groups (D-03, ADR-0017, WIRE-005).** Forwarding goes only to the leader of our own Raft group. Membership changes touch only ronin servers.
- **RFT-001.** Reach openraft only through `kiyome_raft::openraft`, and kiyome-rpc only through `kiyome-rpc`.
- **Cancel-safety (kiyome-rpc v0.8).** A `Router` future is dropped when the client resets its stream. A write or a membership change in flight is spawned, so a dropped future cannot abort it halfway.
- **Privacy.** The repo is public. No internal hostnames, IPs or personal details go into tracked files. Before each push, run the privacy grep over the added lines of `git log -p origin/main..HEAD`; its pattern is kept outside the repo. It must print nothing.
- **Gates before each commit:**
  - fmt, clippy `-D warnings`, `./dev test`;
  - layers, machete, typos, trace, deny, `structs-gen --check`, `exemptions --check`;
  - schema-check whenever a scenario gains a step;
  - `UPDATE_BASELINE=1 ./dev cov`, committing the baseline. The drop stays at most 0.1 pp per crate over the whole plan. Current baselines:
    - ronin: 100/100;
    - ronin-http: 99.73/100;
    - ronin-server: 99.68/98.72;
    - ronin-rpc: 100/–;
    - ronin-gossip: 100/100.
  - `./dev compat-api` and `./dev compat-cli`;
  - for new logic, mutants with `-j 1`, `CARGO_TARGET_DIR` unset, `RONIN_REVISION` set to a full 40-character hash, and `--test-package` for every covering crate;
  - cluster integration tests run 5 times in a row; a flake is fixed at its cause.
- **Traceability.** Tests carry `// req: <ID>`: RFT-004, RFT-005, WIRE-004, WIRE-005 or API-003.
- **Commits.** On main, conventional commits, no attribution lines. Tracked files never cite `.superpowers/`. Run cargo only inside `./dev`. Stage only your own files.
- **Disk.** Stop when the podman VM has less than 10 GB free. Delete nothing yourself.

## Open Questions (provisional decisions)

- **Q1: The session byte.**
  - `0x06` routes to `Route::Session` → `kiyome_rpc::serve_session` with `SessionConfig { max_value: 16 MiB, max_session_bytes: 64 MiB, draining: Some(conn.draining), idle_timeout: Some(90 s), .. }`.
  - kiyome-rpc v0.8.1 writes no per-stream type byte; Nomad clients send `0x01` (`rpc.md` §2). ronin↔ronin works without it.
  - The code carries `shortcut: no per-stream type byte, add it when kiyome-rpc supports Nomad's 0x01 (Phase 2 clients)`.
- **Q2: Methods.** Bodies are msgpack via `kiyome_codec`:
  - `Ronin.Http`: `HttpRequest { method: String, path_and_query: String, headers: Vec<(String, String)>, body: Vec<u8> }` → `HttpResponse { status: u16, headers: Vec<(String, String)>, body: Vec<u8> }`.
  - `Ronin.Elect`: `()` → `()`. The receiver calls `raft.trigger().elect()`.
  - Unknown methods answer `ErrorReply` `unknown method <name>`.
- **Q3: What forwards.** On a server that is not the leader, the middleware forwards a request when all of these hold:
  - it is under `/v1/`;
  - it is not a stale read, meaning `stale` is absent or Go-false;
  - it is not one of `/v1/agent/*`, `/v1/status/*`, `/v1/event/stream`, `/v1/operator/snapshot`, `/v1/metrics` or `/v1/regions`, which are answered locally;
  - a leader is known.
  
  Further rules:
  - With no leader known, the existing `No cluster leader` 500 applies.
  - Forwarded requests carry the header `X-Ronin-Forwarded: 1`. A server that receives one never forwards it again; if it is not the leader, it answers locally (500 `No cluster leader` for writes).
  - Headers forwarded: all except `Host`, `Connection` and `Accept-Encoding`. The local response middleware compresses as usual.
  - A forwarded body or response over 16 MiB answers 500 `forwarded request exceeds 16 MiB`.
  - The code carries `shortcut: forwarding is bounded by one RPC value, stream large bodies when snapshots forward (R2c)`.
- **Q4: Forwarding timeouts.** `PoolConfig::call_timeout` is the router's longest blocking wait plus 30 s; read the constant in `crates/ronin-http/src/blocking.rs`. A timeout answers 500 `forwarding to the leader timed out`.
- **Q5: Peer view.** `RaftCluster` takes `Arc<dyn Membership>`.
  - For each Raft member, it uses the gossip member whose `raft_id(Uuid::parse(tags["id"]))` equals the node: `ID` is the tag's UUID and `Node` is the member name.
  - Without a match it falls back to today's view: the decimal Raft ID, with the address as the node name.
  - `remove-peer` and `transfer-leadership` accept the UUID and also the decimal fallback ID.
  - `commit_index` comes from openraft's committed log ID (`with_raft_state`), which removes the `raft.rs:111` shortcut.
- **Q6: remove-peer.**
  - A voter is removed with `change_membership(RemoveVoters({id}), false)`; a learner with `RemoveNodes({id})`.
  - Success answers 200 with an empty body, as recorded.
  - The recorded 400 and 500 texts stay. `need at least one voter in configuration: {[]}` applies when the removal would leave no voter.
  - Removing the leader itself is allowed; openraft hands over.
  - The leader keeps a removed ID out of reconcile for 60 s. The recording kept the removed server out for at least 30 s.
  - The code carries `shortcut: 60 s hold-back is provisional, align with Nomad's reconcile interval once recorded`.
- **Q7: transfer-leadership.**
  - The target must be a voter; otherwise the route answers 500 `server <id> is not a voter` (provisional).
  - The leader calls `Ronin.Elect` on the target's RPC address, then waits up to 10 s for `metrics.current_leader == target`.
  - Success: `{Err: null, From, To, Noop: false}`, as recorded.
  - Timeout: 500 `leadership transfer to <id> timed out` (provisional).
  - To itself: the existing `Noop: true`.
- **Q8: Readdress.** `plan_reconcile` gains a `readdress` list: alive candidates whose ID is in the membership with a different `BasicNode` address, never `me`.
  - For a voter: `RemoveVoters` (retain = false), then `add_learner` with the new address. The existing promote step makes it a voter again.
  - For a learner: `RemoveNodes`, then `add_learner`.
  - It runs only while the removal keeps a voter majority. Otherwise it waits for the next tick.
- **Q9: Crash.** `Agent::crash(self)`, `#[doc(hidden)] pub`, test-only by convention.
  - It aborts the server tasks without `leave`, drops the pool without `leave`, and shuts Raft down.
  - Peers then see the member as `failed` after gossip's suspicion timeout.
- **Q10: Last contact.**
  - `RpcConnector` wraps each Raft stream and records `Instant::now()` per peer address when the first response byte arrives. The record is a shared `Contacts` map, keyed `addr → Instant`.
  - `LastContact` is the leader's time since that record. It is rendered as a Go duration string, for example `"12.5ms"`, through ronin's existing Go-duration formatter, and as `"0s"` for the leader itself.
  - The format of a non-zero value is unrecorded, so it is provisional.
- **Q11: Autopilot health** (provisional beyond the recorded single-server shape). A server is `Healthy` when all of these hold:
  - its gossip status is `alive`;
  - `LastContact < LastContactThreshold`;
  - its `LastTerm` equals the leader's term;
  - its `LastIndex` is within `MaxTrailingLogs` of the leader's last log index.
  
  Further values:
  - `StableSince` is when it last became healthy.
  - Top-level `Healthy` means every voter is healthy.
  - `FailureTolerance` is the number of healthy voters minus `(voters / 2 + 1)`, floored at 0.
- **Q12: Dead-server cleanup.** It runs with `CleanupDeadServers: true`, on the leader, in the cluster loop.
  - It removes voters whose gossip status is `failed` and that have been unhealthy for longer than `ServerStabilizationTime`, only while the remaining voters are at least `max(MinQuorum, 1)` and a majority of the current voters, the dead one included, is healthy. Raft's joint configuration must commit in the old voter set too, so of two voters a dead one stays. Several removals in one tick each count the voters the earlier ones left.
  - It removes learners that are `left` or `failed`, or that have not caught up for 5 minutes.
  - The code carries `shortcut: learner give-up after 5 min is provisional`.

## Review Focus

1. **Leadership moves while a write is forwarded.** The old leader must answer `No cluster leader` and never loop the request. A write is never applied twice by forwarding. Task 2 tests this with `a_forwarded_request_is_not_forwarded_again`.
2. **A forwarded response larger than the limit.** It must give a clear 500, not a hang. Task 2: `an_oversized_forwarded_response_is_refused`.
3. **`remove-peer` of the current leader.** A new leader must be elected, and the removed server must stay out during the hold-back. Task 3: `removing_the_leader_elects_another`.
4. **`transfer-leadership` to a learner or an unreachable server.** It must return an error and leave leadership unchanged. Task 3: `a_transfer_to_a_learner_is_refused` and `a_transfer_that_does_not_happen_times_out`.
5. **One of three servers crashes.** Writes must still commit. Autopilot must remove the dead server only when quorum stays safe, and must never go below `MinQuorum`. Task 4: `a_crashed_server_does_not_stop_writes`. Task 5: `autopilot_removes_a_dead_server_and_keeps_quorum` and `autopilot_respects_min_quorum`.

---

### Task 1: Peer view, commit index, R2a doc drift

**Files:**
- Modify:
  - `crates/ronin-http/src/raft.rs`: `RaftCluster` takes `Arc<dyn Membership>`; implement Q5;
  - `crates/ronin/src/agent.rs`, where it constructs `RaftCluster`;
  - `docs/protocol/gossip.md:~181`: the Reconcile (Q10) paragraph must match the code, which adds learners non-blocking, promotes them once caught up, and does not remove a voter alive under another name;
  - `crates/ronin/tests/cluster.rs:~522`: the stale `req` comment.
- Test: `crates/ronin-http/tests/raft.rs` and `crates/ronin/tests/cluster.rs`.

**Interfaces:**
- Produces: `RaftCluster::new(log: Arc<RaftLog>, membership: Arc<dyn Membership>, id: String, name: String, since: Timestamp)`. `ClusterStatus::servers()` gives every member its UUID and name where gossip knows it.

- [ ] **Step 1: Failing tests.**
  - `list_peers_shows_every_servers_uuid_and_name` (req: RFT-004): in three in-process servers, `/v1/operator/raft/configuration` lists three UUIDs equal to each agent's `/v1/agent/self` ID, with names `<node>.<region>`.
  - `a_server_gone_from_gossip_shows_its_raft_id`: a pure unit test with a static `Membership` that lacks the node. The row has the decimal ID and the address as its name.
  - `commit_index_is_the_committed_index`: `/v1/agent/self` `stats.raft.commit_index` is not below `applied_index` and equals the committed log ID.
- [ ] **Step 2: Implement** per Q5. Fix the two doc and comment drifts.
- [ ] **Step 3: Gates;** mutants on `--test-package ronin-http --test-package ronin`.
- [ ] **Step 4: Commit** `feat(raft): the operator view names every server by UUID and node`.

### Task 2: The RPC session and request forwarding

**Files:**
- Modify:
  - `crates/ronin-rpc/src/lib.rs`: `SESSION_BYTE = 0x06`, `Route::Session`, the table entry, and the `HttpRequest` / `HttpResponse` structs with `METHOD_HTTP = "Ronin.Http"` and `METHOD_ELECT = "Ronin.Elect"`;
  - `crates/ronin-server/src/raft/listener.rs`: serve `Route::Session` with a `Router` passed in;
  - `crates/ronin-http/src/lib.rs`: the `Forwarder` trait and the forwarding middleware per Q3;
  - `crates/ronin/src/agent.rs`: the `Router` implementation, which hands `Ronin.Http` to the local axum router with `tower::ServiceExt::oneshot` and spawns it (cancel-safety), plus the `Forwarder` implementation on a `kiyome_rpc::Pool<TokioNet>`.
  - `docs/protocol/rpc.md` §1–2: `0x06` serves ronin's session with ronin-internal methods, and the stream-type byte gap.
  - `docs/protocol/http-api.md`: one line on forwarding.
- Test: `crates/ronin/tests/cluster.rs` and the unit tests of the middleware in `crates/ronin-http/tests/`.

**Interfaces:**
- Produces:
  - `pub trait Forwarder: Send + Sync { fn leader(&self) -> Option<String>; fn forward(&self, req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>>; }` in `ronin_http`. `Api` gains `forwarder: Option<Arc<dyn Forwarder>>`; `None` means dev and tests.
  - `ronin_server::raft::serve_rpc(listener, raft, router: impl kiyome_rpc::Router, stop)`, which replaces `serve_raft` as the agent's entry point. `serve_raft` remains for the R1/R2a tests.
  - A pooled RPC client with `call(addr, METHOD_ELECT, ..)`, used by Task 3.

- [ ] **Step 1: Failing tests** (req: WIRE-004):
  - `a_write_on_a_follower_reaches_the_leader`: register a job through a follower's HTTP API. It answers 200 with the leader's index, and every server has the job.
  - `a_consistent_read_on_a_follower_is_answered_by_the_leader`: a job registered on the leader is readable on a follower at once, and the response carries the leader's index.
  - `a_stale_read_is_answered_locally`: with `?stale`, the follower's local state answers, with no RPC; use a counting `Forwarder` in a unit test.
  - `a_forwarded_request_is_not_forwarded_again`: a request carrying `X-Ronin-Forwarded: 1` sent to a follower answers 500 `No cluster leader` for a write.
  - `an_oversized_forwarded_response_is_refused`, using a unit `Forwarder` that returns more than 16 MiB, or the router limit.
  - `agent_routes_are_never_forwarded`: `/v1/agent/self` on a follower shows the follower's own ID.
  - `an_unknown_rpc_method_is_refused`.
- [ ] **Step 2: Implement** per Q1–Q4.
- [ ] **Step 3: Gates,** the 5× cluster run, and mutants.
- [ ] **Step 4: Commit** `feat(rpc): forward requests to the leader over the RPC session`.

### Task 3: remove-peer and transfer-leadership

**Files:**
- Modify:
  - `crates/ronin-http/src/raft.rs`: replace `NEEDS_RAFT` with real calls through a new `ClusterControl` trait;
  - `crates/ronin/src/agent.rs` and `crates/ronin/src/cluster.rs`: implement `ClusterControl` and the remove hold-back;
  - the `Ronin.Elect` handler in the agent's `Router`;
  - `docs/protocol/http-api.md` rows, marking the provisional texts.
- Test: `crates/ronin/tests/cluster.rs` and `crates/ronin-http/tests/raft.rs`.

**Interfaces:**
- Produces: `pub trait ClusterControl: Send + Sync { fn remove(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>>; fn transfer(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>>; }` in `ronin_http`. `Api` gains `control: Option<Arc<dyn ClusterControl>>`; `None` keeps today's `NEEDS_RAFT` answer.

- [ ] **Step 1: Failing tests** (req: RFT-004):
  - `remove_peer_takes_a_follower_out` (200, empty body; the configuration lists two; the server stays out for 30 s although it is alive in gossip);
  - `removing_the_leader_elects_another`;
  - `removing_the_last_voter_is_refused` (the recorded text);
  - `transfer_leadership_moves_the_leader` (200, `Noop: false`, `From` is the old leader, `To` the target, and within 10 s `/v1/status/leader` is the target's RPC address on all servers);
  - `a_transfer_to_a_learner_is_refused`;
  - `a_transfer_that_does_not_happen_times_out` (a target whose `Ronin.Elect` cannot complete, through a test `Router` that drops it, gives the Q7 timeout text, and leadership is unchanged).
- [ ] **Step 2: Implement** per Q6 and Q7.
- [ ] **Step 3: Gates,** the 5× cluster run, and mutants.
- [ ] **Step 4: Commit** `feat(raft): remove-peer and transfer-leadership on a real cluster`.

### Task 4: Crash, rejoin and readdress

**Files:**
- Modify:
  - `crates/ronin/src/agent.rs`: `Agent::crash`;
  - `crates/ronin/src/cluster.rs`: `plan_reconcile` gains `readdress` per Q8;
  - `docs/protocol/gossip.md`: one line on readdressing.
- Test: `crates/ronin/tests/cluster.rs`.

**Interfaces:**
- Produces:
  - `#[doc(hidden)] pub async fn crash(self)` on `Agent`;
  - `Reconcile { add, promote, remove, readdress: Vec<(u64, BasicNode)> }`.

- [ ] **Step 1: Failing tests.**
  - Pure: `a_moved_candidate_is_readdressed`; `readdress_never_touches_me`; `readdress_waits_without_a_majority`.
  - Integration (req: RFT-004):
    - `a_crashed_server_does_not_stop_writes`: crash one of three, and a write on the leader still commits within 5 s;
    - `a_crashed_server_rejoins_on_the_same_address`;
    - `a_crashed_server_back_on_a_new_port_is_readdressed`: within 15 s the leader's configuration shows the new address, and a write reaches it.
- [ ] **Step 2: Implement** per Q8 and Q9. Remove the restart tests' reuse of released ports where readdress makes it unnecessary (R2a Task 4 M6).
- [ ] **Step 3: Gates,** the 5× cluster run, and mutants.
- [ ] **Step 4: Commit** `feat(cluster): survive a crash and readdress a server that moved`.

### Task 5: Autopilot health and dead-server cleanup

**Files:**
- Modify:
  - `crates/ronin-rpc/src/lib.rs`: `Contacts`, a cloneable map, recorded by `RpcConnector`'s stream wrapper;
  - `crates/ronin-http/src/autopilot.rs`: health per Q10 and Q11, through `ClusterStatus` or a new `Health` view;
  - `crates/ronin/src/cluster.rs`: cleanup per Q12, reading the stored autopilot configuration;
  - `docs/protocol/http-api.md` autopilot rows, marking the provisional values.
- Test: `crates/ronin-rpc` unit tests, `crates/ronin-http/tests/autopilot.rs` and `crates/ronin/tests/cluster.rs`.

**Interfaces:**
- Produces:
  - `pub struct Contacts`, with `record(&self, addr: &str)` and `since(&self, addr: &str) -> Option<Duration>`;
  - `RpcConnector::with_contacts(Contacts)`.

- [ ] **Step 1: Failing tests** (req: RFT-005):
  - `a_raft_response_records_contact`: in the unit test, a serve/dial pair on loopback, and `since(addr)` is small after one Raft request.
  - `health_reports_every_server`: three healthy servers, `FailureTolerance` 1, `LastContact` below the threshold.
  - `a_crashed_server_turns_unhealthy`: crash one; within 20 s its row has `Healthy: false`, `SerfStatus: "failed"`, top-level `Healthy: false` and `FailureTolerance` 0.
  - `autopilot_removes_a_dead_server_and_keeps_quorum`: with `ServerStabilizationTime` lowered through the autopilot configuration PUT, the crashed server leaves the configuration and two voters remain.
  - `autopilot_respects_min_quorum`: with `MinQuorum: 3`, the crashed server stays.
  - `cleanup_off_keeps_dead_servers`: with `CleanupDeadServers: false`, it stays.
  - Pure tests for the cleanup decision function, including the learner give-up.
- [ ] **Step 2: Implement** per Q10–Q12.
- [ ] **Step 3: Gates,** the 5× cluster run, and mutants. Update this plan's Status line to done, with the R2c list.
- [ ] **Step 4: Commit** `feat(autopilot): server health from Raft contact and dead-server cleanup`.
