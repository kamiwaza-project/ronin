# Raft cluster (R2a: servers form and replicate) Implementation Plan

**Status:** done 2026-12-22 (Tasks 1–5). It follows Raft log R1 (`2026-12-21-raft-log.md`) and server gossip G1 (`2026-12-22-server-gossip.md`). R2b, a later plan, inherits:
- leader forwarding (WIRE-004, the `0x06` msgpack session);
- the peer view: peer ID ↔ server UUID in the operator routes;
- real `remove-peer` and `transfer-leadership`;
- autopilot: health, dead-server cleanup, and cleanup of learners that never became reachable voters;
- multi-server restore;
- `-config` with the `advertise {}` block, and the default-interface advertise address;
- readdressing a server whose address changed after a crash;
- a crash-quorum test (a majority killed, not stopped, then restarted);
- R1's parked items.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `ronin agent -server -data-dir=<d> -bootstrap-expect=3 -retry-join=<serf addr>` on three servers forms one Raft group over RPC port 4647. A write on the leader is applied on every server. A restarted server keeps its state and identity.

**Architecture:**
- **Raft travels over kiyome-rpc.** The RPC listener on 4647 is `kiyome_rpc::serve` with a `DispatchTable` that routes one ronin-internal preamble byte, `RAFT_BYTE`, to `kiyome_raft::network::serve`. The client side is a `Connector` that `dial`s with that byte. `RaftLog::open` uses it instead of the plain `TcpConnector`, so tests and agents share one path.
- **Servers discover each other through the G1 gossip pool.** A server counts as a Raft candidate when all of these hold:
  - it is in our region;
  - it carries the ronin marker tag;
  - it is `alive` in `ServerPool::servers()`.
  
  `bootstrap_expect` waits for that many candidates. Then the candidate with the lowest Raft ID initializes the group with all of them.
- **The leader reconciles.** It adds new candidates as voters and removes members that `left`. It never adds a Nomad server, because a Nomad server lacks the marker (ADR-0017, WIRE-005).
- **Identity lives in the data dir.** The agent UUID is in `<data_dir>/server/node-id`, the path the reference containers use. The Raft ID is derived from that UUID, so every peer can compute it from the gossiped `id` tag.
- **The restore path gets absolute caps before any non-loopback RPC bind.** These cover a peer snapshot and a decode budget across the whole `state.bin`.

**Tech Stack:**
- Rust 1.99 (edition 2024).
- kiyome-crates **v0.7.0**:
  - `kiyome-rpc`, new for ronin; it brings in `yamux`;
  - `kiyome-raft`: `StreamNetworkFactory`, `Connector`, `network::serve`;
  - `kiyome-codec`: `Budget`, `from_slice_partial_budget`;
  - `kiyome-gossip`, through `ronin-gossip`.
- `tokio`, `tokio-util` (`CancellationToken`).
- `uuid`, already a workspace dependency.

**Spec:**
- `docs/spec/05-server.md` RFT-002, RFT-003, RFT-004 and RFT-006.
- `docs/spec/04-compatibility.md` WIRE-005 and WIRE-008.
- `docs/spec/03-architecture.md`: the 4646/4647/4648 ports and config keys; leadership-scoped subsystems; `data_dir/server/…` persistence.
- `docs/adr/0017-internal-raft-log.md`, plus D-03 in `docs/spec/README.md`.
- `docs/protocol/rpc.md` §1–2 and `docs/protocol/gossip.md` §6.
- Public `nomad agent` docs (developer.hashicorp.com, read 2026-12-22):
  - `-server`, `-data-dir`, `-bootstrap-expect`, `-retry-join`, `-retry-interval` and `-retry-max` are CLI flags.
  - `retry-join` is a CLI flag for servers only.
  - There is **no** `-advertise` flag; advertise comes only from the config file's `advertise {}` block.
  - Advertise defaults to the bind address. With `0.0.0.0` it is "the IP address of the default private network interface".

## Global Constraints

- **Clean room (02 §2).** Never read HashiCorp Nomad or Consul source: BUSL code after v1.6.5, GitHub main, the Go SDK, or pages that quote them.
  - The Raft byte, the marker tag and the Raft log are ronin's own (ADR-0017). Do not model them on Nomad's.
  - Facts come from:
    - `docs/`;
    - recordings;
    - the public docs pages;
    - black-box probes of the 2.0.7 reference.
  - kiyome-crates and openraft may be read.
- **Production network (binding, after the 2026-12-21 incident).**
  - Rust tests bind `127.0.0.1:0` only and dial only loopback.
  - Any run with a real Nomad (Task 5) goes through the existing `devenv/scripts/gossip-interop.sh` isolation:
    - internal podman network;
    - no DNS search domains;
    - IP joins only;
    - a fresh gossip key;
    - `egress_start` with the probe and inspection passing;
    - `down_all` on every exit.
  - Never touch anything on the user's network.
- **No mixed Raft groups (D-03, ADR-0017, WIRE-005).**
  - A server without the ronin marker tag is never added to or bootstrapped into a ronin Raft group.
  - A peer that opens 4647 with any other preamble byte is refused by the dispatch table.
- **RFT-001.** openraft is reached only through `kiyome_raft::openraft`, and kiyome-rpc only through the `kiyome-rpc` crate. Add no direct `openraft`, `redb`, `postcard` or `yamux` dependency.
- **Ports.** The defaults are 4646, 4647 and 4648. `Ports::ephemeral()` is all zeros. An ephemeral RPC port is gossiped as the actually bound port (`port` tag).
- **Privacy.** The repo is public. No internal hostnames, IPs or personal details go into tracked files. Before each push, the privacy grep over `git log -p origin/main..HEAD` (its pattern is kept outside the repo) must print nothing.
- **Gates before each commit:**
  - fmt, clippy `-D warnings`, `./dev test`, layers, machete, typos, trace, deny, `structs-gen --check`, `exemptions --check`;
  - schema-check whenever a scenario gains a step; map each new sample in `docs/protocol/schema/samples.toml`;
  - `UPDATE_BASELINE=1 ./dev cov`, committing the baseline. The drop stays at most 0.1 pp per crate over the whole plan. `ronin-rpc` gets its first baseline row;
  - `./dev compat-api` and `./dev compat-cli`;
  - for new logic, mutants with `-j 1`, `CARGO_TARGET_DIR` unset, `RONIN_REVISION` set to a full 40-character hash, and `--test-package` for every crate whose tests cover the code.
- **Traceability.** Tests carry `// req: <ID>`: RFT-002, RFT-004, WIRE-005, WIRE-008, or SNAP-001 for the restore caps.
- **Commits.** On main, conventional commits, no attribution lines. Tracked files never cite `.superpowers/`. Run cargo only inside `./dev`, never on the host.
- **Disk.** Stop when the podman VM has less than 10 GB free.

## Open Questions (provisional decisions)

- **Q1: Raft preamble byte.** `RAFT_BYTE = 0x52` (ASCII `R`), in `ronin-rpc`.
  - It is ronin-internal (WIRE-005) and must not be `0x06`, which `rpc.md` observed for Nomad's multiplexed connections.
  - Go Nomad does not speak this byte, so a ronin dial to a Go server fails. ronin's dispatch table refuses every byte it does not list, which also turns away Go's Raft dial.
  - R2a lists only `RAFT_BYTE`. The `0x06` session arrives with forwarding in R2b.
- **Q2: Raft node ID.** It is `u64::from_be_bytes` of the first 8 bytes of the agent UUID: `raft_id(uuid: &Uuid) -> u64` in `ronin-gossip`. Every server computes a peer's ID from its gossiped `id` tag.
  - The dev agent keeps its pinned node `1`: it is single-server and runs in a temp dir.
  - A collision of 64 bits among one region's servers is ignored.
- **Q3: Marker tag.** Name: `ronin`. Value: the Raft log format version, `1`. Only ronin servers write it.
  - `ServerTags` gains `ronin: Option<u32>`, and `parse` keeps accepting members without it, so Nomad servers still merge (G1).
  - Task 5 re-runs the interop script to check that Nomad 2.0.7 still merges a member with the extra tag.
  - This replaces G1 Q6's "`build` tag ronin wrote", which cannot work: both products gossip `build=2.0.7`.
- **Q4: Agent modes.**
  - `-dev` keeps today's path.
  - `-server` without `-dev` is the new server mode, and requires `-data-dir`. Without it the start fails with `-server needs -data-dir`.
  - Neither flag fails with `only -dev or -server agents are supported yet`, which replaces `ERR_NOT_DEV`.
  - `-config` stays refused, and so does a client.
- **Q5: Flags.**
  - `-data-dir=<path>`.
  - `-bootstrap-expect=<n>`: `u32`, default `0`, which means "wait to be added".
  - `-retry-join=<addr>`: repeatable; each value is a gossip address, `host:port` or a bare IP that gets `:4648`.
  - `-retry-interval=<duration>`: Go duration syntax, default `30s`, as recorded `Client.ServerJoin.RetryInterval`.
  - `-retry-max=<n>`: default `0`, which means unlimited.
  
  Each is parsed through the existing Go-style flag layer (`flags::value_flags`). No `-advertise` flag; see Q6. No `-join`.
- **Q6: Advertise.** In server mode the advertise IP is the `-bind` IP.
  - `-bind=0.0.0.0`, `::`, or no `-bind`, which defaults to `0.0.0.0` in server mode, fails the start with `bind address <ip> needs an advertise address; set -bind to a specific IP`.
  - The code carries `shortcut: no default-interface advertise selection, add it with -config's advertise {} block (R2b)`.
- **Q7: Data dir layout.** All under `<data_dir>/server/`:
  - `node-id`: the agent UUID, created on the first start and read afterwards; a malformed file fails the start;
  - `raft.db`: R1;
  - `snapshots/`: R1.
  
  There is still no Serf snapshot or keyring file: `-retry-join` brings a restarted server back. A second agent on the same data dir fails the start, through redb's file lock, with an error naming the path.
- **Q8: Server tags in server mode.**
  - `expect` is the `-bootstrap-expect` value.
  - `bootstrap` is true only when `-bootstrap-expect=1`.
  - `rpc_addr` is the advertise IP, and `port` is the bound RPC port.
  - `ronin=1`.
- **Q9: Bootstrap rule.**
  - It applies only while `!raft.is_initialized()` and `bootstrap_expect > 0`. A restart with existing state never bootstraps again.
  - Every second the agent counts the candidates, including itself. A candidate is in our region, carries `ronin`, and is `alive`.
  - Once the count is at least `bootstrap_expect`, the server with the lowest Raft ID among the candidates calls `raft.initialize` with all of them. Each becomes a `BasicNode` with address `<rpc_addr>:<port>`. All other servers wait.
  - `-bootstrap-expect=1` initializes itself at start, as the dev agent does.
- **Q10: Reconcile.** It runs only on the leader, once a second.
  - The leader adds every candidate missing from the Raft membership as a learner (`add_learner(id, node, blocking=true)`), then makes it a voter (`change_membership`).
  - It removes a member whose gossip status is `left`, unless that member is the leader itself.
  - A `failed` member stays until R2b's autopilot.
  - A same-region server without `ronin` gets one stderr line per member name: `not adding <name> to Raft: it is not a ronin server (ADR-0017)`.
  - The code carries `shortcut: polls servers() each second, switch to the gossip event stream if the leader's load matters`.
- **Q11: Writes on followers.** They answer whatever `RaftLog` returns today for a non-leader. Forwarding is R2b. Tests write through the leader's HTTP API, which they find by matching `/v1/status/leader` against the agents' RPC addresses.
- **Q12: Leadership-scoped work.**
  - Scheduler workers and the leader subsystems run only while this server leads (spec 03 §3).
  - The dev agent's `leading: true` becomes the leadership watch that R1's `follow_leadership` already provides.
  - Task 4 checks that a follower runs no workers.
- **Q13: Restore caps (SNAP-001 hardening, before any non-loopback RPC bind).**
  - **Decode budget.** `StateStore::decode_snapshot` charges one `kiyome_codec::Budget` of `MAX_RESTORE_ELEMENTS` across every record of `state.bin`, through `from_slice_partial_budget`.
    - The value is calibrated in Task 1: measure the units of the largest archive in `fixtures/` and of a ronin save of 10 000 jobs with 3 allocations each, then take 10× the larger figure, rounded up to a power of two.
    - Exceeding it fails with `snapshot exceeds <n> decoded elements`.
  - **Peer install.** `Machine::install` uses `deps.limits` (`read_archive_with_limits`), not the default limits.
  - **Receive buffer.** `begin_receiving_snapshot`'s buffer refuses to grow past `limits` total. Exceeding it fails the install with `snapshot from leader exceeds <n> bytes`.

## Review Focus

1. **Restart with existing state.** A server restarted with `-bootstrap-expect=3` must rejoin its old group and must not initialize a new one. Task 4 tests this with `a_restarted_server_rejoins_without_bootstrapping`.
2. **One server down.** With one of three servers stopped, writes on the leader must still commit, and the stopped server must catch up after a restart. Task 4: `two_of_three_servers_keep_committing`.
3. **A Nomad server in our region.** It must never enter the Raft membership, and the operator must get the warning line. Task 4: `a_same_region_server_without_the_marker_is_not_added`, using a raw `ServerPool` member whose tags lack `ronin`.
4. **A data dir in use.** A second agent on the same `-data-dir` must fail the start with the path named, without touching the first agent's files. Task 3: `a_second_agent_on_the_same_data_dir_fails`.
5. **An oversized snapshot from a peer or a restore.** It must be refused with the cap's error, without unbounded memory. Task 1 has two tests: `a_restore_over_the_element_budget_is_refused` and `a_peer_snapshot_over_the_limits_is_refused`.

---

### Task 1: Absolute restore caps

**Files:**
- Modify: `crates/ronin-state/src/store.rs` (`decode_snapshot`) and `crates/ronin-state/src/snapshot.rs` (`Records`: thread a `&mut Budget`).
- Modify: `crates/ronin-server/src/raft/machine.rs` (`install`: use `deps.limits`; bound the buffer from `begin_receiving_snapshot`).
- Modify: `docs/protocol/http-api.md` (the restore-limits paragraph) and `docs/protocol/snapshot.md` (one line on the element cap).
- Test: `crates/ronin-state/tests/`, next to the existing snapshot decode tests, and `crates/ronin-server/tests/raft_log.rs`.

**Interfaces:**
- Produces:
  - `pub const MAX_RESTORE_ELEMENTS: u64` in `ronin_state`;
  - `StateStore::decode_snapshot_with_budget(state_bin: &[u8], elements: u64) -> Result<Decoded, SnapshotError>`, where `decode_snapshot` calls it with `MAX_RESTORE_ELEMENTS`;
  - `SnapshotError::Budget { limit: u64 }`, displayed as `snapshot exceeds <limit> decoded elements`.

- [ ] **Step 1: Calibrate.** Write a throwaway measurement as an `#[ignore]` test named `measure_restore_elements`. It prints the units used for:
  - the largest archive in `fixtures/`;
  - a state of 10 000 jobs with 3 allocations each, saved by `ronin_server::snapshot::save`.
  
  Pick `MAX_RESTORE_ELEMENTS` per Q13 and record both measurements and the result in the constant's doc comment.
- [ ] **Step 2: Failing tests.**
  - `a_restore_over_the_element_budget_is_refused`: `decode_snapshot_with_budget(bin, 10)` on a fixture archive fails with `SnapshotError::Budget { limit: 10 }`.
  - `the_fixture_corpus_decodes_within_the_budget`: every fixture archive decodes with `MAX_RESTORE_ELEMENTS`.
  - `a_peer_snapshot_over_the_limits_is_refused`, in `raft_log.rs`: a three-server group with `Limits { state_bin: <small> , .. }` on one follower. Force a snapshot install to that follower with a lagging-follower setup like the R1 learner test. The follower halts, or its install fails, with the limit's error, and the other two keep committing.
- [ ] **Step 3: Implement** per Q13. A failed `from_slice_partial_budget` call keeps its charge, so the decode loop does not retry within a record.
- [ ] **Step 4: Run** the tests, then the gates. Run mutants on `--test-package ronin-state --test-package ronin-server`.
- [ ] **Step 5: Commit** `feat(snapshot): absolute caps on restore and peer snapshot installs`.

### Task 2: kiyome v0.7.0, the Raft byte and the RPC listener

**Files:**
- Modify: `Cargo.toml` (ten `tag = "v0.6.1"` lines become `v0.7.0`; add `kiyome-rpc` to `[workspace.dependencies]`), `Cargo.lock`, and `deny.toml` only if a new licence or a duplicate needs an entry.
- Modify: `crates/ronin-rpc/Cargo.toml` and `crates/ronin-rpc/src/lib.rs` (first code).
- Modify: `crates/ronin-server/src/raft/log.rs`, so that `open` uses `RpcConnector`, and add `crates/ronin-server/src/raft/listener.rs`.
- Modify: `crates/ronin-server/tests/raft_log.rs`, so that `listen()` serves through `serve_raft` instead of a bare `network::serve`.
- Modify: `docs/protocol/rpc.md` §1. Add one line: `0x52` is ronin's Raft preamble byte, ronin-internal (WIRE-005, ADR-0017), and every other byte is refused.

**Interfaces:**
- Produces, in `ronin_rpc`:
  - `pub const RAFT_BYTE: u8 = 0x52`;
  - `#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub enum Route { Raft }`;
  - `pub fn dispatch_table() -> kiyome_rpc::DispatchTable<Route>`;
  - `#[derive(Clone)] pub struct RpcConnector { timeout: Duration }`, implementing `kiyome_raft::network::Connector<Stream = kiyome_rpc::BoxIo>` via `kiyome_rpc::dial(&TokioNet, addr, &Preamble { tls: None, byte: RAFT_BYTE }, timeout)`;
  - `RpcConnector::default()`, whose timeout is 5 s.
- Produces, in `ronin_server::raft`:
  - `pub fn serve_raft(listener: tokio::net::TcpListener, raft: Raft<TypeConfig>, stop: CancellationToken) -> JoinHandle<()>`.
  - It runs `kiyome_rpc::serve` with `dispatch_table()` and a `ListenerConfig` of `max_conns: Some(1024)`, `max_conns_per_ip: Some(256)` and `drain: 1 s`.
  - Its handler calls `kiyome_raft::network::serve(&raft, conn.io)` for `Route::Raft`.
  - One Raft RPC per connection, as kiyome-raft does.

- [ ] **Step 1: Bump** to v0.7.0. Copy `dev` byte-identically only if the tag changed it; the dossier says it did not, so check with `cmp`. Run `./dev test`; expected: green, since nothing else changes for ronin.
- [ ] **Step 2: Failing tests.**
  - `an_unknown_preamble_byte_is_refused` in `raft_log.rs` (req: WIRE-005): start `serve_raft` on `127.0.0.1:0`, connect, write `0x06` followed by a valid Raft vote frame, and expect EOF with no reply bytes.
  - `three_servers_apply_the_same_writes`, the R1 test, now passes over `serve_raft` and `RpcConnector` (req: RFT-002).
- [ ] **Step 3: Implement** the interfaces above. `RaftLog::open` always uses `StreamNetworkFactory::new(RpcConnector::default())`; `RaftLogConfig` gains no field.
- [ ] **Step 4: Run** the gates, including deny for `yamux`. Add the `ronin-rpc` cov baseline row. Run mutants on `--test-package ronin-rpc --test-package ronin-server`.
- [ ] **Step 5: Commit** in two commits: `chore(deps): kiyome-crates v0.7.0`, then `feat(rpc): Raft over a ronin preamble byte on the RPC listener`.

### Task 3: Server-mode agent with a data dir

**Files:**
- Modify: `crates/ronin-cli/src/lib.rs` (`AgentArgs` with the Q5 flags; `Leaf::Agent` dispatch per Q4; the hand-written `Debug` destructures `Self`, which closes G1 Task 3 M6) and `crates/ronin-cli/src/flags.rs` (`value_flags`).
- Modify: `crates/ronin/src/agent.rs`:
  - rename `DevAgent` to `Agent` (tests follow);
  - `Ports { http, rpc, serf }`;
  - server mode;
  - the RPC listener on `<bind>:<rpc port>` via `serve_raft`;
  - node-id handling;
  - advertise per Q6;
  - tags per Q8.
- Modify: `crates/ronin-gossip/src/lib.rs` (`ServerTags::ronin`, `raft_id`).
- Test: `crates/ronin/tests/agent.rs` and `crates/ronin-cli/src/lib.rs` tests.

**Interfaces:**
- Consumes: `serve_raft`, `RpcConnector` (Task 2).
- Produces:
  - `pub fn raft_id(id: &uuid::Uuid) -> u64` and `ServerTags { …, ronin: Option<u32> }` in `ronin_gossip`, where `to_map` writes `ronin` when it is `Some`;
  - `pub struct Agent` with `Agent::start(args: &AgentArgs, ports: Ports, rng: Arc<dyn Rng>) -> anyhow::Result<Agent>`, plus `rpc_addr() -> SocketAddr`, `serf_addr()`, `http_addr` and `stop()`;
  - `pub fn read_or_create_node_id(dir: &Path) -> anyhow::Result<Uuid>` in `crates/ronin/src/agent.rs`.

- [ ] **Step 1: Failing tests.**
  - `a_single_server_keeps_its_state_across_a_restart`: start `-server -data-dir=<tmp> -bootstrap-expect=1 -bind=127.0.0.1` on ephemeral ports. Register a job, stop the agent, start it again on the same dir. The job reads back, and `/v1/agent/self` reports the same agent ID (req: RFT-003).
  - `a_second_agent_on_the_same_data_dir_fails`: the error names the data dir.
  - `server_mode_needs_a_data_dir` and `a_wildcard_bind_needs_an_advertise_address`, with the Q4 and Q6 texts.
  - `the_server_gossips_its_rpc_port_and_the_ronin_tag`: `/v1/agent/members` shows `port=<bound rpc port>`, `ronin=1` and `expect=1` (req: WIRE-008).
  - In the CLI: `-server -data-dir d -bootstrap-expect 3 -retry-join a -retry-join b -retry-interval 1s -retry-max 2` parses. `agent` with neither `-dev` nor `-server` prints the Q4 text.
  - `raft_id` of a fixed UUID equals its first 8 bytes read big-endian.
- [ ] **Step 2: Implement** per Q2, Q4–Q8. `-bootstrap-expect=1` initializes at start. Values above 1 are wired in Task 4, so until then they only gossip `expect`. Make `-retry-join` work now: join every address, retry every interval up to `retry-max` attempts, stop once a join succeeds, and print each failed attempt as one stderr line. Leave the stop order of G1 as it is, and stop the RPC listener before the Raft shutdown.
- [ ] **Step 3: Run** the gates, `./dev compat-api` and `./dev compat-cli`. The dev path must be unchanged. Run mutants on `--test-package ronin --test-package ronin-cli --test-package ronin-gossip`.
- [ ] **Step 4: Commit** `feat(agent): server mode with a data dir, the RPC listener and -retry-join`.

### Task 4: Bootstrap and reconcile through the gossip pool

**Files:**
- Create: `crates/ronin/src/cluster.rs`, which holds the bootstrap and reconcile loops, owned by the agent's supervisor.
- Modify: `crates/ronin/src/agent.rs`: start the loops in server mode, and make the workers follow leadership per Q12.
- Test: `crates/ronin/tests/cluster.rs`.

**Interfaces:**
- Consumes:
  - `ServerPool::servers() -> Vec<(SerfMember, ServerTags)>`;
  - `raft_id` and `ServerTags::ronin` (Task 3);
  - `RaftLog::raft()`.
- Produces:
  - `pub fn candidates(servers: &[(SerfMember, ServerTags)], region: &str) -> Vec<(u64, BasicNode)>`, which is pure and sorted by ID;
  - `pub fn bootstrapper(candidates: &[(u64, BasicNode)], me: u64, expect: u32) -> Option<BTreeMap<u64, BasicNode>>`, which is pure: `Some` only when `me` is the lowest ID and the count is at least `expect`;
  - `pub fn plan_reconcile(membership: &BTreeMap<u64, BasicNode>, candidates: &[(u64, BasicNode)], left: &[u64], me: u64) -> Reconcile { add: Vec<(u64, BasicNode)>, remove: Vec<u64> }`, which is pure;
  - `pub async fn run_cluster(…)`, the one-second loop that applies the three functions above.

- [ ] **Step 1: Failing unit tests** for the pure functions:
  - `candidates` drops other regions, servers without `ronin`, and members that are not `alive`;
  - `bootstrapper` returns `None` below `expect`, `None` for a non-lowest ID, and the full map for the lowest ID;
  - `plan_reconcile` adds missing candidates, removes `left` members, and never removes `me`.
- [ ] **Step 2: Failing integration tests** in `crates/ronin/tests/cluster.rs`. Each runs three in-process agents on `127.0.0.1` with ephemeral ports, `-bootstrap-expect=3`, and `-retry-join` set to the first agent's serf address with `-retry-interval=200ms`.
  - `three_servers_form_one_group` (req: RFT-004): within 15 s, every agent's `/v1/status/peers` lists the same three RPC addresses, and all three name one leader.
  - `a_write_on_the_leader_is_applied_everywhere`: register a job through the leader's HTTP API. Every agent's local state has it within 5 s, read through `/v1/job/<id>` on each agent, which reads local state.
  - `two_of_three_servers_keep_committing`.
  - `a_restarted_server_rejoins_without_bootstrapping`.
  - `a_same_region_server_without_the_marker_is_not_added` (req: WIRE-005).
  - `a_left_server_is_removed_from_raft`: stop one agent gracefully. Within 10 s the leader's `/v1/status/peers` lists two addresses.
  - `a_follower_runs_no_workers`.
- [ ] **Step 3: Implement** per Q9, Q10 and Q12. Membership changes go only through openraft's API. A failed `add_learner` or `change_membership` is retried on the next tick and logged once per peer.
- [ ] **Step 4: Run** the integration tests 5 times in a row (`for i in 1 2 3 4 5`). All must pass. Then run the gates. Run mutants on `--test-package ronin`.
- [ ] **Step 5: Commit** `feat(cluster): bootstrap_expect and reconcile through the server pool`.

### Task 5: Interop check of the marker tag, and docs

**Files:**
- Modify: `devenv/scripts/gossip-interop.sh`, only if the assertion needs it. ronin still runs `-dev` there with region `ronin-interop`; check that the ronin member's tags as Nomad lists them include `ronin=1`.
- Modify:
  - `docs/protocol/gossip.md` §6: the `ronin` tag row, and the reconcile rule that replaces G1 Q6;
  - `docs/protocol/cli.md`: a new `agent` flags section with the Q4–Q6 texts, marked provisional where unrecorded;
  - `docs/protocol/rpc.md`: Task 2's line, if Task 2 left it out;
  - `docs/spec/05-server.md`: none, unless a requirement's wording is now wrong;
  - this plan's Status line.

- [ ] **Step 1: Run** `devenv/scripts/gossip-interop.sh`. Expected: `gossip interop: PASS`, Nomad lists the ronin member `alive` with `ronin=1` in its tags, and nothing of the run is left afterwards (`podman ps -a`, `podman network ls`).
- [ ] **Step 2: Docs** as listed. Run the leak grep over the plan's range.
- [ ] **Step 3: Gates and commit** `docs(cluster): ronin marker tag, agent server flags, Raft byte`.
