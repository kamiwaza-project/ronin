# Server gossip (G1: the Nomad server Serf pool) Implementation Plan

**Status:** done 2026-12-22 (Tasks 1–4; ronin and a Nomad 2.0.7 server share one encrypted pool, `devenv/scripts/gossip-interop.sh`). Planned 2026-12-22. It comes before Raft R2. R2's `server_join` and `bootstrap_expect` find servers through this pool, as Nomad's do, so R2 needs no join protocol of its own that gossip would later replace.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every ronin agent runs a Nomad-compatible server Serf pool on the serf port. `/v1/agent/members`, `/v1/agent/join` and `/v1/agent/force-leave`, and the CLI's `server members`, `server join` and `server force-leave`, work on that pool. A ronin member and a Nomad 2.0.7 server see each other in one pool.

**Architecture:**
- **`ronin-gossip` gets its first code: `ServerPool`.** It is a thin product layer over `kiyome_gossip::Pool<TokioTransport>`, with no gossip protocol code of its own. It holds every Nomad value:
  - the server tag set and its parser `ServerTags`;
  - the member name `<node>.<region>`;
  - the protocol versions;
  - the timings and lowered limits;
  - the merge check that refuses non-servers;
  - the optional encryption key.
- **The dev agent runs the pool** on `<bind>:<serf port>` next to the HTTP API.
- **ronin-http depends on no gossip crate.** It gets a `Membership` trait, as it got `ClusterStatus` for Raft. The agent implements the trait on `ServerPool`.
- **R2 builds on this.** It reads `ServerPool::servers()` for `bootstrap_expect` and for reconciling members into Raft.

**Tech Stack:** Rust 1.99 (edition 2024), `kiyome-gossip` v0.6.0 (new dependency of `ronin-gossip`), `kiyome-core` (`Env`), `tokio`, `tokio-util` (`CancellationToken`, as kiyome-gossip takes it), `base64` (only if not already a workspace dependency: check first).

**Spec:**
- `docs/spec/04-compatibility.md` WIRE-003, WIRE-006 and WIRE-008.
- `docs/adr/0004-gossip.md`. This plan supersedes its "implement in-house in `ronin-gossip`" with "on kiyome-gossip (ADR-0016)"; Task 4 notes that in ADR-0004.
- `docs/protocol/gossip.md` §6 (server tags, merge filter) and §7 (open items).
- `docs/spec/03-architecture.md` (ports 4646/4647/4648).
- The public agent API docs (`/v1/agent/members`, `/v1/agent/join`, `/v1/agent/force-leave`) and CLI docs (`server members`, `server join`, `server force-leave`) on developer.hashicorp.com.

## Global Constraints

- **Clean room (02 §2).** Never read HashiCorp Nomad or Consul source under BUSL (post-v1.6.5, GitHub main, the Go SDK) or pages quoting them. Facts come from:
  - `docs/`, recordings and the public docs pages;
  - black-box probes of the 2.0.7 reference;
  - MPL-2.0 `hashicorp/serf` v0.11.0 and `hashicorp/memberlist` as listed in `gossip.md` §Sources.

  kiyome-crates is ours and may be read.
- **Production network (binding, after the 2026-12-21 incident).**
  - Every Nomad or ronin agent in a recording or interop run is on an internal podman network only, with no DNS search domains, IP joins only, and its own gossip key or region. The only relay is on loopback.
  - Start agents only through `egress_start` in `fixtures/cli/egress-probe-step.sh`, with the egress probe and inspection passing. Call `down_all` afterwards.
  - ronin joins that network through `./dev` with `NETWORK=` and `IP=` (kiyome v0.6.0).
  - Never query, join or change anything on the user's network.
  - Rust tests bind `127.0.0.1:0` only.
- **No mixed Raft groups (ADR-0017).** A ronin member never joins a Nomad pool under the Nomad servers' region, because Nomad would add it to its Raft. The interop run uses region `ronin-interop` for the ronin member.
- **Encryption.** If the pool binds a non-loopback address without `-encrypt`, the agent prints one warning line to stderr: `gossip on <addr> is not encrypted; set -encrypt`. Read the "Accepted risks" in kiyome-gossip's `lib.rs`.
- **Privacy.** The repo is public. No internal hostnames, IPs or personal details go into tracked files. Before each push, the privacy grep over `git log -p origin/main..HEAD` (its pattern is kept outside the repo) must print nothing.
- **Gates before each commit:**
  - fmt, clippy `-D warnings`, `./dev test`, layers, machete, typos, trace, deny, `structs-gen --check`, `exemptions --check`.
  - **schema-check, every time a scenario gains a step.** Map each new sample in `docs/protocol/schema/samples.toml`.
  - `UPDATE_BASELINE=1 ./dev cov`, committing the baseline. The drop stays at most 0.1 pp per crate over the whole plan. New crate code (`ronin-gossip`) gets its baseline row.
  - `./dev compat-api` and `./dev compat-cli` (offline replay).
  - New logic: mutants with `-j 1`, `CARGO_TARGET_DIR` unset, `RONIN_REVISION` set, and `--test-package` for every crate whose tests cover the code.
- **Traceability.** Tests carry `// req: <ID>` (WIRE-003, WIRE-006, WIRE-008).
- **Commits.** On main, conventional commits, no attribution lines. Tracked files never cite `.superpowers/`.
- **Disk.** Stop when the podman VM has less than 10 GB free.

## Open Questions (provisional decisions)

- **Q1: Timings.** Use memberlist's LAN profile, taken from unsu's `docs/protocol/gossip.md` §9.1 (MPL memberlist defaults; unsu docs are ours). Copy those values with their source line into ronin's `gossip.md` §1. Nomad's server profile is unknown (`gossip.md` §7). The values stay provisional until a black-box timing probe of the reference, which is not part of this plan.
- **Q2: Limits.** Set `Limits::push_pull_nodes = 4096` and `Limits::push_pulls = 16`, lowered as kiyome-gossip's accepted risks advise. Server pools hold servers only. Leave every other limit at its kiyome default.
- **Q3: Protocol versions.** `Vsn([1, 5, 2, 2, 5, 4])` (ProtocolMin, Max, Cur, DelegateMin, Max, Cur), from the recorded `members` (`fixtures/api/recorded/agent.json`).
- **Q4: Server tags.** Tags are written in this order; the map is a `BTreeMap`:
  - `role=nomad`, `region`, `dc`, `build` (`COMPAT_VERSION`, OQ-03), `revision`, `id` (the agent ID), `rpc_addr` (advertise IP), `port` (`4647`), `vsn=1`, `raft_vsn=3`, `expect`.
  - Plus `bootstrap=1` on the dev agent only.

  These are the values `/v1/agent/members` reports today (`crates/ronin-http/src/agent.rs` `member`).
- **Q5: Merge check.** A member is a server when `ServerTags::parse` accepts its tags:
  - `role == "nomad"`;
  - `region`, `dc`, `build`, `id` and `rpc_addr` are present;
  - `port` parses as `u16`, and `expect` parses as `u32`;
  - `vsn` and `raft_vsn` are present.

  `revision` and `bootstrap` are optional, as observed in `gossip.md` §6. A refused merge returns `member '<name>' is not a server`, the observed text.
- **Q6: One pool for all regions.** Members of other regions are accepted, as `gossip.md` §6 observed a single server pool. R2 reconciles only members of its own region into Raft, and only members that carry the ronin marker tag `ronin` (ADR-0017; raft cluster plan Q3, `gossip.md` §6). Superseded wording: "only members whose `build` tag ronin wrote" could not work, as both products gossip `build=2.0.7`.
- **Q7: No Serf snapshot or keyring file in G1.** The dev agent's data dir is a `TempDir`, and `data_dir` arrives with R2. `PoolConfig.snapshot_path` and `keyring_path` stay `None`.
- **Q8: `-encrypt`.** It takes base64 of a 16-, 24- or 32-byte key, standard alphabet with padding, as the public agent docs describe. Any other value fails agent start with `invalid -encrypt key: <reason>`. Keyring rotation and `/v1/agent/keyring` are not part of G1.
- **Q9: Ports.** The serf port defaults to `4648`. `DevAgent::start` takes `Ports { http, serf }` instead of `http_port`, where `Ports::default()` is `(4646, 4648)` and `Ports::ephemeral()` is `(0, 0)`. With port 0, the UDP socket binds first and TCP binds the same port, retrying as kiyome-gossip's tests do.
- **Q10: Member status strings.** Serf's `MemberStatus` maps to `alive`, `leaving`, `left` and `failed`, as `hashicorp/serf` v0.11.0 (MPL) names them. A status the mapping does not know maps to `none`.

## Review Focus

1. **Agent stop releases the port.** A stopped agent must leave the pool and free the serf port, so that an agent can start again on the same port at once. Tested in Task 2 by `the_agent_releases_its_gossip_port`.
2. **The serf port is taken.** Agent start must fail with an error naming the address, and must not hang or start half an agent. Tested in Task 2 by `a_taken_serf_port_fails_the_start`.
3. **Join to an unreachable address.** The route must answer with the recorded error shape within the pool's TCP timeout, and the member list must stay unchanged. Tested in Task 3 by `joining_nowhere_reports_the_error`.
4. **Two pools with different keys.** They must not merge, and the join must report an error. Tested in Task 1 by `pools_with_different_keys_do_not_merge`.
5. **A member leaves.** The other pool must report it `left`. Force-leave of an unknown node must return the recorded answer, which is 200 with an empty body, not an error (corrected after the Task 3 recording). Tested in Task 1 by `a_leaving_member_shows_left` and in Task 3 by `force_leave_of_an_unknown_node`.

---

### Task 1: `ServerPool` in `ronin-gossip`

**Files:**
- Modify: `crates/ronin-gossip/Cargo.toml` (kiyome-gossip, kiyome-core, tokio, tokio-util, thiserror, base64 or the workspace's existing one), root `Cargo.toml` (the `kiyome-gossip` workspace dependency at tag `v0.6.0`), `Cargo.lock`
- Modify: `crates/ronin-gossip/src/lib.rs` (replace the skeleton doc)
- Test: `crates/ronin-gossip/tests/pool.rs`

**Interfaces:**
- Produces:
  - `pub const SERF_PORT: u16 = 4648;`
  - `pub struct ServerTags { pub region: String, pub dc: String, pub build: String, pub revision: Option<String>, pub id: String, pub rpc_addr: IpAddr, pub port: u16, pub expect: u32, pub bootstrap: bool }` with `fn to_map(&self) -> BTreeMap<String, String>` and `fn parse(tags: &BTreeMap<String, String>) -> Option<Self>` (Q4, Q5).
  - `pub struct GossipConfig { pub name: String, pub bind: SocketAddr, pub advertise: Option<SocketAddr>, pub tags: ServerTags, pub key: Option<Vec<u8>> }`. `name` is already `<node>.<region>`, and `advertise` defaults to the bound address.
  - `pub fn parse_key(b64: &str) -> Result<Vec<u8>, GossipError>` (Q8).
  - `pub struct ServerPool` with:
    - `async fn start(cfg: GossipConfig, env: kiyome_core::Env, stop: CancellationToken) -> Result<(Self, kiyome_gossip::EventStream), GossipError>`;
    - `fn local_addr(&self) -> SocketAddr`;
    - `async fn join(&self, addrs: &[String]) -> Result<usize, GossipError>`;
    - `async fn leave(&self) -> Result<(), GossipError>`;
    - `async fn force_leave(&self, node: &str, prune: bool) -> Result<(), GossipError>`;
    - `fn members(&self) -> Vec<kiyome_gossip::SerfMember>`;
    - `fn servers(&self) -> Vec<(kiyome_gossip::SerfMember, ServerTags)>`;
    - `async fn shutdown(self)`.
  - `pub fn status_name(s: &kiyome_gossip::MemberStatus) -> &'static str` (Q10).
  - `#[non_exhaustive] pub enum GossipError` (thiserror). It wraps kiyome's `PoolError` and `JoinError`, plus `Bind { addr, source }` and `Key(String)`.

- [ ] **Step 1: Write the failing tests** in `crates/ronin-gossip/tests/pool.rs`. Each test builds pools on `127.0.0.1:0` with short test timings: kiyome's Timings, scaled down as kiyome-gossip's own tests do.
  - `server_tags_round_trip`: `ServerTags::parse(&t.to_map()) == Some(t)`. Removing any required key from the map gives `None`, and so does `port = "x"`.
  - `two_pools_join_and_see_each_others_tags`: B joins A's `local_addr()`. Within 5 s both `servers()` hold two entries, and A's view of B carries B's `ServerTags`.
  - `a_non_server_is_refused`: a raw `kiyome_gossip::Pool` with tags `{"role":"client"}` joins a `ServerPool`. The join returns an error containing `is not a server`, and the `ServerPool` lists one member.
  - `pools_with_different_keys_do_not_merge`: two pools with different 32-byte keys. The join errs, and each lists only itself.
  - `a_leaving_member_shows_left`: after B's `leave()`, A reports B with `status_name == "left"` within 5 s.
  - `parse_key_accepts_16_24_32_bytes_only`: base64 keys of 16, 24 and 32 bytes give `Ok`. 15 bytes and non-base64 input give `GossipError::Key`.
  - Each test carries `// req: WIRE-003` (tags, merge) or `// req: WIRE-006` (keys).
- [ ] **Step 2: Run** `./dev cargo test -p ronin-gossip`. Expected: FAIL to compile (no `ServerPool`).
- [ ] **Step 3: Implement** in `crates/ronin-gossip/src/lib.rs`.
  - `start` binds UDP, then TCP on the same port (Q9 retry loop for port 0).
  - It builds a `MemberlistConfig` with the Q1 timings, the Q3 `Vsn` and `Framing` (keyring from `key`), and Q2 limits.
  - It builds a `SerfConfig` with `tags.to_map()`, `name_conflict_resolution = true` and `ignore_old_events_on_join = true`.
  - `merge_check` refuses with `member '<name>' is not a server` (Q5).
  - `Bind` errors name the address.
- [ ] **Step 4: Run** the tests. Expected: PASS. Run each multi-pool test 20 times in a loop; expected: 20/20 each.
- [ ] **Step 5: Gates and commit.** `docs/protocol/gossip.md` §1 gets the Q1 timings with their source line, and §7 marks the items kiyome-gossip now covers, as unsu's v0.6.0 message lists them. Commit: `feat(gossip): the Nomad server Serf pool on kiyome-gossip`.

### Task 2: The agent runs the pool; `/v1/agent/members` lists it

**Files:**
- Modify: `crates/ronin/src/agent.rs` (start and stop the pool; `Ports`; `-encrypt`; the plaintext warning), `crates/ronin/Cargo.toml`
- Modify: `crates/ronin-cli/src/lib.rs` (`AgentArgs::encrypt: Option<String>`, the `-encrypt` flag)
- Modify: `crates/ronin-http/src/lib.rs` (`Membership` trait, `Api.membership`), `crates/ronin-http/src/agent.rs` (`members` from the trait)
- Modify: every caller of `DevAgent::start` (grep; tests in `crates/ronin/tests/`, the compat harness)
- Test: `crates/ronin/tests/agent.rs`, `crates/ronin-http` route tests

**Interfaces:**
- Consumes: Task 1's `ServerPool`, `ServerTags`, `GossipConfig`, `SERF_PORT`, `status_name`, `parse_key`.
- Produces:
  - In ronin-http:
    - `pub struct GossipMember { pub name: String, pub addr: IpAddr, pub port: u16, pub tags: BTreeMap<String, String>, pub status: String }`
    - `pub trait Membership: Send + Sync + Debug { fn members(&self) -> Vec<GossipMember>; fn join(&self, addrs: Vec<String>) -> BoxFuture<'static, Result<usize, String>>; fn force_leave(&self, node: String, prune: bool) -> BoxFuture<'static, Result<(), String>>; }`, with a `SelfOnly` implementation that reproduces today's single `member` entry, for `LocalLog`-based route tests.
  - In `ronin`:
    - `pub struct Ports { pub http: u16, pub serf: u16 }` with `Default` = `(4646, 4648)` and `fn ephemeral() -> Self` = `(0, 0)`.
    - `DevAgent::start(args, ports: Ports, rng)`.
    - `DevAgent::serf_addr(&self) -> SocketAddr`.
    - The agent's `Membership` implementation on `Arc<ServerPool>`.

- [ ] **Step 1: Write the failing tests:**
  - `the_agent_lists_itself_from_the_pool` (`crates/ronin/tests/agent.rs`): `GET /v1/agent/members` gives one member.
    - `Name == "<node>.<region>"`, `Port == serf_addr().port()` and `Status == "alive"`.
    - `Tags` equal the Q4 set with `bootstrap = "1"`.
    - The protocol fields are `1/5/2` and `2/5/4`.
    - `// req: WIRE-003, WIRE-008`.
  - `two_agents_see_each_other_after_a_join`: agent B calls `Membership::join` with A's serf address, or the Task 3 route if it lands first. Within 5 s both `/v1/agent/members` list two members.
  - `the_agent_releases_its_gossip_port`: start, stop, then start again on the same fixed serf port (taken from the first run's ephemeral port). The second start succeeds.
  - `a_taken_serf_port_fails_the_start`: hold a UDP socket on a port. `DevAgent::start` with that serf port returns `Err` whose text contains the address.
  - `an_invalid_encrypt_key_fails_the_start`: `-encrypt=abc` fails with `invalid -encrypt key`.
  - `the_plaintext_warning`: the warning text function, given a non-loopback bind and no key, returns the Global Constraints line. Given loopback or a key, it returns `None`. Test it as a pure function `plaintext_warning(bind: IpAddr, key: bool) -> Option<String>`; agent start prints its result.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
  - `DevAgent::start` starts the pool after the HTTP bind, on `(bind, ports.serf)`, with tags from `agent_info` (Q4).
  - `DevAgent::stop` calls `leave()` with a 1 s bound and then `shutdown()`, after the HTTP API and before the Raft log.
  - `main`/`run_agent` passes `Ports::default()`.
  - `/v1/agent/members` maps `GossipMember` to the existing JSON keys. `ServerDC`, `ServerName` and `ServerRegion` stay as they are.
- [ ] **Step 4: Run** the tests, `./dev test`, `./dev compat-api` (the `agent` scenario's `members` step must still match its recorded shape) and `./dev compat-cli`. Expected: PASS.
- [ ] **Step 5: Gates, mutants and commit:** `feat(agent): every agent runs the server gossip pool`.

### Task 3: `join` and `force-leave` over HTTP and the CLI; `server members`

**Files:**
- Modify: `crates/ronin-http/src/lib.rs` (routes), `crates/ronin-http/src/agent.rs` (`join`, `force_leave`)
- Create: `crates/ronin-cli/src/commands/server.rs` (`server members`, `server join`, `server force-leave`); modify `crates/ronin-cli/src/commands/mod.rs` and the command table in `crates/ronin-cli/src/lib.rs`
- Modify: `crates/ronin-api/src` (client calls for the three routes, following the existing agent calls)
- Modify: `fixtures/api/scenarios/agent.toml` (new steps), `fixtures/cli/scenarios/cli-cluster.toml` or a new `cli-server.toml`, `docs/protocol/schema/samples.toml`, `docs/protocol/http-api.md`, `docs/protocol/cli.md`
- Test: ronin-http route tests, `crates/ronin/tests/agent.rs`, compat recordings

**Interfaces:**
- Consumes: Task 2's `Membership`.
- Produces:
  - `PUT|POST /v1/agent/join?address=<addr>` (repeatable).
  - `PUT|POST /v1/agent/force-leave?node=<name>[&prune=true]`.
  - The CLI leaves `server members` (flags `-detailed`, `-verbose` and `-json` as recorded), `server join <addr>...` and `server force-leave [-prune] <node>`.

- [ ] **Step 1: Record.** Add API steps to `agent.toml`:
  - `join-nowhere`: `PUT /v1/agent/join?address=127.0.0.1:1`;
  - `force-leave-unknown`: `PUT /v1/agent/force-leave?node=nope`;
  - `force-leave-no-node`: `PUT /v1/agent/force-leave`;
  - `join-get`: `GET /v1/agent/join`, for its method error.

  Add CLI steps for `server members`, `server members -detailed`, `server join 127.0.0.1:1` and `server force-leave nope`. Record both against the isolated 2.0.7 reference with `fixtures/api/record.sh` and `fixtures/cli/record.sh` (Global Constraints: `egress_start`, probe, `down_all`, leak grep). Map every new sample in `samples.toml`. No hand-edited recordings.
- [ ] **Step 2: Write the failing tests:**
  - `joining_nowhere_reports_the_error`: the route's status and body shape equal the recording, and `/v1/agent/members` is unchanged afterwards.
  - `force_leave_of_an_unknown_node`: equals the recording.
  - `a_join_then_force_leave_with_prune_drops_the_member` (two agents, `crates/ronin/tests/agent.rs`): after B stops without leaving and A force-leaves it with `prune=true`, A lists one member within 10 s.
  - The CLI steps replay through `./dev compat-cli`.
  - `// req: WIRE-003`.
- [ ] **Step 3: Run** them. Expected: FAIL.
- [ ] **Step 4: Implement** the routes and the CLI commands. Output columns, the `Leader` column (match `rpc_addr:port` against `/v1/status/leader`, as the recording shows) and error texts follow the recordings exactly.
- [ ] **Step 5: Run** the tests, `./dev test`, `./dev compat-api` and `./dev compat-cli` (all pass), and schema-check. Then commit: `feat(agent): join, force-leave and server members over the gossip pool`.

### Task 4: Interop with Nomad 2.0.7, and the close-out

**Files:**
- Create: `devenv/scripts/gossip-interop.sh`
- Modify: `docs/protocol/gossip.md` (§7 status, an interop result line), `docs/adr/0004-gossip.md` (a "Superseded in part" note: implemented on kiyome-gossip, ADR-0016), `fixtures/README.md` (the isolation list names the new script and its output directory)
- Modify: this plan's Status line.

- [ ] **Step 1: Write `devenv/scripts/gossip-interop.sh`.**
  - It starts one Nomad 2.0.7 server (`-server -bootstrap-expect=1`, region `global`) through `egress_start` on an internal podman network, with a gossip key.
  - It starts the ronin agent in that network through `./dev` with `NETWORK=` and `IP=`, region `ronin-interop` (Global Constraints) and the same `-encrypt` key.
  - ronin joins Nomad's serf address with `ronin server join`.
  - It asserts:
    - `nomad server members` lists the ronin member as `alive`;
    - `ronin server members` lists the Nomad server as `alive`;
    - after `ronin` stops, `nomad server members` shows it `left`.

  On exit, including on an INT or TERM trap, it runs `down_all`. It prints `gossip interop: PASS` or `FAIL <reason>`. Output goes only to `target/gossip-interop/`.
- [ ] **Step 2: Run it.** Expected: `gossip interop: PASS`. Run the leak grep on any file it wrote that is tracked; expected: nothing.
- [ ] **Step 3: Docs.**
  - `gossip.md` gets one line: "ronin ↔ Nomad 2.0.7 server pool, encrypted, verified by `devenv/scripts/gossip-interop.sh`" with the date.
  - Mark the §7 items as done or still open.
  - Update ADR-0004's note and this plan's Status line.
- [ ] **Step 4: Gates and commit:** `test(gossip): ronin and Nomad 2.0.7 share a server pool`.
