# 05 — Server

## 1. Consensus (openraft)

| ID | Requirement |
|---|---|
| RFT-001 | Use `openraft` **0.9.x** (latest stable, 0.9.26 at time of writing). Moving to 0.10 when it goes GA requires an ADR plus the full chaos suite passing. |
| RFT-002 | `RaftNetwork` runs over `ronin-rpc` as a dedicated stream type (mTLS when TLS is enabled). AppendEntries batches are size-bounded. Snapshot transfer is streamed and chunked. |
| RFT-003 | `RaftLogStorage` uses `redb`. `RaftStateMachine` is `ronin-server`'s `raft::Machine`; `ronin-fsm` keeps only the snapshot archive. Snapshots use the Nomad-compatible format (SNAP-*). |
| RFT-004 | Membership: `bootstrap_expect`, `server_join` (with cloud auto-join providers), `operator raft remove-peer`, `transfer-leadership`, and non-voters are implemented on openraft's membership API. Joint consensus is internal. External APIs show Nomad's peer/suffrage view. |
| RFT-005 | Autopilot-equivalent: server health (last contact, last index, term), `cleanup_dead_servers`, `last_contact_threshold`, `max_trailing_logs`, `server_stabilization_time`, plus `/v1/operator/autopilot/{configuration,health}`. |
| RFT-006 | Raft protocol version and the `raft_logstore`/`raft_boltdb` settings are accepted and ignored with an info log. Raft details in `/v1/agent/self` report `ronin-redb`. |
| RFT-007 | Linearizability is verified with a Jepsen-style history checker (see [08 §6](08-testing.md)). |

## 2. FSM

- **FSM-1** One apply function per message type. The function is pure over `(StateWriteTxn, Msg) → Result<Response>`. The Raft log layout and the message type IDs are ronin-internal, stable and versioned (ADR-0017): Go and Rust servers never share a Raft group (D-03), so only snapshot records must match Nomad (FSM-3, SNAP-001).
- **FSM-2** Unknown message types with the "ignore-unknown" flag are skipped, as in Nomad. Otherwise apply fails loudly (halt and log, never silently diverge). Since the IDs are ronin-internal (ADR-0017), this serves rolling upgrades between ronin versions.
- **FSM-3** Snapshot persist/restore covers every table. A property test checks that `restore(persist(s)) == s` for random states.

## 3. Leader subsystems

| Subsystem | Responsibility | Key tests |
|---|---|---|
| Eval broker | Priority queues per scheduler type, ack/nack with delivery limit, delayed evals, `eval_gc`, blocked-eval tracking by class/quota-less capacity | ordering, at-least-once, nack timeouts (fake clock) |
| Blocked evals | Unblock on node update/capacity change, dedupe per job | property: no lost unblock |
| Scheduler workers | `num_schedulers`, `enabled_schedulers`, pause, backoff | worker pool lifecycle |
| Plan queue + applier | Serialise plans, re-check feasibility against latest snapshot, partial commit, refresh index | race tests with turmoil |
| Deployment watcher | Health tracking, canary promotion, auto-revert, progress deadline | table-driven scenarios |
| Drainer | Deadline, `ignore_system_jobs`, migrate stanza pacing | scenario suite |
| Heartbeats | TTLs, `heartbeat_grace`, `min_heartbeat_ttl`, `max_heartbeats_per_second`, disconnected clients | fake clock |
| Periodic dispatcher | Cron + TZ, `prohibit_overlap`, force-launch | `croner` + property tests across DST |
| Core GC | job/eval/alloc/node/deployment/csi/acl-token/variables GC thresholds | thresholds ±1 boundary tests |
| Volume watcher | CSI claims, unpublish | fake CSI |
| Keyring rotator | root key rotation, rekey, variables re-encryption | crypto KATs |
| Event publisher | Topic/key filters, ACL filtering, buffer size, subscriber eviction | ordering, backpressure |

## 4. Scheduler (`ronin-scheduler`, pure crate)

- **SCH-001** Schedulers: `service`, `batch` (generic), `system`, `sysbatch`. Shared **reconciler** computes place/stop/migrate/update/canary/disconnect/reconnect sets.
- **SCH-002** Feasibility: drivers, constraints (all operators: `=`, `!=`, `>`, `>=`, `<`, `<=`, `regexp`, `set_contains(_any|_all)`, `version`, `semver`, `is_set`, `is_not_set`, `distinct_hosts`, `distinct_property`), host volumes, CSI, devices, network/ports, node pools, datacenters (glob), node class caching (computed class).
- **SCH-003** Ranking: bin-pack and spread algorithms (`scheduler_algorithm`), affinities, spread blocks, job anti-affinity, node reschedule penalty, preemption scoring, `NodeLimitForFeasibilityChecks` (2.0.1), and limit-iterator semantics with seeded randomness.
- **SCH-004** **Placement equivalence:** for the scenario corpus, ronin and Nomad produce plans with the same *metrics*. Same counts of placed/stopped/preempted per group, constraint-filtered counts, and the same nodes when randomness is disabled or seeded via the test hook. Where Nomad itself is non-deterministic, we compare distributions statistically (χ² over 1k runs).
- **SCH-005** Resources: CPU (MHz and `cores`), memory and `memory_max`, disk, networks/ports with dynamic ranges, devices with attribute constraints, NUMA (OSS subset).
- **SCH-006** Annotations for `job plan` (diff + `DesiredTGUpdates`) match Nomad's output.
- **SCH-007** The crate has no async, no I/O, and no clocks except an injected `now`. Target line coverage ≥ 95 % and mutation score ≥ 85 %.

## 5. ACL

- **ACL-001** HCL/JSON policy language: namespace rules (`policy` + `capabilities`), `node`, `agent`, `operator`, `quota` (accepted), `host_volume`, `plugin`, and variables path rules. Wildcard namespace matching follows Nomad's precedence rules.
- **ACL-002** Tokens (client/management, global/local, expiry/TTL), roles, policies, bootstrap (incl. reset index file), one-time tokens, `acl token self`.
- **ACL-003** Auth methods: OIDC (auth-code + PKCE, used by UI and `ronin login`) and JWT (static keys / JWKS / OIDC discovery), binding rules with selector + bind type (role/policy/management), claim mappings.
- **ACL-004** Workload identity: per-task signed JWTs (keyring keys, EdDSA/RS256 as Nomad), `/.well-known/jwks.json`, `/.well-known/openid-configuration`, custom identities with `aud`, `ttl`, `change_mode`, extra claims per namespace (2.0.3).
- **ACL-005** The ACL evaluator is a pure function with an exhaustive table test of `(policy set, request) → allow/deny` cross-checked against reference-binary fixtures.

## 6. Variables & keyring

- **VAR-001** Paths, namespaces, lock semantics (`var lock`), check-and-set (`cas`), item size limits, implicit `nomad/jobs/<job>/<group>/<task>` access for workload identity.
- **VAR-002** Encryption: AES-256-GCM data keys wrapped by root keys. Root key rotation and rekeys. External KMS keyring providers (AWS KMS, GCP KMS, Azure Key Vault, Vault Transit) in Phase 4. Key material is interoperable via snapshots.

## 7. Services (native)

`provider = "nomad"` service registrations, health checks run by clients, `/v1/services`, template `nomadService` lookups, tag/meta filtering, and the wildcard-namespace default fix from 2.0.7.

## 8. Federation

Region routing for every RPC/HTTP request (`region` param), authoritative region config, ACL policy/role/token(global)/auth method replication, and cross-region `job status`. WIRE-003 covers interoperability.
