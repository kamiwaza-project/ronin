# Scheduler recordings (`compat-sched` corpus) Implementation Plan

**Status:** complete 2026-12-21 (Tasks 1–5). 11 scenarios, 23 steps at parity, `deviations.toml` empty; random scenarios at 200 runs, provisional against SCH-004's 1000 (Q3). Open: scheduler plan Q1, `reschedule`. Coverage: `docs/protocol/scheduler.md`, "SCH-004 coverage".

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** close the SCH-004 gap "scheduler scenario corpus at parity" as far as an isolated reference cluster allows. Today `fixtures/sched/recorded/` does not exist, so `compat_sched_corpus` passes without judging anything. After this plan it holds ten recorded scenarios. Every difference is either fixed in `ronin-scheduler` or listed in `deviations.toml` with a reason, and the suite fails when the corpus is missing.

**Architecture:**
- A new compose profile `reference-sched` runs one 2.0.7 server and three clients. Each client gets its own HCL overlay with its datacenter, node pool, class, meta and drivers, and memory is pinned. The profile uses the `cluster` network and the existing relay `nomad-cluster-cli`, and starts only through `egress_start`.
- A new xtask command, `fixtures sched-record`, runs the capture sequence of the recording request (`docs/superpowers/specs/2026-12-09-compat-sched-recording.md`) directly over HTTP. That means: settle, read the pre-state, register, wait for the evaluation, read the results, then purge, GC and verify the restore before the next run. It writes the sched schema of `fixtures/sched/README.md` itself.
- Each scenario is a small TOML file in `fixtures/sched/scenarios/`, with JSON jobs in `fixtures/sched/jobs/`. `fixtures/sched/record.sh` starts a fresh cluster per scenario, records into `target/sched-record/`, rejects any output that contains a local egress target, and only then copies the file to `fixtures/sched/recorded/`.
- The harness in `crates/ronin-scheduler/tests/compat*` stays as built in M8, with two changes. It refuses an empty corpus, and it treats a deterministic step whose runs disagree on nodes as unstable.

**Tech Stack:** Rust 1.99 (edition 2024). The xtask uses the `ureq`, `serde_json`, `toml` and `regex` it already depends on, and reuses `cli_fixtures::IdMap`. Scripts are POSIX sh, run through podman-compose. The reference image is `hashicorp/nomad:2.0.7`, pinned in `devenv/compose.yaml`.

**Spec:**
- `docs/spec/05-server.md` SCH-004 (and SCH-001…003 for fixes).
- `docs/spec/08-testing.md` §5 (`compat-sched`) and COV-3.
- `docs/spec/02-clean-room.md` (CR-1, CR-2).
- `fixtures/sched/README.md`, which holds the schema and the comparison rules.
- The recording request `docs/superpowers/specs/2026-12-09-compat-sched-recording.md`.
- Scheduler plan `docs/superpowers/plans/2026-12-04-scheduler.md`: M8, Q1, Q2 and Q3.

## Global Constraints

- **Clean room (02 §2):**
  - Never read HashiCorp Nomad source code (BUSL, GitHub main) or the Go SDK source, and never read a page that quotes them. Do no web lookups of them.
  - Recordings come only from black-box runs of the pinned 2.0.7 image.
  - Any score, limit-iterator or algorithm fact that is neither in a recording nor in the public docs stays provisional (scheduler plan Q1).
  - Every subagent brief repeats these rules.
- **NETWORK ISOLATION (critical: an earlier test cluster gossiped with the user's production Nomad cluster):**
  - Start every Nomad agent only through `egress_start` (`fixtures/cli/egress-probe-step.sh`). The egress probe must pass for every agent service, and the created-container check must pass, before any agent starts.
  - Every agent sits on the internal `cluster` network alone, with `dns_search: ["."]`, at a static IP. It joins by static IP only, gossips with the profile's test key, and publishes no port. The API reaches the host only through the loopback relay (`127.0.0.1:4646`, `ip_forward=0`).
  - The new server and clients follow every one of these rules. The probe and the check iterate over `agent_services`, so they cover the new services by construction. Task 1 adds a test that asserts the probe ran once per agent service.
  - Never touch the user's network, the host's DNS or routes.
  - Never put the user's internal hostnames or IPs in a tracked file. They live only in the gitignored `fixtures/cli/egress-targets.local`, and `record.sh` refuses a recording that contains any of them.
- **Gates before each commit:**
  - fmt, clippy `-D warnings`, `./dev test`, layers, machete, typos, trace, deny, schema-check
  - `UPDATE_BASELINE=1 ./dev cov` (commit the baseline). COV-3 for `ronin-scheduler` is 95/90, with a baseline of 99.97/100: a fix must not lower it.
  - `./dev compat-api`, `./dev compat-cli`
  - `fixtures/cli/egress-probe-test.sh`, whenever a script or `compose.yaml` changes.
  - New `ronin-scheduler` code needs a mutation score of at least 85 % (`cargo mutants -j 1`, with `CARGO_TARGET_DIR` unset).
- **Disk:** the podman VM has 93 GB in total. Check its free space (`podman machine ssh df -h /`) before each recording session, and stop below 10 GB. Purge and system GC between runs keep allocation directories from piling up. The whole `fixtures/sched/recorded/` stays under 5 MB.
- **Traceability:** every test carries `// req: SCH-004 (...)`, or the requirement a fix serves.
- **Commits:** on main, conventional commits, no attribution lines. Do not push without the user.

## Open Questions (provisional decisions)

- **Q1 Recorder (ruled 2026-12-21: accepted):** the stocktake proposed API TOMLs recorded through `fixtures/api/record.sh` plus a converter. This plan uses a direct recorder (`fixtures sched-record`) instead.
  - API scenarios cannot iterate over a list. Full nodes, allocations and jobs would each need a capture by index and a read by ID in hand-written TOML: about 25 steps per scheduler step, whose counts must match the cluster.
  - API scenarios cannot repeat runs either, so the random scenarios would need about 1,400 generated steps.
  - The API recorder normalises per file, but the sched schema needs numeric times and node symbols that stay stable across runs. A converter would have to undo that.
  - The direct recorder reuses `IdMap` and the ureq agent from `cli_fixtures.rs`. It writes no API recordings, so schema-check's sample map is unaffected.
- **Q2 Profile (ruled 2026-12-21: accepted):** this plan adds a new profile, `reference-sched`, and leaves `reference-cluster` unchanged.
  - Extending `reference-cluster` would change what its clients report (class, pool, datacenter, memory, a third node in `node status`). `cli-cluster` would then have to be re-recorded, `compat-cli` could break, and the kiyome-state plan relies on that profile.
  - One server is enough: there is no raft scenario, and it settles faster.
  - The server reuses `10.89.240.12`, so `nomad-cluster-cli` serves both profiles. The record scripts take every profile down before they start one.
- **Q3 Runs for random scenarios (ruled 2026-12-21: N = 200, provisional; SCH-004 says "χ² over 1k runs"):** N = 200. The arguments:
  - The README's test is χ² homogeneity at α = 0.01, with one observation per run and bins below 5 expected merged. At N = 200 per side, any outcome with a frequency of 2.5 % or more keeps its own bin.
  - A 50/50 split against 70/30 gives χ² ≈ 16.7 (p ≈ 4·10⁻⁵), so power is above 0.9. Sampling noise such as 50/50 against 57/43 passes (p ≈ 0.13).
  - The cost: N = 200 cannot see shifts of about 10 points or outcomes rarer than 2.5 %. N = 1000 could, but the pre-measurement guess was about 70 minutes and roughly 15 MB per scenario.
  - Measured in Task 4: about 1 s per run, about 3.1 KB (count 1) and 7.3 KB (count 3) of compact JSON per run. So about 16 minutes per scenario at 1000, and about 11.5 MB for the whole corpus, against the 5 MB budget.
  - ronin's side uses fixed seeds 1…N, so the verdict is deterministic in CI. Two things remain. At recording time there is a one-off 1 % chance of a false failure. And a ronin change that alters RNG use can flip the verdict, which then needs investigation, not re-seeding.
  - If the user rules 1k, `runs` in two scenario files changes, and the 5 MB budget of `recorded/` must be revisited.
- **Q4 Deterministic means proven stable:** a one-step deterministic scenario records 5 runs. The harness then marks a deterministic step whose runs disagree on nodes as unstable (today only counts are checked), and a scenario with no judged step fails the suite. Five runs miss a 50/50 coin with odds of 1 in 16.
  - Multi-step scenarios (`constraints`, `pools-and-datacenters`, `destructive-update`) record 1 run. They are deterministic by construction, with exactly one feasible node set per step.
  - Every scenario is recorded twice. The second copy must give the same report.
- **Q5 Size (ruled 2026-12-21: accepted):** `runs[].allocations[].Job` is dropped. The step's `job` holds the same job, and the harness never reads that field in runs. `before.allocations` keep it, because the reconciler and preemption read `Allocation.job`. The README's "nothing else is dropped" gets this one exception.
- **Q6 Client layout.** All clients run `cpu_total_compute = 4000` and `memory_total_mb = 2048`. Every job sets `Datacenters` explicitly (`["*"]` unless a step says otherwise).

  | Node (hostname, fixed ID) | Datacenter | Pool | Class | Meta | `raw_exec` |
  |---|---|---|---|---|---|
  | `sched-client1` (`5c000001…`, .41) | dc1 | default | alpha | rack=r1, tags=a,b, app_version=1.4.0 | yes |
  | `sched-client2` (`5c000002…`, .42) | dc2 | default | beta | rack=r2, tags=b,c, app_version=2.1.0, zone=z2 | yes |
  | `sched-client3` (`5c000003…`, .43) | dc2 | edge | edge | rack=r3 | no |

  - Scenarios in pool `default` see two clients that are equal in resources. Client 3 serves the pool `all`, `edge` and missing-driver cases.
  - Provisional until Task 1's smoke test: a client creates its pool `edge` when it registers. If 2.0.7 refuses that, stop and ask. Confirmed by the smoke test.
  - Disk is not pinned. Jobs ask for little disk, and the free space the client reports varies.
- **Q7 Deviations from the request's scenario list:**
  - `equal-nodes` runs on 2 equal nodes, not 3.
  - `spread-algorithm` is random: count 3 on 2 nodes, with the cluster algorithm set to `spread`. The request had it deterministic on 3 nodes.
  - `constraints` uses meta and class instead of `kernel.name` and versions, which are the same in every container.
  - `destructive-update` pins its job to `sched-client1` with a constraint, so the replacement's node does not depend on scores.
  - `reschedule` is left out: it needs a capture sequence nobody has specified. Still open.
  - Added in Task 4: `spread-preloaded`, a deterministic step where spread and binpack choose different nodes, because in `spread-algorithm` job anti-affinity decides the shape, not the algorithm.
  - `destructive-update` uses `MinHealthyTime` 1s, not 10m: settling waits for the job's deployments, and at count 1 there is no next batch to hold back.
- **Q8 Between steps and runs:**
  - Before each step's pre-state, the cluster must settle: no evaluation `pending` and no allocation with client status `pending` (polled, with a bound).
  - After a step, the recorder stops and purges the step's job unless the next step registers the same ID. Then it runs `PUT /v1/system/gc` and waits until the cluster's allocation IDs equal those of the pre-state again. A run that cannot restore the pre-state aborts the recording, and no file is written.
- **Q9 Scores (scheduler plan Q1):** recordings do not settle score formulas. No step needed a `Q1:` deviation. A node difference in a scenario that depends on ranking goes to `deviations.toml` with the reason `Q1: …`.
  - Count and metric differences are fixed, or brought to the user. They are never listed without a ruling.
  - Facts the recordings do show, such as the `ConstraintFiltered` key format (scheduler plan Q3) and the order of filter metrics, go into a new `docs/protocol/scheduler.md` under "Observed (nomad 2.0.7)", each citing its recording (CR-1).
- **Q10 Stale README:** `fixtures/sched/README.md` still says "ronin has no preemption before M6". M6 is built, and `observe_ronin` counts preemptions. Delete the remark.

## Review Focus

- **Isolation:**
  - No new service has a second network, a port or the host's search domains.
  - `egress_relay` maps `reference-sched` to `nomad-cluster-cli`, so no lookup falls through.
  - The probe-count assertion fails if a service is skipped.
  - `record.sh` rejects output that contains a local target before it copies anything into `fixtures/`.
- **Runs are really repetitions:**
  - Restore is verified by allocation IDs, not assumed.
  - Node symbols stay the same across runs.
  - Times stay numeric (the evaluation's `CreateTime` is the replay's `now`).
- **No weakened comparison:** `ALPHA` stays 0.01. No deviation covers a count or metric difference without a user ruling. A deterministic scenario whose runs disagree is unstable, never quietly relabelled random.
- **Fixes in `ronin-scheduler` come from recordings or the public docs**, each with a red test first, and none from guessed scores.

---

### Task 1: The `reference-sched` profile and its isolation

**Files:**
- Modify `devenv/compose.yaml`: services `nomad-sched-server` and `nomad-sched-client1…3` in profile `reference-sched`, plus that profile on `nomad-cluster-cli`; update the header list.
- Create `devenv/reference/sched-client.hcl` (common settings: `server_join` to `.12`, `cpu_total_compute`, `memory_total_mb`, `network_interface`) and `sched-client1.hcl`…`sched-client3.hcl` (the Q6 overlay, passed as a second `-config`).
- Modify `fixtures/cli/egress-probe-step.sh`, `fixtures/cli/egress-probe-test.sh`, `fixtures/cli/record.sh`, `fixtures/api/record.sh`, `devenv/scripts/snapshot-roundtrip.sh`, `fixtures/README.md` ("Network isolation") and `fixtures/sched/README.md` (Q10).

**Interfaces:**
- `egress_relay reference-sched` returns `nomad-cluster-cli`.
- New in `egress-probe-step.sh`:
  - `down_all` takes every reference profile down. It is the one list the four scripts now share.
  - `reference_wait <profile>`. For `reference`, it waits for one ready node. For `reference-server`, it waits for a leader. For `reference-cluster`, it waits for a leader, 3 voters, 2 ready nodes and 30 s without a node write. For `reference-sched`, it waits for a leader, 3 ready nodes and 30 s quiet. The logic moves out of `cli/record.sh`, and `api/record.sh` uses it too.

- [ ] **Step 1 (red):** extend `egress-probe-test.sh`:
  - add `reference-sched` to the per-profile loop (probe, then the created check, with no agent running);
  - for every profile, assert that the number of `egress probe: no way out` lines equals the number of `agent_services`;
  - run the per-service compose probe for `nomad-sched-client3` as well.

  Run it on the host. It fails: the profile has no services yet.
- [ ] **Step 2:** add the services, following every rule in the compose RULE comment. Fixed client IDs come through `CLIENT_ID`. There is no MAC. The server runs `-bootstrap-expect=1` with the cluster's test gossip key. Add the HCL files, `egress_relay`, `down_all` and `reference_wait`, and switch the scripts over. Run `egress-probe-test.sh` again → `ok`.
- [ ] **Step 3 (smoke, through `egress_start` only):** start `reference-sched` from a one-off shell that sources the step file, then `reference_wait`. Check that `/v1/nodes` lists 3 ready nodes with the Q6 datacenters, pools, classes and meta, that `raw_exec` is missing on client 3, that `/v1/node/pools` holds `edge`, and that memory is 2048. Then `down_all`. If any check fails, stop and report; do not work around it.
- [ ] **Step 4:** re-record nothing. `./dev compat-cli` and `./dev compat-api` must still pass, which proves the shared wait did not change `cli-cluster`. Commit `feat(devenv): reference-sched profile for scheduler recordings`.

### Task 2: `fixtures sched-record`

**Files:**
- Create `xtask/src/sched_fixtures.rs`.
- Modify `xtask/src/lib.rs`: add the subcommand and the help table row.
- Create `fixtures/sched/record.sh`.
- Create the tests `xtask/tests/sched_fixtures.rs` and `xtask/tests/data/sched/`.

**Interfaces:**
- `fixtures sched-record --target <url> --out <dir> <scenario.toml>` writes `<dir>/<name>.json`.
- The scenario TOML holds:
  - `name`, `deterministic`, `runs` and `source` (the public doc page);
  - an optional `[scheduler_configuration]`, PUT before setup;
  - `[[setup]] job = "<file>"`: registered, then waited on until its allocations run;
  - `[[step]] name, job`.

  `load` refuses a random scenario with more than one step, a multi-step scenario with `runs > 1`, and unknown keys.
- `record(&Scenario, &Client) -> Result<Value>` runs the capture sequence and the Q8 rules:
  - pre-state: every node (`/v1/node/:id`), every allocation in all namespaces (`/v1/allocation/:id`), every job (`/v1/job/:id`), the step job's deployments, `SchedulerConfig` and node pools;
  - register, then poll the evaluation until it is `complete` or `failed`, with a bound;
  - read the stored job and the job's allocations as full objects;
  - for `runs > 1`, purge, GC and verify the restore between runs.
- `assemble(raw) -> Value` is pure:
  - UUIDs in values and map keys become `<uuid:N>` through one `IdMap` per file;
  - times and indexes stay;
  - `runs[].allocations[].Job` is dropped (Q5);
  - a `provenance` holds the binary version from `/v1/agent/self`, the overlay file names and the job files.
- `fixtures/sched/record.sh [SCENARIO.toml …]` mirrors `api/record.sh`: `down_all`, `egress_start reference-sched`, `reference_wait`, then the recorder into `target/sched-record/`. Then:
  - it greps the output for every `egress_targets` host and aborts on a match;
  - it copies the file to `fixtures/sched/recorded/`;
  - it runs `down_all`.

- [ ] **Step 1 (red), against a hand-made raw capture shaped like the API's answers:**
  - `uuids_become_symbols_consistently` (the same node symbol in every run, allocation IDs as map keys too);
  - `times_and_indexes_stay_numeric`;
  - `run_allocations_lose_their_job`;
  - `a_random_scenario_has_one_step`;
  - `a_multi_step_scenario_has_one_run`.

  Then stub-upstream tests, using the pattern of `cli_fixtures.rs`'s `upstream()`:
  - `the_capture_sequence_reads_full_objects`;
  - `an_evaluation_that_never_finishes_aborts`;
  - `a_run_that_does_not_restore_aborts_without_output`.

  Run → FAIL.
- [ ] **Step 2:** implement until they pass. Run the recorder once on a trivial scenario (Task 3's `binpack`), then replace the hand-made raw sample with a trimmed copy of that real capture. The tests stay green.
- [ ] **Step 3:** commit `feat(xtask): record scheduler scenarios`.

### Task 3: Deterministic scenarios

**Files:**
- Create `fixtures/sched/scenarios/{binpack,full-cluster,destructive-update,sysbatch,system-mixed,distinct-hosts,constraints,pools-and-datacenters}.toml`, the jobs in `fixtures/sched/jobs/`, and `fixtures/sched/recorded/*.json`.
- Modify `crates/ronin-scheduler/tests/compat/compare.rs` and `tests/compat_sched.rs`, `fixtures/sched/deviations.toml` and `fixtures/sched/README.md`.
- Create `docs/protocol/scheduler.md`.
- Fix in `crates/ronin-scheduler/src/` where triage says so.

**Scenarios.** Every job is `raw_exec` `/bin/sleep`, small, in pool `default` unless a row says otherwise.

| Scenario | Runs | Setup → steps |
|---|---|---|
| `binpack` | 5 | A filler job pinned to client 1 that uses half of it → a small service job, which goes to client 1. |
| `full-cluster` | 5 | A job that needs 4096 MB → fails: queued 1, nodes exhausted on memory. |
| `distinct-hosts` | 5 | Count 3 with `distinct_hosts` → 2 placed, 1 failed. |
| `sysbatch` | 5 | A `sysbatch` job → clients 1 and 2. |
| `system-mixed` | 5 | A `system` job in pool `all` → clients 1 and 2; client 3 is filtered for the missing driver. |
| `destructive-update` | 1 | `register` (pinned to client 1, `min_healthy_time = "10m"`) → `change` (new `args`): 1 stopped, 1 placed. |
| `constraints` | 1 | One job per step: `=`, `!=`, `regexp` on `meta.rack`; `version` on `meta.app_version`; `set_contains` on `meta.tags`; `is_set` on `meta.zone`; `node.class`; and one unsatisfiable `= r9`, which fails with `ConstraintFiltered`. |
| `pools-and-datacenters` | 1 | `dc1` → client 1; `d*2` → client 2; pool `all` with `dc2` → client 2; pool `edge` → fails on the driver; `dc3` → fails with no node in the datacenter. |

- [ ] **Step 1 (red):** in `compat_sched.rs`:
  - `the_corpus_is_recorded`: the suite fails on a missing or empty `recorded/` and on any missing name from the expected list (the eight above; Task 4 adds its two), so the vacuous pass is gone;
  - `a_deterministic_step_whose_runs_disagree_on_nodes_is_unstable`, on the hand-made `binpack.json` with a second run on another node.

  Run → FAIL.
- [ ] **Step 2:** change `judge` so that for deterministic recordings the node lists join the runs' agreement check. Amend the README schema: "deterministic: runs ≥ 1, and all runs must agree on nodes". The second test passes; the first stays red until Step 3 records the files.
- [ ] **Step 3:** check disk (stop below 10 GB). Record each scenario with `fixtures/sched/record.sh`, then record it a second time and confirm that both copies give the same `compare` report. Check that schema-check is unaffected; if it scans `fixtures/sched`, map the samples.
- [ ] **Step 4 (triage):** run `./dev cargo test -p ronin-scheduler --test compat_sched -- --nocapture`. For each difference, take one of three routes:
  - **(a)** documented behaviour, or a fact the recording shows (for example the `ConstraintFiltered` key, Q3): write a red unit test in the module's own tests, then fix, and keep coverage and mutation scores up;
  - **(b)** depends on scores or the limit iterator: a `deviations.toml` entry with reason `Q1: …`;
  - **(c)** anything else: stop and bring it to the user.

  Write each observed fact into `docs/protocol/scheduler.md` with its recording.
- [ ] **Step 5:** all gates. Commit in this order:
  1. `test(scheduler): deterministic compat-sched runs must agree on nodes` (Step 2's harness change alone)
  2. `feat(fixtures): deterministic scheduler recordings` (with `the_corpus_is_recorded`)
  3. one `fix(scheduler): …` per fix.

### Task 4: Random scenarios

**Files:**
- Create `fixtures/sched/scenarios/{equal-nodes,spread-algorithm}.toml` with their jobs and recordings.
- Modify `tests/compat_sched.rs`, `fixtures/sched/README.md` and `deviations.toml`.

- [ ] **Step 1 (red):** add `two_hundred_runs_tell_a_shifted_split`. It asserts that 100/100 against 140/60 gives p < 0.01, and that 100/100 against 115/85 gives p > 0.01 (the Q3 justification as a test). Run → it passes at once if `homogeneity` already holds. In that case keep it as a regression guard and say so in the commit.
- [ ] **Step 2:** write the two scenarios.
  - `equal-nodes`: count 1, `runs = 200`.
  - `spread-algorithm`: `[scheduler_configuration] SchedulerAlgorithm = "spread"`, count 3, `runs = 200`.

  Time the first 10 runs. If the projected total is over 45 minutes per scenario, stop and report before recording on.
- [ ] **Step 3:** check disk, then record both. Check the file sizes against the 5 MB budget. In the README, change "1000 where node choice is random" to the Q3 count and its reason.
- [ ] **Step 4 (triage):** as in Task 3. A `nodes.distribution` failure is Q1 territory (shuffle and limit iterator): list it with reason `Q1: …` and both histograms quoted in the reason. Never raise `ALPHA` and never change seeds. Add both names to `the_corpus_is_recorded`'s list.
- [ ] **Step 5:** all gates. Commit `feat(fixtures): random scheduler recordings`.

### Task 5: Close-out

**Files:**
- Modify `fixtures/sched/README.md` (a "Recording" section: profile, scenario format, `record.sh`).
- Modify the recording request (a status line: answered on 2026-12-xx, its deviations Q7, the open `reschedule`).
- Modify `docs/superpowers/plans/2026-12-04-scheduler.md`: mark Q2 answered; give the M8 status; Q1 and Q3 point to `docs/protocol/scheduler.md`.
- Modify `docs/protocol/scheduler.md`: add an "SCH-004 coverage" table listing each scenario as at parity, at parity with deviations, or open.
- Modify this plan's status line.

- [ ] **Step 1:** write the SCH-004 status as it stands. Say which parts are at parity, which deviations are pending Q1, and what remains:
  - **Q1:** score formulas and limit-iterator semantics, which need a protocol doc. Until then every `Q1:` deviation stays.
  - **`reschedule`:** needs a capture sequence for failed allocations.
  - **Not covered:** preemption, devices, host volumes, CSI and spread blocks. These are candidates for the next corpus round.
- [ ] **Step 2:** run all gates, and run `fixtures/cli/egress-probe-test.sh` once more. Commit `docs(scheduler): compat-sched corpus status`.
