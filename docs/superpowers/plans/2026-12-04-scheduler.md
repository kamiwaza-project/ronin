# Scheduler (`ronin-scheduler`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the pure scheduler crate (SCH-001…007) in milestones, starting with node feasibility (M1, detailed below).

**Architecture:** `ronin-scheduler` is a pure, synchronous crate (ARC-2, SCH-007). It reads cluster state through its own `ClusterView` trait, because it sits in the same layer as `ronin-state` and may not depend on it (`xtask/layers.toml`); `ronin-server` implements the trait over `ronin_state::State` with a newtype. Each milestone is a separate plan; this document fixes the cut and the shared interfaces, and details M1.

**Tech Stack:** Rust 1.99 (edition 2024), `ronin-structs` types, `regex` 1.13.1, `semver` 1.0.28 (both on the spec 09 list), `proptest` for property tests.

**Spec:** `docs/spec/05-server.md` §4 (SCH-001…007), `docs/spec/03-architecture.md` (ARC-2, STS-4, layers), `docs/spec/08-testing.md` (COV-3, `compat-sched`), `docs/spec/02-clean-room.md`.

## Global Constraints

- Clean room (02 §2): implementation uses only `docs/`, public Nomad docs and fixtures; never Nomad source under BUSL. Wire-visible strings come from fixtures or public docs only.
- SCH-007: no async, no I/O, no clock except an injected `now`, no randomness except an injected `ronin_core::Rng`. `cargo xtask layers` forbids tokio, mio, hyper, reqwest, axum, tonic, redb, openraft, bollard in this crate.
- COV-3: `ronin-scheduler` needs ≥ 95 % line and ≥ 90 % branch coverage; SCH-007: mutation score ≥ 85 % (`cargo xtask mutants`).
- Lints: clippy pedantic; library code must not use `unwrap`, `expect`, `panic!` or indexing; tests opt out with the usual `#![allow(...)]` header.
- Every test carries `// req: SCH-00N (...)` for `cargo xtask trace`.
- Gates before each commit: `./dev cargo fmt --all`, `./dev cargo clippy --workspace --all-targets`, `./dev cargo test -p ronin-scheduler`, `./dev cargo xtask layers`, `./dev cargo machete`, `./dev typos`, `./dev cargo xtask trace`, `./dev cargo deny check`, `./dev cov` (update `coverage-baseline.json` for `ronin-scheduler`).
- Conventional commits, no attribution lines.

## Milestones

Each milestone ends in working, tested code and gets its own detailed plan when it starts.

| # | Milestone | Delivers | Behaviour source | Blocked on |
|---|---|---|---|---|
| M1 | Foundations + feasibility | `ClusterView`, interpolation, every constraint operator, readiness/pool/datacenter/driver/host-volume filters, `distinct_*`, computed-class caching, `AllocMetric` filter counts (SCH-002, minus CSI and devices) | public constraint, interpolation, job and scheduling-concepts docs | — (see open questions Q3–Q5) |
| M2 | Resources + ranking | resource fit (CPU MHz and cores, memory and `memory_max`, disk, static and dynamic ports, devices), bin-pack and spread scores, affinity, spread blocks, job anti-affinity, reschedule penalty, node limit and `NodeLimitForFeasibilityChecks`, seeded randomness (SCH-003, SCH-005 minus NUMA) | public docs for inputs; **scores and limit semantics need a protocol doc** | Q1 |
| M3 | Reconciler | place / stop / migrate / destructive and in-place update / canary / disconnect / reconnect / lost sets, `max_parallel`, reschedule policy with delayed follow-up evaluations, deployment creation and update (SCH-001) | public `update`, `reschedule`, `disconnect`, `migrate` docs | — |
| M4 | Generic scheduler | `service` and `batch`: evaluation → reconcile → place → `Plan` + evaluation outcome (blocked evaluation with class eligibility, queued allocations, `FailedTGAllocs`) | M1–M3 | — |
| M5 | System schedulers | `system` and `sysbatch` | public docs | — |
| M6 | Preemption | priority-based preemption and its score, `SchedulerConfiguration.PreemptionConfig` (SCH-003) | **protocol doc** | Q1 |
| M7 | Server wiring | `Processor` implementation for the worker pool, plan queue and applier re-checking feasibility (STS-4), `job plan` annotations (SCH-006) | M1–M6, plan types | FSM message types (memory: protocol gaps) for committing plans |
| M8 | Equivalence | `compat-sched` harness and the scenario corpus at parity (SCH-004), χ² comparison where Nomad is non-deterministic | **recorded corpus** | — (Q2 answered; status in M8) |
| M9 | `job plan` diff | `JobDiff` of the stored and the submitted job with field annotations and the groups' `Updates` (SCH-006) | recorded `plan-scale-up` fixture, public job plan API and CLI docs | — (rules beyond the samples provisional, Q55–Q60) |

Shared interfaces fixed now (later milestones build on them):

- `ClusterView` (Task 1) is the only way the crate reads state.
- The scheduler's output is ronin's own `Plan` type (M4); no plan struct is in the wire schema, and the plan applier lives in `ronin-server` (M7).
- Placement metrics are reported in `ronin_structs::AllocMetric` (wire-visible in evaluations and allocations).

## Open Questions (decisions or protocol work needed)

- **Q1 (blocks M2 scoring, M6):** the public docs give no scoring formulas, no limit-iterator semantics beyond "two, or log2 of the nodes", and no seeding hook. SCH-004 asks for the same nodes when randomness is seeded. This needs a protocol doc (`docs/protocol/scheduler.md`) from the protocol team, who may read MPL-2.0 Nomad ≤ 1.6.5 and observe the 2.0.7 binary. Without it, M2 can implement documented behaviour, but node choice will not match. Still open: the `compat-sched` recordings settle no score formula; what they do show is in `docs/protocol/scheduler.md` ("Observed (nomad 2.0.7)", "SCH-004 coverage").
- **Q2 (answered 2026-12-21):** the `compat-sched` corpus (cluster state + job → plan metrics) must be recorded against the reference binary. It is: `fixtures/sched/recorded/` holds 11 scenarios (plan `docs/superpowers/plans/2026-12-21-compat-sched-recordings.md`).
- **Q3:** the key format of `AllocMetric.ConstraintFiltered` (for example `${attr.kernel.name} = linux`) is not in any fixture. M1 isolates it in one function, `constraint_key`, and uses `"{LTarget} {Operand} {RTarget}"` until a fixture pins it. Pinned by `constraints.json`, step `unsatisfiable` (`docs/protocol/scheduler.md`, "Constraint keys").
- **Q4:** the docs do not say what a plain operator does on a missing attribute. M1 decides: `!=` and `is_not_set` match, every other operator fails (from the `!=` note on the constraint page).
- **Q5:** the docs do not say whether `set_contains*` trims whitespace around list items, or how `version` handles the pessimistic operator in detail. M1 trims items and reads `~> X.Y` as `>= X.Y, < (X+1).0` and `~> X.Y.Z` as `>= X.Y.Z, < X.(Y+1).0`; confirm with the protocol team.

- **Q6:** which node fields does a client's `ComputedClass` cover? Real Nomad clients send it (wire interop), and the feasibility cache relies on it covering attributes, meta, node class and pool. M1 keeps driver health out of the cache and keys it by computed class and datacenter; confirm with the protocol team.

## Review Focus

- A constraint whose attribute the node does not have: `!=` and `is_not_set` match, every other operator filters the node (Task 3, test `missing_attributes_match_only_not_equal_and_is_not_set`).
- Numeric versus lexical ordering: `"10" > "9"` is true (numeric), `"b" > "a10"` is true (lexical), `"1.5" < "10"` is true (both floats) (Task 3, test `ordering_is_numeric_for_numbers_and_lexical_otherwise`).
- An invalid regular expression or version constraint in a job: the node is filtered, nothing panics, and the expression is compiled once per check run, not once per node (Tasks 3 and 4).
- A node whose computed class matches a cached result but which has a unique attribute in a constraint (`${attr.unique.hostname}`, `${node.unique.id}`): it is checked itself, not served from the class cache (Task 7, test `unique_constraints_bypass_the_class_cache`).
- `datacenters = []` or absent means `["*"]`; a pattern with `*` in the middle (`us-*-1`) matches only that shape (Task 5).

---

## M1: Foundations and feasibility

### Task 1: `ClusterView` and its implementations

**Files:**
- Create: `crates/ronin-scheduler/src/view.rs`, `crates/ronin-scheduler/src/testing.rs`
- Modify: `crates/ronin-scheduler/src/lib.rs` (replace the skeleton docs; `pub mod view;` `#[cfg(any(test, feature = "testing"))] pub mod testing;`), `crates/ronin-scheduler/Cargo.toml` (deps `ronin-structs`, `ronin-core`; feature `testing`; dev-dep on itself with `testing`)
- Create: `crates/ronin-server/src/view.rs`; Modify: `crates/ronin-server/src/lib.rs`, `crates/ronin-server/Cargo.toml` (dep `ronin-scheduler`)
- Test: `crates/ronin-scheduler/tests/view.rs`, `crates/ronin-server/tests/view.rs`

**Interfaces:**
- Produces:
  ```rust
  pub trait ClusterView {
      fn nodes(&self) -> impl Iterator<Item = &Arc<Node>>;
      fn node(&self, id: &str) -> Option<&Arc<Node>>;
      fn allocs_by_node(&self, node_id: &str) -> impl Iterator<Item = &Arc<Allocation>>;
      fn allocs_by_job(&self, namespace: &str, job_id: &str) -> impl Iterator<Item = &Arc<Allocation>>;
      fn job(&self, namespace: &str, id: &str) -> Option<&Arc<Job>>;
      fn region(&self) -> &str;
  }
  ```
  `ronin_scheduler::testing::MemView { nodes: Vec<Node>, allocs: Vec<Allocation>, jobs: Vec<Job>, region: String }` (builder methods `with_node`, `with_alloc`, `with_job`). `ronin_server::view::StateView<'a> { state: &'a State, region: &'a str }` implementing `ClusterView`.

- [ ] **Step 1:** Write `memview_answers_every_query` (two nodes, three allocs over two jobs; asserts `node("n1")`, `allocs_by_node("n1")` IDs, `allocs_by_job("default","web")` IDs, `job(...)`, `region()`), and in `ronin-server/tests/view.rs` `state_view_matches_the_state` (same data through `StateStore`, same assertions).
- [ ] **Step 2:** Run `./dev cargo test -p ronin-scheduler --test view` and `-p ronin-server --test view`. Expected: compile errors (types missing).
- [ ] **Step 3:** Implement the trait, `MemView` (keeps insertion order) and `StateView` (delegates to `State::nodes`, `allocs_by_node`, `allocs_by_job`, `node`, `job`).
- [ ] **Step 4:** Run both tests and `./dev cargo xtask layers`. Expected: PASS, `layers: ok`.
- [ ] **Step 5:** Commit `feat(scheduler): cluster view`.

### Task 2: Interpolation of constraint targets

**Files:**
- Create: `crates/ronin-scheduler/src/interp.rs`
- Test: `crates/ronin-scheduler/tests/interp.rs`

**Interfaces:**
- Produces: `pub fn resolve<'a>(target: &'a str, node: &'a Node, region: &'a str) -> Option<Cow<'a, str>>`: a target that is exactly `${...}` resolves the variable, `None` when the node lacks it; any other string is a literal. Variables (public interpolation docs): `${node.unique.id}`, `${node.unique.name}`, `${node.datacenter}`, `${node.class}`, `${node.pool}`, `${node.region}`, `${attr.<key>}` (from `Node.attributes`), `${meta.<key>}` (from `Node.meta`). `pub fn is_unique(target: &str) -> bool`: true for `${node.unique.*}`, `${attr.unique.*}`, `${meta.unique.*}` (class-unsafe, Task 7).

- [ ] **Step 1:** Write `node_variables_resolve` (each variable above against a node with `id = "n1"`, `name = "web-1"`, `datacenter = "dc1"`, `node_class = "large"`, `node_pool = "prod"`, attributes `kernel.name = linux`, meta `rack = r1`, region `global`), `missing_attributes_resolve_to_none` (`${attr.nope}`, `${meta.nope}`, `${node.nope}`), `literals_are_themselves` (`"linux"`, `""`, `"${attr.x"` unterminated), `unique_targets_are_marked`.
- [ ] **Step 2:** Run `./dev cargo test -p ronin-scheduler --test interp`. Expected: FAIL (missing).
- [ ] **Step 3:** Implement `resolve` and `is_unique` in `interp.rs`.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): constraint target interpolation`.

### Task 3: Constraint operators

**Files:**
- Create: `crates/ronin-scheduler/src/constraint.rs`
- Test: `crates/ronin-scheduler/tests/constraint.rs`

**Interfaces:**
- Consumes: `interp::resolve`.
- Produces: `pub struct Matcher` (caches compiled regexes by string; `Matcher::default()`; `pub fn cached_patterns(&self) -> usize` for tests); `pub fn matches(&mut self, c: &Constraint, node: &Node, region: &str) -> bool` for every operator except `distinct_hosts` and `distinct_property` (those return `true` here; Task 6 owns them); `pub fn constraint_key(c: &Constraint) -> String` returning `format!("{} {} {}", c.l_target, c.operand, c.r_target)` (Q3).
- Operators (constraint docs): `=` (also the default when `operand` is empty), `!=`, `>`, `>=`, `<`, `<=`, `regexp` (RE2 via `regex`), `set_contains` and `set_contains_all` (all items), `set_contains_any`, `is_set`, `is_not_set`; `version` and `semver` fail until Task 4 adds them. Unknown operators fail. Ordering: numeric when both sides parse as `i64`, else when both parse as `f64`, else lexical. Sets: split on `,`, trim items (Q5). Missing left value: `!=` and `is_not_set` match; all others fail (Q4).

- [ ] **Step 1:** Write `equality_and_default_operator`, `ordering_is_numeric_for_numbers_and_lexical_otherwise` (cases from Review Focus), `regexp_matches_and_invalid_patterns_fail` (`"^linux$"` matches `linux`; `"("` fails without panic; a second check reuses the cache, asserted via `Matcher::cached_patterns() == 1`), `sets_contain_all_or_any` (`"a,b,c"` vs `"a, c"` all = true; `"a,x"` all = false, any = true), `is_set_and_is_not_set`, `missing_attributes_match_only_not_equal_and_is_not_set`, `unknown_operators_fail`, `constraint_keys_join_the_three_fields`.
- [ ] **Step 2:** Run `./dev cargo test -p ronin-scheduler --test constraint`. Expected: FAIL.
- [ ] **Step 3:** Implement `Matcher` and `constraint_key`.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): constraint operators`.

### Task 4: `version` and `semver` constraints

**Files:**
- Create: `crates/ronin-scheduler/src/version.rs`
- Modify: `Cargo.toml` (workspace dep `semver = "1.0.28"`), `crates/ronin-scheduler/Cargo.toml`
- Test: `crates/ronin-scheduler/tests/version.rs`

**Interfaces:**
- Produces: `pub struct VersionReq` with `pub fn parse_version(req: &str) -> Option<VersionReq>` and `pub fn parse_semver(req: &str) -> Option<VersionReq>`; `pub fn matches(&self, version: &str) -> bool`.
- `version` (constraint docs): comma-separated clauses of `=`, `!=`, `>`, `>=`, `<`, `<=`, `~>` (Q5) over dotted numeric versions of any length (`5.15`, `1.2.3`), missing segments read as 0, optional `-prerelease`; a prerelease version never satisfies a clause without a prerelease. `semver`: SemVer 2.0 versions only (via `semver::Version::parse`), the same comparison operators, no `~>`; prereleases do satisfy non-prerelease clauses.

- [ ] **Step 1:** Write `version_accepts_documented_examples` (`">= 0.1.0, < 0.2"`: `0.1.5` yes, `0.2.0` no; `"> 5.15"`: `5.15.1` yes), `pessimistic_operator_bounds` (`"~> 1.2"`: `1.9` yes, `2.0` no; `"~> 1.2.3"`: `1.2.9` yes, `1.3.0` no), `version_rejects_prereleases_semver_accepts_them` (`">= 1.0"` with `1.6.0-beta`), `semver_rejects_pessimistic_and_non_semver` (`"~> 1.0"` → `None`; version `"5.15"` does not match), `garbage_parses_to_none`. Add a proptest `clauses_agree_with_component_comparison` (random `a.b.c` pairs, each operator agrees with lexicographic comparison of the numeric triple).
- [ ] **Step 2:** Run `./dev cargo test -p ronin-scheduler --test version`. Expected: FAIL.
- [ ] **Step 3:** Implement the parser and comparison; add the `version` and `semver` operators to `Matcher::matches` (Task 3), caching each `VersionReq` by string, and extend `constraint.rs`'s tests with `version_operators_use_version_req`.
- [ ] **Step 4:** Run the version and constraint tests. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): version and semver constraints`.

### Task 5: Node filters (readiness, pool, datacenter, drivers, host volumes)

**Files:**
- Create: `crates/ronin-scheduler/src/filters.rs`
- Test: `crates/ronin-scheduler/tests/filters.rs`

**Interfaces:**
- Produces: `pub fn ready(node: &Node) -> bool` (status `ready`, eligibility `eligible`, no `DrainStrategy`); `pub fn in_pool(job: &Job, node: &Node) -> bool` (job pool, `"default"` when empty); `pub fn in_datacenters(patterns: &[String], datacenter: &str) -> bool` (`*` matches any run of characters, no other metacharacters; empty list means `["*"]`); `pub fn missing_driver(group: &TaskGroup, node: &Node) -> Option<String>` (first task driver not `detected && healthy` in `Node.drivers`); `pub fn missing_host_volume(group: &TaskGroup, node: &Node) -> Option<String>` (first `type = "host"` volume request whose `source` is not in `Node.host_volumes`, or that needs write access to a read-only host volume).

- [ ] **Step 1:** Write `only_ready_eligible_undrained_nodes_pass`, `jobs_default_to_the_default_pool`, `datacenter_globs` (`["*"]`, `[]`, `["dc1"]`, `["us-*-1"]` against `us-east-1` yes / `us-east-2` no / `eu-west-1` no), `drivers_must_be_detected_and_healthy`, `host_volumes_must_exist_and_be_writable_when_needed`.
- [ ] **Step 2:** Run `./dev cargo test -p ronin-scheduler --test filters`. Expected: FAIL.
- [ ] **Step 3:** Implement the five functions.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): node filters`.

### Task 6: `distinct_hosts` and `distinct_property`

**Files:**
- Create: `crates/ronin-scheduler/src/distinct.rs`
- Test: `crates/ronin-scheduler/tests/distinct.rs`

**Interfaces:**
- Consumes: `ClusterView`, `interp::resolve`.
- Produces: `pub struct Proposed<'a> { pub node_id: &'a str, pub task_group: &'a str }` (placements already in the plan for this job); `pub struct Distinct` built by `Distinct::new<V: ClusterView>(view: &V, job: &Job, group: &TaskGroup, proposed: &[Proposed<'_>]) -> Distinct`; `pub fn allows(&self, node: &Node, region: &str) -> Result<(), DistinctViolation>` with `pub enum DistinctViolation { Hosts, Property(String /* constraint_key */) }`. Counts only allocations of this job that are desired to run and not client-terminal (`complete`, `failed`, `lost`), plus `proposed`. Job-level constraints count the whole job; group-level ones count the group (constraint docs). `distinct_property`'s `RTarget` is the allowed count, default 1; a non-numeric or < 1 value filters every node.

- [ ] **Step 1:** Write `distinct_hosts_at_job_level_counts_every_group`, `distinct_hosts_at_group_level_counts_its_group`, `proposed_placements_count`, `distinct_property_allows_its_count_per_value` (`${meta.rack}` with `"2"`: third on `r1` refused), `stopped_allocations_do_not_count`, `nodes_without_the_property_are_refused`.
- [ ] **Step 2:** Run `./dev cargo test -p ronin-scheduler --test distinct`. Expected: FAIL.
- [ ] **Step 3:** Implement `Distinct`.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): distinct hosts and properties`.

### Task 7: Feasibility pipeline, class cache and metrics

**Files:**
- Create: `crates/ronin-scheduler/src/feasible.rs`
- Test: `crates/ronin-scheduler/tests/feasible.rs`

**Interfaces:**
- Consumes: Tasks 1–6 (`DistinctViolation::Hosts` maps to `Filtered::DistinctHosts`, `Property(k)` to `Filtered::DistinctProperty(k)`).
- Produces:
  ```rust
  pub enum Filtered { NotReady, Pool, Datacenter, Driver(String), Constraint(String), HostVolume(String), DistinctHosts, DistinctProperty(String) }
  pub struct Feasibility<'a> { /* job, group, matcher, class cache, metric */ }
  impl<'a> Feasibility<'a> {
      pub fn new<V: ClusterView>(view: &'a V, job: &'a Job, group: &'a TaskGroup, proposed: &[Proposed<'_>]) -> Self;
      pub fn check(&mut self, node: &Node) -> Result<(), Filtered>;
      pub fn metric(&self) -> &AllocMetric;
      pub fn class_checks(&self) -> usize; // class-cached checks actually run, for tests
  }
  ```
- Order of checks: ready, pool, datacenter (these set `NodesInPool` and per-datacenter `NodesAvailable` only for nodes that pass), then the class-cached checks (drivers, job + group + task constraints that use no unique target), then host volumes, unique constraints and `Distinct`. The cache key is `Node.computed_class`; an empty class is never cached. Metrics: every `check` adds 1 to `NodesEvaluated`; a filtered node adds 1 to `NodesFiltered`, to `ClassFiltered[node_class]` when filtered by a class-cached check, and to `ConstraintFiltered[constraint_key]` for constraint failures.

- [ ] **Step 1:** Write `a_feasible_node_passes_every_check`, `each_filter_reports_its_reason` (table: one node per `Filtered` variant), `class_cache_skips_repeated_class_checks` (100 nodes of one class with a failing driver: the driver map is read once, asserted with `Feasibility::class_checks() == 1`), `unique_constraints_bypass_the_class_cache`, `metrics_count_evaluated_filtered_and_reasons` (asserts `NodesEvaluated`, `NodesFiltered`, `ClassFiltered`, `ConstraintFiltered`, `NodesInPool`, `NodesAvailable`).
- [ ] **Step 2:** Run `./dev cargo test -p ronin-scheduler --test feasible`. Expected: FAIL.
- [ ] **Step 3:** Implement `Feasibility`.
- [ ] **Step 4:** Run the crate's tests, then all gates from Global Constraints, then `./dev cargo xtask mutants -p ronin-scheduler` (score ≥ 85 %). Expected: PASS; update `coverage-baseline.json`.
- [ ] **Step 5:** Commit `feat(scheduler): feasibility checks`.

---

## M2: Resources and ranking

**Goal:** Pick a node for one allocation of a task group: everything that fits, scored, best first (SCH-003, SCH-005 without NUMA).

**Behaviour sources (public docs):** `resources`, `network`, `device`, `ephemeral_disk`, client `reserved` and `min/max_dynamic_port`, `/v1/operator/scheduler`, scheduling concepts, `affinity` and `spread` pages. Facts used: ports are dynamic in `20000..=32000` by default; `cores` excludes `cpu`; `memory_max` counts only with `MemoryOversubscriptionEnabled`; `secrets` adds to memory; ephemeral disk is in MB; device names are `type`, `vendor/type` or `vendor/type/model` with `count` default 1; `SchedulerAlgorithm` is `binpack` (default) or `spread`; `NodeLimitForFeasibilityChecks` defaults to 100; scores shown are `binpack`, `job-anti-affinity`, `node-reschedule-penalty`, `node-affinity` and a final score; the node limit is 2 for batch, "a minimum of two or the log2 of the total number of nodes" for service, and the task group count up to the limit setting with affinity or spread.

**Provisional (Q1):** the docs give no score formulas. M2 implements the formulas in Task 6 behind one module, `score.rs`, so a protocol doc can replace them without touching selection. Until then ronin ranks sensibly but not like Nomad (SCH-004 node equality will not hold).

### M2 Open Questions

- **Q7:** the strings in `AllocMetric.DimensionExhausted` and `ClassExhausted` are not documented. M2 uses `cpu`, `cores`, `memory`, `disk`, `devices: <name>`, `network: port <label>`, `network: host network <name>`, all built in `fit.rs`'s `dimension` helpers.
- **Q8:** how task lifecycles (prestart, poststop, sidecars) change the group's demand is not documented. M2 sums every task.
- **Q9:** device attributes carry units (`${device.attr.memory}`); M2 compares their plain string or number value and ignores units.
- **Q10:** how a dynamic port is chosen is not documented. M2 draws uniformly from the free ports with the injected `Rng`.
- **Q11:** the name of the spread score in placement metrics is not in the docs read. M2 uses `allocation-spread`.

### Task 8: Node capacity and current usage

**Files:** Create `crates/ronin-scheduler/src/capacity.rs`, `crates/ronin-scheduler/src/alloc.rs`; Modify `distinct.rs` (use `alloc::is_live`), `lib.rs`; Test `crates/ronin-scheduler/tests/capacity.rs`.

**Interfaces:**
- Produces: `alloc::is_live(a: &Allocation) -> bool` (desired `run`, client status not `complete`/`failed`/`lost`; replaces `distinct.rs`'s private copy). `pub struct Capacity { pub cpu_mhz: i64, pub memory_mb: i64, pub disk_mb: i64, pub cores: Vec<u16> }` with `Capacity::of(node: &Node) -> Capacity`: `NodeResources` minus `ReservedResources` (cpu shares, memory, disk; reservable cores minus reserved cores), never below 0; a node without `NodeResources` has zero capacity. `pub struct Usage { pub cpu_mhz: i64, pub memory_mb: i64, pub disk_mb: i64, pub cores: BTreeSet<u16>, pub ports: BTreeSet<(String /*host ip*/, u16)>, pub device_ids: BTreeSet<String> }` with `Usage::of<'a>(allocs: impl Iterator<Item = &'a Allocation>) -> Usage` summing the `AllocatedResources` (task cpu shares and reserved cores, task memory `memory_mb`, shared disk, shared ports by host IP, task network reserved and dynamic ports by IP, device instance IDs) of live allocations only.

- [ ] Step 1: tests `capacity_subtracts_reservations` (8000 MHz, 16384 MB, 100000 MB disk, cores 0–7; reserved 500 MHz, 1024 MB, 5000 MB, cores 0–1 → 7500, 15360, 95000, cores 2–7), `nodes_without_resources_have_none`, `usage_sums_live_allocations_only` (two live, one stopped, one client-complete), `usage_collects_ports_cores_and_device_ids`. Run `./dev cargo test -p ronin-scheduler --test capacity` → FAIL.
- [ ] Step 2: implement; run → PASS; run the distinct tests → PASS.
- [ ] Step 3: commit `feat(scheduler): node capacity and usage`.

### Task 9: A task group's demand

**Files:** Create `crates/ronin-scheduler/src/ask.rs`; Test `tests/ask.rs`.

**Interfaces:**
- Produces: `pub struct Ask { pub cpu_mhz: i64, pub cores: usize, pub memory_mb: i64, pub memory_max_mb: i64, pub disk_mb: i64, pub ports: Vec<PortAsk>, pub devices: Vec<DeviceAsk> }`, `pub struct PortAsk { pub label: String, pub value: Option<u16> /* static */, pub to: i64, pub host_network: String /* "default" when empty */ }`, `pub struct DeviceAsk { pub task: String, pub name: String, pub count: u64, pub constraints: Vec<Constraint>, pub affinities: Vec<Affinity> }`; `Ask::of(group: &TaskGroup) -> Ask`. Sum over all tasks (Q8): `cpu`, `cores`, `memory_mb + secrets_mb`, `memory_max_mb` (or `memory_mb` when unset); disk from `ephemeral_disk.size_mb`; ports from the group `networks` (first block) and task networks; a port with `value > 0` is static.

- [ ] Step 1: tests `tasks_add_up`, `secrets_count_as_memory`, `memory_max_defaults_to_memory`, `static_and_dynamic_ports`, `devices_keep_their_task`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): task group demand`.

### Task 10: Fit and exhaustion

**Files:** Create `crates/ronin-scheduler/src/fit.rs`; Test `tests/fit.rs`.

**Interfaces:**
- Consumes: `Capacity`, `Usage`, `Ask`.
- Produces: `pub struct Fit { pub cores: Vec<u16>, pub cpu_after: f64, pub memory_after: f64 }` (utilisation fractions after placing, for scoring); `pub fn fit(cap: &Capacity, used: &Usage, ask: &Ask, oversubscription: bool) -> Result<Fit, String /* dimension, Q7 */>`. Order: cpu, cores (lowest free reservable IDs), memory (`memory_mb`; `memory_max_mb` never counts against capacity, and is ignored unless `oversubscription`), disk. Ports and devices are Tasks 11–12.

- [ ] Step 1: tests `fits_exactly_at_capacity`, `each_dimension_reports_exhaustion` (`cpu`, `cores`, `memory`, `disk`), `cores_pick_the_lowest_free_ids`, `memory_max_does_not_count`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): resource fit`.

### Task 11: Port assignment

**Files:** Create `crates/ronin-scheduler/src/ports.rs`; Test `tests/ports.rs`.

**Interfaces:**
- Consumes: `Usage.ports`, `PortAsk`, `ronin_core::Rng` (add `ronin-core` to the crate).
- Produces: `pub fn assign(node: &Node, used: &Usage, asks: &[PortAsk], rng: &dyn Rng) -> Result<Vec<AllocatedPortMapping>, String>`. Host networks: the node's `NodeResources.node_networks` addresses, matched by `alias` (empty alias is `default`). Reserved: `ReservedResources.networks.reserved_host_ports` on every address plus each address's own `reserved_ports` (comma list with `a-b` ranges). Static ports fail on collision (`network: port <label>`); dynamic ones are drawn uniformly (Q10) from `min_dynamic_port..=max_dynamic_port` (20000 and 32000 when 0), skipping used, reserved and already assigned ones; a missing host network fails with `network: host network <name>`.

- [ ] Step 1: tests `static_ports_collide_with_used_and_reserved`, `dynamic_ports_avoid_used_reserved_and_each_other` (seeded `SeededRng`), `ranges_in_reserved_ports_parse` (`"22,80-82"`), `host_networks_are_matched_by_alias`, `an_exhausted_range_fails` (range of 2, three asks). Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): port assignment`.

### Task 12: Devices

**Files:** Create `crates/ronin-scheduler/src/devices.rs`; Modify `interp.rs` (device variables); Test `tests/devices.rs`.

**Interfaces:**
- Produces: `interp::resolve_device(target: &str, device: &NodeDeviceResource) -> Option<String>` for `${device.type}`, `${device.vendor}`, `${device.model}` (the resource `name`), `${device.ids}` (comma list of healthy instance IDs), `${device.attr.<key>}` (plain value, Q9); `pub fn assign(node: &Node, used: &Usage, asks: &[DeviceAsk], matcher: &mut Matcher) -> Result<Vec<(String /* task */, AllocatedDeviceResource)>, String>`: a request matches a device group whose type, `vendor/type` or `vendor/type/name` equals its name and whose constraints hold; it takes `count` healthy unused instance IDs, lowest first; failure is `devices: <name>`.

- [ ] Step 1: tests `names_match_type_vendor_and_model`, `only_healthy_unused_instances_count`, `device_constraints_filter_groups`, `count_defaults_to_one_and_must_fit`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): device assignment`.

### Task 13: Scores (provisional, Q1)

**Files:** Create `crates/ronin-scheduler/src/score.rs`; Test `tests/score.rs`.

**Interfaces:**
- Produces: `pub enum Algorithm { Binpack, Spread }`; `pub struct ScoreInput<'a> { pub node: &'a Node, pub fit: &'a Fit, pub algorithm: Algorithm, pub same_group_on_node: usize, pub group_count: i64, pub previous_nodes: &'a [String], pub affinities: &'a [&'a Affinity], pub spreads: &'a [&'a Spread], pub spread_counts: &'a HashMap<String, usize> /* attribute value → live and proposed allocations of the job */, pub region: &'a str }`; `pub fn score(input: &ScoreInput<'_>, matcher: &mut Matcher) -> Scores`; `pub struct Scores(pub IndexMap<&'static str, f64>)` with `final_score(&self) -> f64` = mean of the non-zero scores, 0 when all are zero (consistent with the docs' `alloc status -verbose` example: 0.225, −0.6, 0, 1 → 0.208); scorers, each in `[-1, 1]`:
  - `binpack` = mean(`cpu_after`, `memory_after`) for `Binpack`, `1 −` that for `Spread`;
  - `job-anti-affinity` = −(allocations of the same group on the node, live and proposed) / group count;
  - `node-reschedule-penalty` = −1 when the node is in the rescheduled allocation's `RescheduleTracker` previous nodes, else 0;
  - `node-affinity` = Σ weights of matching job, group and task affinities / Σ |weights| (affinity operators as in `constraint.rs`, with `set_contains_all` and lexical ordering per the affinity docs);
  - `allocation-spread` (Q11) = Σ over spreads of weight × (desired − current)/desired for the node's attribute value (desired from the target percent, or an even share of the values seen when no targets), clipped to `[-1, 1]`, divided by Σ weights.

- [ ] Step 1: tests per scorer with exact values, `final_score_matches_the_documented_example`, `spread_algorithm_inverts_binpack`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): placement scores`.

### Task 14: Selection with node limits

**Files:** Create `crates/ronin-scheduler/src/select.rs`; Test `tests/select.rs`.

**Interfaces:**
- Consumes: Tasks 7–13.
- Produces: `pub struct SchedulerParams { pub algorithm: Algorithm, pub oversubscription: bool, pub node_limit: usize }` with `SchedulerParams::of(cfg: &SchedulerConfiguration, pool: Option<&NodePool>) -> SchedulerParams` (pool overrides, defaults `binpack`, `false`, 100); `pub struct Placement { pub node_id: String, pub cores: Vec<u16>, pub ports: Vec<AllocatedPortMapping>, pub devices: Vec<(String, AllocatedDeviceResource)>, pub scores: Scores }`; `pub fn select<V: ClusterView>(view: &V, job: &Job, group: &TaskGroup, proposed: &[Proposed<'_>], previous: Option<&Allocation>, params: &SchedulerParams, rng: &dyn Rng, metric: &mut AllocMetric) -> Option<Placement>`. Nodes are shuffled with `rng`, then checked in order: feasibility (M1), fit, ports, devices (failures add to `NodesExhausted`, `DimensionExhausted[dim]` and `ClassExhausted[node_class]`), then scored; scoring stops after `limit` fitting nodes, where `limit` is 2 for batch and sysbatch, `max(2, ceil(log2(nodes in pool)))` for service, and `min(group count, node_limit)` when the group, job or tasks have affinities or spreads. The best final score wins; ties keep the earlier node. `ScoreMetaData` lists every scored node, best first.

- [ ] Step 1: tests `the_best_scored_node_wins`, `batch_scores_two_nodes`, `service_scores_log2_nodes`, `affinity_scores_up_to_the_group_count_and_the_limit`, `exhaustion_is_counted_by_dimension_and_class`, `no_fitting_node_returns_none_with_metrics`, `the_same_seed_picks_the_same_node`, `params_take_pool_overrides`. Run → FAIL.
- [ ] Step 2: implement; run the crate's tests and all gates; run `./dev cargo mutants -p ronin-scheduler -j 1` and `./dev cargo xtask mutation-score` (≥ 85 %); update `coverage-baseline.json`.
- [ ] Step 3: commit `feat(scheduler): node selection`.

### M2 Review Focus

- A node with no `NodeResources` (old clients): it fits nothing and is counted as exhausted, never chosen.
- `cores` and `cpu` in one task (invalid per the docs): `Ask` adds both; jobspec validation must reject it, the scheduler does not crash.
- Port range smaller than the asks, or `min_dynamic_port > max_dynamic_port`: placement fails with a dimension, no infinite loop (Task 11, `an_exhausted_range_fails`).
- Affinity weights summing to 0 (only zero weights): `node-affinity` is 0, no division by zero (Task 13).
- `log2` of 0 or 1 node: the limit is 2 (Task 14).

---

## M3: Reconciler

**Goal:** For one job, compute what must happen to its allocations: place, stop, migrate, update in place or destructively, place canaries, mark disconnected, settle reconnects, reschedule now or later (SCH-001), with the `DesiredUpdates` counts per group. Pure: no placement (M4 does that with M2's `select`).

**Behaviour sources (public docs):** `reschedule`, `disconnect`, `update`, `migrate`, `group` blocks; runtime variables (`NOMAD_ALLOC_INDEX`: "From 0 to (count − 1)", may be reused by canaries); `job stop`, `alloc stop`, `job eval -force-reschedule` commands. Facts used:
- reschedule: service defaults `delay 30s, exponential, max_delay 1h, unlimited`; batch defaults `attempts 1, interval 24h, delay 5s, constant`; `delay_function` `constant`, `exponential` (doubles), `fibonacci` (sum of the two previous: 5s, 5s, 10s, 15s, 25s); `max_delay` caps exponential and fibonacci; disabled by `attempts = 0` without `unlimited`; a failed allocation is one whose task failed; not for `system`/`sysbatch`; drained allocations migrate and lost ones are replaced, both ignoring the reschedule block;
- disconnect: no block or `lost_after = 0` → allocations on a missed-heartbeat node are lost and replaced; `lost_after > 0` → `unknown`, replaced at once when `replace` (default true), and that replacement obeys the reschedule block; on reconnect one of the pair is kept by `reconcile` (`best_score` default, `keep_original`, `keep_replacement`, `longest_running`), the other stopped;
- update: `max_parallel` allocations of a group updated destructively at a time, in-place updates all at once, `max_parallel = 0` forces updates without a deployment; `canary` places that many new allocations without stopping old ones; promotion then rolls the rest at `max_parallel`; a failed deployment stops new placements;
- `-force-reschedule` places failed allocations past their limit and delayed ones now, if the group reschedules at all; `alloc stop` stops and reschedules per policy.

### M3 Open Questions

- **Q12:** which job changes are destructive is not documented. M3: a group is updated in place when only its `count`, `update`, `reschedule`, `migrate`, `scaling`, `meta`, `shutdown_delay` and `services` changed (and the job's `meta`, `priority`, `update`, `reschedule`); any other change to the group, its tasks or the job's placement fields (`datacenters`, `node_pool`, `constraints`, `affinities`, `spreads`) is destructive. All in `update.rs`.
- **Q13:** allocation names are documented only as "derived from the job name, task group name, and allocation index". M3 uses `<job>.<group>[<index>]`.
- **Q14:** which allocations go when count shrinks is not documented. M3 stops the highest indexes first.
- **Q15:** when a failed allocation "failed" is not documented: M3 uses the latest task `finished_at`, else the allocation's `modify_time`. Whether `alloc stop` consumes a reschedule attempt is not documented: M3 places its replacement at once and records the attempt.
- **Q16:** the status a deployment gets when a newer job version replaces it is not documented (memory: protocol gaps). M3 reports `cancel: Some(id)` and leaves the status to the writer.
- **Q17:** `prevent_reschedule_on_lost`, `stop_after_client_disconnect` and `max_client_disconnect` are not on the current docs pages. M3 reads `max_client_disconnect` as `lost_after` when there is no `disconnect` block (as the heartbeats already do) and ignores the other two until documented.
- **Q18:** count changes during a deployment are not documented. M3 places or stops at the new count with the job's current version and keeps the deployment's other rules.

### Task 15: Allocation names and indexes

**Files:** Create `crates/ronin-scheduler/src/names.rs`; Test `tests/names.rs`.

**Interfaces:**
- Produces: `pub fn alloc_name(job_id: &str, group: &str, index: usize) -> String` (`<job>.<group>[<index>]`, Q13); `pub fn alloc_index(name: &str) -> Option<usize>`; `pub struct Indexes` with `Indexes::of<'a>(names: impl Iterator<Item = &'a str>) -> Indexes`, `next(&mut self) -> usize` (lowest index not in use, then marks it used), `highest(&self, n: usize) -> Vec<usize>` (the `n` highest in use, for scale-down, Q14).

- [ ] Step 1: tests `names_have_the_job_group_and_index`, `indexes_parse_back_and_garbage_does_not`, `next_fills_gaps_lowest_first`, `highest_picks_the_top_indexes`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): allocation names and indexes`.

### Task 16: Sorting a group's allocations

**Files:** Create `crates/ronin-scheduler/src/classify.rs`; Test `tests/classify.rs`.

**Interfaces:**
- Consumes: `ClusterView`, `alloc::is_live`.
- Produces: `pub struct Sets<'a> { pub untainted: Vec<&'a Allocation>, pub migrate: Vec<&'a Allocation>, pub lost: Vec<&'a Allocation>, pub disconnecting: Vec<&'a Allocation>, pub reconnecting: Vec<&'a Allocation>, pub failed: Vec<&'a Allocation>, pub complete: Vec<&'a Allocation>, pub ignore: Vec<&'a Allocation> }`; `pub fn classify<'a, V: ClusterView>(view: &V, group: &TaskGroup, allocs: &[&'a Allocation]) -> Sets<'a>`. Rules, in order: desired not `run` → `ignore`; client `complete` → `complete`; client `failed`, or desired transition `reschedule` / `force_reschedule` → `failed` (unless `next_allocation` is set: already replaced → `ignore`); client `unknown` on a node that is `ready` → `reconnecting`; on a node that is gone or `down`, or client `lost` → `lost`; on a `disconnected` node with `lost_after > 0` (or `max_client_disconnect`, Q17) and client `running`/`pending` → `disconnecting`, and with client `unknown` → `untainted` (still waiting); on a `disconnected` node without `lost_after` → `lost`; desired transition `migrate` → `migrate`; otherwise `untainted`.

- [ ] Step 1: tests, one per set, `classification_follows_the_documented_states` (table over node status × client status × transitions × disconnect config), `replaced_failures_are_not_failed_again`, `allocations_on_missing_nodes_are_lost`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): classify a group's allocations`.

### Task 17: Reschedule policy

**Files:** Create `crates/ronin-scheduler/src/reschedule.rs`; Test `tests/reschedule.rs`.

**Interfaces:**
- Produces: `pub struct Policy { pub attempts: u32, pub interval: Duration, pub delay: Duration, pub function: DelayFunction, pub max_delay: Duration, pub unlimited: bool }`, `pub enum DelayFunction { Constant, Exponential, Fibonacci }`; `Policy::of(group: &TaskGroup, job_type: &str) -> Option<Policy>` (the group's `reschedule_policy`, else the documented default for `service` or `batch`; `None` for `system`, `sysbatch`, and for a disabled policy); `pub enum Reschedule { Now, Later(Timestamp), Never }`; `pub fn decide(alloc: &Allocation, policy: &Policy, now: Timestamp) -> Reschedule` — attempts are the `RescheduleTracker` events within `interval` before now (unlimited ignores them); the next delay is the function applied to the number of previous events (exponential `delay × 2^n`, fibonacci over the event sequence, capped by `max_delay`; constant `delay`); due at failure time (Q15) + delay; `force_reschedule` → `Now` whenever a policy exists.

- [ ] Step 1: tests `defaults_follow_the_job_type`, `system_and_disabled_never_reschedule`, `delays_grow_per_function` (constant 5s; exponential 30s, 60s, 120s … capped at 1h; fibonacci 5s, 5s, 10s, 15s, 25s), `attempts_count_only_inside_the_interval`, `unlimited_ignores_attempts`, `due_reschedules_are_now_and_others_later`, `force_reschedule_skips_delay_and_limit`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): reschedule policy`.

### Task 18: In-place or destructive updates

**Files:** Create `crates/ronin-scheduler/src/update.rs`; Test `tests/update.rs`.

**Interfaces:**
- Produces: `pub enum Change { None, InPlace, Destructive }`; `pub fn change(old: &Job, new: &Job, group: &str) -> Change`: `None` when the allocation's job version equals the job's; `InPlace` or `Destructive` per Q12, comparing the group (by name; a group missing in the old job is `Destructive`) with the in-place fields cleared, and the job's placement fields.

- [ ] Step 1: tests `same_version_is_no_change`, `count_update_and_meta_are_in_place`, `task_and_placement_changes_are_destructive` (table: task config, resources, driver, group network, job datacenters, job constraint), `a_new_group_is_destructive`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): update kinds`.

### Task 19: Reconnecting allocations

**Files:** Create `crates/ronin-scheduler/src/reconnect.rs`; Test `tests/reconnect.rs`.

**Interfaces:**
- Produces: `pub enum Keep { Original, Replacement }`; `pub fn keep(original: &Allocation, replacement: &Allocation, strategy: &str) -> Keep`: `keep_original`; `keep_replacement`; `longest_running` (earliest `started_at` of its tasks still running, ties keep the original); `best_score` and unknown strategies (the default): the higher `norm_score` of the allocation's own node in its `Metrics.ScoreMetaData`, ties and missing scores keep the original.

- [ ] Step 1: tests `each_strategy_keeps_its_choice`, `missing_scores_keep_the_original`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): reconnect choice`.

### Task 20: Rollouts and deployments

**Files:** Create `crates/ronin-scheduler/src/rollout.rs`; Test `tests/rollout.rs`.

**Interfaces:**
- Produces: `pub struct Rollout { pub canaries: usize /* to place now */, pub destructive: usize /* old allocations to replace now */, pub needs_deployment: bool }`; `pub fn plan(group: &TaskGroup, update: &UpdateStrategy, old: usize /* live allocations of older versions needing a destructive update */, new_placed: usize, new_unhealthy: usize, canaries_placed: usize, deployment: Option<&DeploymentState>, deployment_failed: bool) -> Rollout`. `max_parallel = 0`: everything now, no deployment. A failed deployment: nothing. Canaries wanted and not promoted: place `canary − canaries_placed`, no destructive updates. Otherwise destructive `min(old, max_parallel − new_unhealthy)`. `needs_deployment` when the group has a positive `max_parallel` and something changes (destructive updates or canaries).

- [ ] Step 1: tests `max_parallel_zero_replaces_everything`, `canaries_come_first_and_block_the_rest`, `promotion_rolls_max_parallel_at_a_time`, `unhealthy_new_allocations_hold_the_rollout`, `a_failed_deployment_stops_placing`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): rollout pacing`.

### Task 21: The job reconciler

**Files:** Create `crates/ronin-scheduler/src/reconcile.rs`; Test `tests/reconcile.rs`.

**Interfaces:**
- Consumes: Tasks 15–20, `ClusterView`.
- Produces:
  ```rust
  pub struct Place { pub group: String, pub name: String, pub index: usize, pub canary: bool, pub previous: Option<String> /* the allocation it replaces */, pub reschedule: bool /* counts as a reschedule attempt */ }
  pub enum StopReason { JobStopped, Shrink, Destructive, Migrate, Lost, ReconnectLoser, Canceled }
  pub struct Stop { pub alloc_id: String, pub reason: StopReason, pub lost: bool /* client status becomes lost */ }
  pub struct Delayed { pub alloc_id: String, pub at: Timestamp }
  pub struct NewDeployment { pub groups: IndexMap<String, DeploymentState> }
  pub struct Reconciled { pub place: Vec<Place>, pub stop: Vec<Stop>, pub in_place: Vec<String>, pub disconnect: Vec<String> /* client status becomes unknown */, pub reconnect: Vec<String>, pub delayed: Vec<Delayed>, pub deployment: Option<NewDeployment>, pub cancel_deployment: Option<String>, pub desired: IndexMap<String, DesiredUpdates> }
  pub fn reconcile<V: ClusterView>(view: &V, job: Option<&Job>, namespace: &str, job_id: &str, deployment: Option<&Deployment>, now: Timestamp) -> Reconciled
  ```
  Order per group: a missing or stopped job stops every live allocation (`JobStopped`); lost → stop as lost + place a replacement (no reschedule attempt); disconnecting → `disconnect`, plus a replacement when `replace`; reconnecting → keep one of each pair (Task 19), stop the other (`ReconnectLoser`), `reconnect` the kept original; migrate → stop + place (`previous` set); failed → per `decide`: `Now` places a replacement (`reschedule: true`), `Later` adds `Delayed`, `Never` ignores; then updates: `InPlace` → `in_place`, destructive ones paced by Task 20 (stop + place with `previous`, canaries placed with `canary: true`); then count: batch counts complete allocations as done, service does not; place up to `count` with the lowest free indexes, stop the highest indexes above it (`Shrink`). A deployment of an older job version is canceled (`cancel_deployment`, Q16); a new one is created when Task 20 says so. `desired` counts each decision in the matching `DesiredUpdates` field.

- [ ] Step 1: tests (each asserts `Reconciled` and `desired`): `a_new_job_places_count_allocations`, `a_stopped_or_purged_job_stops_everything`, `scaling_up_fills_gaps_and_down_stops_the_highest`, `lost_allocations_are_replaced_without_an_attempt`, `disconnected_allocations_go_unknown_and_get_a_replacement`, `reconnects_keep_one_of_each_pair`, `migrations_stop_and_replace`, `failures_reschedule_now_or_later_or_never`, `in_place_updates_touch_every_allocation`, `destructive_updates_roll_with_a_deployment`, `canaries_wait_for_promotion`, `a_newer_version_cancels_the_old_deployment`, `batch_counts_completed_allocations`. Run → FAIL.
- [ ] Step 2: implement; run the crate's tests, all gates, `./dev sh -c 'CARGO_TARGET_DIR=/cache/target-mutants cargo mutants -p ronin-scheduler --no-shuffle -j 1'` and `./dev cargo xtask mutation-score` (≥ 85 %); update `coverage-baseline.json`.
- [ ] Step 3: commit `feat(scheduler): job reconciler`.

### M3 Review Focus

- The job is stopped while a deployment runs: everything stops, the deployment is canceled, nothing is placed (Task 21).
- `count = 0`: every live allocation stops (`Shrink`), no placement, no deployment (Task 21).
- An allocation whose node no longer exists (garbage-collected): lost and replaced, not kept forever (Task 16, `allocations_on_missing_nodes_are_lost`).
- A failed allocation already replaced (`next_allocation` set) is not rescheduled again on the next evaluation (Task 16, `replaced_failures_are_not_failed_again`).
- Two live allocations with the same name (index collision after a reconnect or a canary): count is still met by live allocations, not by distinct names; the extra one is stopped as `Shrink` (Task 21).

---

## M4: Generic scheduler (`service`, `batch`)

**Goal:** One function that runs an evaluation for a `service` or `batch` job end to end: reconcile (M3), place every new allocation with `select` (M2), and return ronin's own `Plan` plus the evaluation's outcome (status, `FailedTGAllocs`, `QueuedAllocations`, blocked-evaluation data, delayed follow-ups, `job plan` annotations). Still pure (SCH-007): no IDs, no clock, no writes; the server (M7) turns the plan into allocations and Raft writes.

**Behaviour sources (public docs):** `nomad eval status` / `eval list` (statuses `pending`, `complete`, `failed`, `blocked`, `canceled`; "Failed Placements" per task group with the placement metrics; queued allocations), `nomad job plan` (`DesiredTGUpdates` annotations), job `all_at_once`, group `ephemeral_disk.sticky` ("best-effort attempt to place the updated allocation on the same machine"), scheduling concepts page (blocked evaluations are re-run when cluster capacity changes; evaluations reference the plan).

### M4 Open Questions

- **Q19:** the `DesiredDescription` strings of stopped allocations are not in any fixture. M4 keeps them in one function, `stop_description(StopReason) -> &'static str`, with provisional English text; the protocol team supplies the real strings.
- **Q20:** how many placements a group attempts after its first failure is not documented. M4 stops placing that group after the first failure and counts the rest as `CoalescedFailures` of that group's one `AllocMetric` (the docs show one metric block per group with "failed to place N allocations").
- **Q21:** how delayed reschedules are batched into follow-up evaluations is not documented. M4 makes one follow-up per distinct `at`, listing its allocations.
- **Q22:** `QueuedAllocations` counts, per group of the job, the placements the reconciler asked for that were not placed (canaries included); groups with nothing queued are present with 0.
- **Q23:** `ClassEligibility` semantics: M4 maps each computed class the feasibility phase checked for a failed group to whether any node of that class passed the class checks; `EscapedComputedClass` is true when a failed group has a constraint on a unique attribute (Task 1's `is_unique`).
- **Q24:** `AllocMetric.AllocationTime` is a duration Nomad measures with a clock; SCH-007 forbids clocks, so M4 leaves it 0 and M7 fills it.

### Task 22: Plan overlay view

**Files:** Create `crates/ronin-scheduler/src/overlay.rs`; Test `tests/overlay.rs`.

**Interfaces:**
- Consumes: `ClusterView`.
- Produces: `pub struct Overlay<'v, V> { … }` implementing `ClusterView`; `Overlay::new(inner: &'v V) -> Self`; `stop(&mut self, alloc_id: &str)` (the allocation disappears from `allocs_by_node` and `allocs_by_job`, so its resources, ports and `distinct_*` count are free for later placements in the same plan); `only(&self, node_id: &str) -> Overlay<'v, V>` (a copy whose `nodes()` yields just that node, for sticky placement; `node()` still finds every node). Everything else delegates.

- [ ] Step 1: tests `stopped_allocations_vanish_from_both_indexes`, `only_restricts_the_node_list`, `everything_else_delegates`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): plan overlay view`.

### Task 23: Class eligibility from selection

**Files:** Modify `crates/ronin-scheduler/src/feasible.rs`, `crates/ronin-scheduler/src/select.rs`; Test `tests/feasible.rs`, `tests/select.rs`.

**Interfaces:**
- Produces: `Feasibility::class_eligibility(&self) -> IndexMap<String, bool>` (per computed class checked: `true` when any datacenter's class result was `Ok`; classes in first-seen order); `pub fn escapes(job: &Job, group: &TaskGroup) -> bool` in `feasible.rs` (a job, group or task constraint uses a unique target); `pub fn select_tracked<…>(same parameters as select, eligibility: &mut IndexMap<String, bool>) -> Option<Placement>` merging each class's eligibility with OR; `select` keeps its signature and delegates.

- [ ] Step 1: tests `class_eligibility_is_true_when_any_node_of_the_class_passes`, `classes_failing_everywhere_are_ineligible`, `unique_constraints_escape_the_class`, `select_tracked_reports_the_classes_it_saw` (two classes, one filtered by a constraint → `{a: true, b: false}`). Run → FAIL.
- [ ] Step 2: implement; run → PASS (existing `select` tests unchanged). Commit `feat(scheduler): class eligibility`.

### Task 24: Plan and outcome types

**Files:** Create `crates/ronin-scheduler/src/plan.rs`; Test `tests/plan.rs`.

**Interfaces:**
- Consumes: `reconcile::{Place, StopReason, NewDeployment}`, `select::Placement`.
- Produces:
  ```rust
  pub struct PlannedAlloc { pub place: Place, pub placement: Placement, pub metric: AllocMetric, pub in_deployment: bool }
  pub struct PlannedStop { pub alloc_id: String, pub node_id: String, pub reason: StopReason, pub lost: bool, pub description: &'static str }
  pub struct FollowUp { pub at: i64, pub alloc_ids: Vec<String> }
  pub struct Plan { pub eval_id: String, pub priority: i64, pub job_version: Option<u64>, pub all_at_once: bool, pub stop: Vec<PlannedStop>, pub place: Vec<PlannedAlloc>, pub in_place: Vec<String>, pub disconnect: Vec<String>, pub reconnect: Vec<String>, pub deployment: Option<NewDeployment>, pub cancel_deployment: Option<String>, pub annotations: Option<PlanAnnotations> }
  pub enum EvalStatus { Complete, Failed }   // wire strings via as_str(): "complete", "failed"
  pub struct Blocked { pub class_eligibility: IndexMap<String, bool>, pub escaped_computed_class: bool }
  pub struct Outcome { pub status: EvalStatus, pub status_description: String, pub failed_tg_allocs: IndexMap<String, AllocMetric>, pub queued: IndexMap<String, i64>, pub blocked: Option<Blocked>, pub followups: Vec<FollowUp> }
  pub fn stop_description(reason: StopReason) -> &'static str   // Q19, provisional
  impl Plan { pub fn is_empty(&self) -> bool }                 // nothing to write
  ```
- [ ] Step 1: tests `eval_statuses_have_their_wire_strings`, `every_stop_reason_has_a_description` (non-empty, distinct), `an_empty_plan_is_empty` (any one list non-empty → not empty; annotations alone keep it empty). Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): plan and outcome types`.

### Task 25: Placing the reconciler's allocations

**Files:** Create `crates/ronin-scheduler/src/place.rs`; Test `tests/place.rs`.

**Interfaces:**
- Consumes: Tasks 22–24, `select::{select_tracked, SchedulerParams, Placement}`, `distinct::Proposed`, `capacity::Usage`, `random::Random`.
- Produces: `pub struct Placed { pub allocs: Vec<PlannedAlloc>, pub failed: IndexMap<String, AllocMetric>, pub queued: IndexMap<String, i64>, pub eligibility: IndexMap<String, bool>, pub escaped: bool }`; `pub fn place_all<V: ClusterView>(view: &Overlay<'_, V>, job: &Job, places: &[Place], tracked: &dyn Fn(&str) -> bool /* group is in a deployment */, params: &SchedulerParams, rng: &dyn Random) -> Placed`.
- Rules: in order of `places`; each call gets a fresh `AllocMetric` (it becomes the allocation's `Metrics`); placed allocations add to the planned `Usage` of their node and to `Proposed`; `previous` is looked up in the view and passed to `select_tracked` (reschedule penalty); with `ephemeral_disk.sticky` and a previous allocation, first try `select_tracked` on `view.only(previous.node_id)` and fall back to all nodes (the fallback's metric is the one kept); a group's first failure records its metric in `failed`, later places of that group are not tried and add 1 to its `coalesced_failures` (Q20); `queued[group]` counts unplaced (Q22, every job group present); `eligibility`/`escaped` only from failed groups (Q23).

- [ ] Step 1: tests `placements_take_capacity_from_later_ones` (two nodes of 1000 MHz, three asks of 600 MHz → two placed on different nodes, one failed), `failures_coalesce_per_group` (count 4, no node fits → `failed["g"].coalesced_failures == 3`, `queued["g"] == 4`), `distinct_hosts_sees_planned_placements`, `sticky_disks_prefer_the_previous_node`, `sticky_falls_back_when_the_previous_node_is_full`, `rescheduled_allocations_avoid_their_previous_node` (penalty: equal nodes → the other one), `eligibility_comes_only_from_failed_groups`, `canaries_are_tracked_by_the_deployment` (`in_deployment` from `tracked`). Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): place reconciled allocations`.

### Task 26: The generic scheduler

**Files:** Create `crates/ronin-scheduler/src/generic.rs`; Test `tests/generic.rs`.

**Interfaces:**
- Consumes: Tasks 22–25, `reconcile::reconcile`.
- Produces:
  ```rust
  pub struct EvalInput<'a> { pub eval: &'a Evaluation, pub job: Option<&'a Job>, pub deployment: Option<&'a Deployment>, pub params: SchedulerParams, pub now: i64 }
  pub enum Unsupported { JobType(String) }      // system / sysbatch / unknown: M5
  pub fn process<V: ClusterView>(view: &V, input: &EvalInput<'_>, rng: &dyn Random) -> Result<(Plan, Outcome), Unsupported>
  ```
- Rules: job type from the job, else the evaluation (`service`, `batch`; `""` is `service`); reconcile with `eval.namespace`/`eval.job_id`; every stop goes into an `Overlay` before placing and into `plan.stop` with the allocation's node and `stop_description`, except destructive and migrate stops with a replacement: those are applied only while their replacement is placed and enter `plan.stop` only when it was placed (final review C1; replacements are placed before fresh placements, I1); a group is tracked by a deployment when the plan creates one for it or the running deployment of the job's version has it; delayed reschedules become `followups` (Q21) in time order; `annotations` only when `eval.annotate_plan` (`desired_tg_updates` from the reconciler); `status` is `Complete` even with failed placements (they go to `failed_tg_allocs` and `blocked`), `Failed` only for an unsupported type (returned as `Err`, the caller writes the status); `blocked` is `Some` exactly when some group failed.

- [ ] Step 1: tests `a_new_service_job_is_placed_and_complete`, `a_stopped_job_plans_only_stops`, `failed_placements_block_with_class_eligibility`, `destructive_updates_reuse_freed_capacity` (a node full with the old version: the replacement lands on the same node), `delayed_reschedules_become_followups`, `plan_annotations_only_when_asked`, `system_jobs_are_unsupported`, `same_seed_same_plan` (SCH-004 hook: two runs with `Seeded::new(7)` give equal plans; seed 8 may differ), `batch_jobs_do_not_replace_completed_allocations`. Run → FAIL.
- [ ] Step 2: implement; run the crate's tests and all gates, the mutation run (≥ 85 %) and update `coverage-baseline.json`.
- [ ] Step 3: commit `feat(scheduler): generic scheduler`.

### M4 Review Focus

- A destructive update on a full cluster: the old allocation's resources are free for its replacement in the same plan, so the update does not fail for lack of capacity (Task 26, `destructive_updates_reuse_freed_capacity`).
- Several placements in one plan on one node: ports, cores, devices and memory are not handed out twice (Task 25, `placements_take_capacity_from_later_ones`; ports/devices go through the planned `Usage`).
- A group that cannot be placed while another can: the other group's allocations are still planned, the evaluation is `complete`, and only the failing group appears in `FailedTGAllocs`, `QueuedAllocations` and the blocked data (Tasks 25, 26).
- A purged job (`job: None`) with a running deployment: the plan stops everything, cancels the deployment and places nothing; no panic on the missing job (Task 26).
- The same seed gives the same plan (SCH-004 test hook); nothing in placement iterates a `HashMap` in a way that leaks into the plan's order (Task 26, `same_seed_same_plan`).

## M5: System schedulers (`system`, `sysbatch`)

**Goal:** `process` also runs `system` and `sysbatch` evaluations: one allocation of each group on every node that takes the job, with the same plan, overlay, placement and outcome machinery as M4. Still pure (SCH-007).

**Behaviour sources (public docs):** schedulers page ("run on all clients that meet the job's constraints"; node pools: "system jobs run on all nodes of the pool used by the job"; "also invoked when clients join the cluster or transition into the ready state"; sysbatch "run to completion on all clients", "once a task exits successfully it is not restarted on that client", "system jobs do not have rescheduling"), `reschedule` ("does not apply to `system` or `sysbatch` jobs"), `migrate` ("Only service jobs with a count greater than 1"), `node drain` (system allocations "drained last … stopped but not replaced"; `-ignore-system`), `update` (`max_parallel`; `stagger` "delay between each set of `max_parallel` updates when updating system jobs … equivalent to `min_healthy_time`"; in-place updates "performed all at once").

**Architecture:** M3's `Place` gains a node pin; M4's `place_all` places a pinned allocation on its node only and keeps trying a group's other nodes after a failure. A new system reconciler (`system.rs`) returns M3's `Reconciled`, so `process` keeps one tail (deferred stops, overlay, placing, planned stops, outcome) for every job type.

### M5 Open Questions

- **Q25 (needs the user or the protocol team):** the current (2.1) `update` docs describe canaries for system jobs as a percentage of feasible nodes, which implies system deployments; whether 2.0.7 has them is not documented. M5 creates no deployment for `system`/`sysbatch` and ignores `canary`: per group at most `max_parallel` destructive updates per evaluation (`max_parallel` 0 or no `update` block: all), the rest become one follow-up at `now + stagger` (`min_healthy_time` when `stagger` is 0). Deployments for system jobs, if 2.0.7 has them, are a later task.
- **Q26:** the 2.1 docs allow `count > 1` for `sysbatch` groups ("potentially on a node that has already run another instance"); 2.0.7 is not documented. M5 places one allocation per group per node for both types; `count = 0` places none and stops the group's allocations.
- **Q27:** nodes that are ineligible or draining keep their system allocations (the drainer stops them, `-ignore-system`) and get no new ones. A node that is down or gone, or disconnected without a `disconnect` block, loses its allocations (stop, lost) with no replacement; a disconnected node with one follows M3's disconnect and reconnect rules (Task 16's `classify`).
- **Q28:** an allocation on a node that no longer passes its group's pool, datacenter, driver, constraint or host-volume checks stops (`StopReason::NodeInfeasible`), from "run on all clients that meet the job's constraints". Readiness and `distinct_*` are not rechecked for running allocations.
- **Q29:** `system` replaces a failed or complete allocation on its node (no reschedule policy, no penalty); `sysbatch` never replaces a failed allocation (its `restart` block handles failures) and does not run again where an allocation of the current version completed; a node whose allocation completed under an older version runs the new one.
- **Q30:** a node that fails a group's feasibility checks is not a target and not a failure; only a target node without room is a failed placement (`FailedTGAllocs`, `QueuedAllocations`, blocked data as in M4).
- **Q31:** every system allocation is named `<job>.<group>[0]`.

### Task 27: Pinned placements

**Files:** Modify `crates/ronin-scheduler/src/reconcile.rs` (`Place`), `src/place.rs`; Test `tests/place.rs` (and the `Place` literals in `tests/plan.rs`).

**Interfaces:**
- Produces: `Place.node: Option<String>` ("the node it must run on; system schedulers"), `None` everywhere in M3. In `place_all`, a pinned place selects on `view.only(node)` with no sticky step and no fallback; a pinned place is tried even after its group failed (each node is independent), and its failures add to the group's one failed metric as `coalesced_failures` like Q20. Unpinned places keep M4's rules.

- [ ] Step 1: tests `pinned_places_go_to_their_node_only` (two nodes, place pinned to `n2` → on `n2`, also when `n1` scores higher), `a_full_node_does_not_stop_the_groups_other_nodes` (three pinned places, middle node full → two placed, `failed["g"].coalesced_failures == 0`, `queued["g"] == 1`; a fourth pinned to a second full node → `coalesced_failures == 1`). Run → FAIL (no field).
- [ ] Step 2: implement; add `node: None` to every `Place` literal; run the crate's tests → PASS. Commit `feat(scheduler): pinned placements`.

### Task 28: Admitting a running allocation's node

**Files:** Modify `crates/ronin-scheduler/src/feasible.rs`; Test `tests/feasible.rs`.

**Interfaces:**
- Produces: `Feasibility::admits(&mut self, node: &Node) -> bool`: pool, datacenter, driver, class and unique constraints and host volumes as in `check`, without the readiness and `distinct_*` steps; uses the class cache, and does not touch the metric.

- [ ] Step 1: tests `admits_ignores_readiness` (ineligible, draining and `initializing` nodes that match → true), `admits_rejects_a_failed_constraint`, `admits_ignores_distinct_constraints` (`distinct_hosts` with a job allocation already on the node → true), `admits_leaves_the_metric_alone`. Run → FAIL.
- [ ] Step 2: implement (split `run` so `check` = readiness + shared part + distinct); run → PASS. Commit `feat(scheduler): admit running allocations`.

### Task 29: The system reconciler

**Files:** Create `crates/ronin-scheduler/src/system.rs`; Modify `src/reconcile.rs` (`StopReason::NodeInfeasible`), `src/plan.rs` (its description, provisional: "node no longer meets the job's constraints"); Test `tests/system.rs`, `tests/plan.rs` (add the variant to `every_stop_reason_has_a_description`).

**Interfaces:**
- Consumes: Task 27's `Place.node`, Task 28's `admits`, `classify::classify`, `update::change`, `names::alloc_name`, `alloc::is_live`.
- Produces: `pub fn reconcile_system<V: ClusterView>(view: &V, job: Option<&Job>, namespace: &str, job_id: &str, sysbatch: bool, now: i64) -> Reconciled` (never sets `deployment`; `cancel_deployment` only as M3 does for a stopped job).
- Rules, per group, with allocations sorted by `classify` and one `Feasibility` (no proposed) for target checks:
  1. Job stopped or purged: stop every live allocation (`JobStopped`). Group gone or `count == 0`: stop its live allocations (`Shrink`).
  2. Lost → stop (`Lost`, lost); disconnecting → `disconnect`; reconnecting → `reconnect`; migrate is treated as untainted (Q27); ignore → nothing.
  3. Untainted, migrate, disconnecting and reconnecting allocations hold their node. On a node that does not `admits` the group: stop (`NodeInfeasible`). A second one of the group on a node: stop it (`Shrink`), keeping the newest version, then the highest `create_index`.
  4. A held allocation of an older version: `change` → `InPlace` into `in_place`; `Destructive` → stop (`Destructive`) plus a `Place` pinned to its node with `previous`, at most `max_parallel` per group (Q25), the rest into `delayed` at `now + stagger` (or `min_healthy_time`).
  5. Every node of `view.nodes()` where the group holds nothing and `check` passes is a target. System: a failed or complete allocation there becomes `previous` (Q29). Sysbatch: a complete allocation of the current version, or a failed one of any version, means no target. Each target gets a `Place` pinned to it, named `alloc_name(job_id, group, 0)`, `canary: false`, `reschedule: false`.
  6. `desired` counts `place`, `stop`, `in_place_update`, `destructive_update`, `ignore` (held and unchanged, or waiting), `disconnect` and `reconnect` per group, as M3 does.

- [ ] Step 1: tests `every_ready_node_gets_one_allocation`, `a_new_node_gets_the_system_job` (existing allocations untouched, one place pinned to the new node), `ineligible_and_draining_nodes_keep_their_allocations` (no stop, no place), `down_nodes_lose_their_allocations_without_replacement`, `allocations_on_nodes_that_no_longer_match_stop`, `nodes_outside_the_pool_or_datacenters_get_nothing`, `a_stopped_job_stops_everything`, `zero_count_groups_stop`, `duplicates_on_one_node_stop`, `destructive_updates_are_paced_by_max_parallel` (4 nodes, `max_parallel = 1`, `stagger = 30s` → 1 stop + 1 pinned replacement, 3 delayed at `now + 30s`), `in_place_updates_happen_all_at_once`, `system_replaces_failed_allocations_on_their_node`, `sysbatch_does_not_rerun_completed_allocations`, `sysbatch_reruns_after_a_job_update`, `allocation_names_use_index_zero`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): system reconciler`.

### Task 30: `process` runs system jobs

**Files:** Modify `crates/ronin-scheduler/src/generic.rs` (module docs: "every scheduler"), `src/lib.rs`; Test `tests/system.rs`, `tests/generic.rs` (`system_jobs_are_unsupported` becomes `unknown_job_types_are_unsupported`).

**Interfaces:**
- Consumes: Task 29.
- Produces: `process` accepts `system` and `sysbatch` (job type, else the evaluation's); `Unsupported::JobType` only for other types. For them it calls `reconcile_system(…, kind == "sysbatch", now)`, `tracked` is always false, and the rest (deferred destructive stops, overlay, `place_all`, `planned_stops`, follow-ups, blocked data, annotations) is M4's.

- [ ] Step 1: tests in `tests/system.rs`: `a_system_job_is_placed_on_every_node_and_complete`, `a_full_node_is_a_failed_placement` (`failed_tg_allocs["g"]`, `queued["g"] == 1`, `blocked` is `Some`; a node filtered by a constraint is neither), `an_unplaceable_system_update_keeps_the_old_allocation` (C1 rule through the pinned path), `system_updates_reuse_their_node` (node full with the old version → replacement on it), `paced_updates_become_a_followup`, `system_plans_create_no_deployment`, `same_seed_same_system_plan`; in `tests/generic.rs`: `unknown_job_types_are_unsupported` (`"foo"`). Run → FAIL.
- [ ] Step 2: implement; run the crate's tests and all gates, the mutation run on the M5 files (≥ 85 %), update `coverage-baseline.json`. Commit `feat(scheduler): system and sysbatch schedulers`.

### M5 Review Focus

- One node without room for a system job: the other nodes are still placed, and only that node is a failed placement (Task 27, `a_full_node_does_not_stop_the_groups_other_nodes`; Task 30, `a_full_node_is_a_failed_placement`).
- A node that is ineligible or draining: its system allocation keeps running and nothing new is placed there; a down node's allocation stops as lost and is not placed elsewhere (Task 29).
- A node whose attributes change so a constraint no longer matches: the allocation stops; a node that merely is not ready does not count as a mismatch (Tasks 28, 29).
- A destructive system update on a full node: the replacement uses the old allocation's room, and when it still does not fit, the old allocation keeps running (Task 30).
- A `sysbatch` job that finished on a node is not run again there until the job changes (Task 29).

## M7: Server wiring

**Goal:** Scheduler workers run evaluations end to end: a `Processor` reads the snapshot, runs `process` (M4/M5), turns the `Plan` into allocations, submits it to the leader's plan queue, where the plan applier re-checks it against the latest state (STS-4) and partially rejects what no longer fits; the worker retries on a refreshed snapshot and writes the evaluation's outcome. `job plan` runs the same scheduler without writing (SCH-006, minus the diff).

**What stays blocked:** committing through Raft needs the FSM message types (memory: protocol gaps). Like the drainer, GC and deployment watcher, the leader puts plan results and evaluation writes into its `Outbox` with a commit ticket; whoever applies the outbox reports the commit with `Leader::committed(ticket, index)`. M7's end-to-end test plays that writer by applying the outbox to a `StateStore`.

**Behaviour sources (public docs):** how-scheduling-works ("the scheduler submits the plan to the leader which adds the plan to the plan queue"; "provides priority ordering"; "partial or complete rejections of a plan"; "creates allocations when there is no conflict and otherwise informs the scheduler of a failure in the plan result"; the scheduler may "explore alternate plans if the previous plan was partially or completely rejected"); metrics reference (`plan for node rejected`, reason example "reserved port collision"; `nomad.plan.outstanding_apply` "should be close to 0"); evaluations API samples (blocked evaluation: status `blocked`, `TriggeredBy` `queued-allocs`, `StatusDescription` "created to place remaining allocations", `PreviousEval` back to the original, whose `BlockedEval` points forward); job plan API and command (`Annotations.DesiredTGUpdates`, `FailedTGAllocs`, `JobModifyIndex` "of the server side version of this job"); the recorded `plan-scale-up` fixture in `fixtures/api/recorded/jobs.json`.

### M7 Open Questions

- **Q32:** the `job plan` `Diff` (field-level rules, `forces create` annotations, the `Updates` map) is documented only by samples. M7 returns `Diff: null`; M9 builds it from the fixture and the docs' samples, with the rest provisional (Q55–Q60).
- **Q33:** `job plan` schedules the submitted job as the next version (stored version + 1) when it differs from the stored job in any field registration does not set itself (`Version`, the indexes, `Status`, `StatusDescription`, `Stable`, `SubmitTime`), otherwise as the stored version; a new job is version 0. This reproduces the fixture (`count` 1 → 2: `Place 1`, `InPlaceUpdate 1`). The job must arrive canonicalized as registration would store it.
- **Q34:** the `TriggeredBy` of follow-up evaluations is not documented. M7 keeps two provisional constants in `eval_writes.rs`: `TRIGGER_RESCHEDULE_LATER = "alloc-failure"` (delayed reschedules) and `TRIGGER_ROLLING_UPDATE = "rolling-update"` (system pacing, Q25); the protocol team supplies the real strings.
- **Q35:** after a run the original evaluation is written `complete` with `FailedTGAllocs`, `QueuedAllocations`, `StatusDescription` "" and, when blocked, `BlockedEval`; the blocked evaluation is `blocked`, `queued-allocs`, "created to place remaining allocations", with `PreviousEval`, `ClassEligibility` and `EscapedComputedClass` (docs sample). Follow-ups are `pending` with `WaitUntil` and `PreviousEval`; delayed allocations get `FollowupEvalID`. The worker reads the evaluation from its snapshot, not the broker's copy: one that is `pending`, or `blocked` and released, is run; any other (or a missing one) is acked untouched (final review C1, I1). The update and the blocked evaluation carry the run's `SnapshotIndex` (C2); follow-ups are committed with the plan whose allocations point to them (I4); plans and evaluation writes carry the delivery token and are refused unless it is the evaluation's current delivery (I2).
- **Q36:** plan queue order: higher evaluation priority first, then submission order. The applier handles one plan at a time and waits for its commit before the next (`outstanding_apply` stays ≤ 1).
- **Q37:** the applier re-checks each node that gets new allocations: the node exists, its status is `ready`, and the new allocations fit next to the node's live allocations in the latest state, without the plan's stops (CPU, memory, disk, cores, ports, device instances). A node that fails loses all its new allocations; with `all_at_once` the whole plan is rejected. Stops, in-place updates and status marks are always committed (an allocation that no longer exists is skipped). Eligibility and drains are not re-checked. A result with a rejection carries `refresh_index`, the state index it was checked at.
- **Q38:** on a result with `refresh_index`, the worker waits until its state reaches that index (at most 5 s), runs the scheduler again and resubmits, at most 5 plans per evaluation; past that it returns a `ProcessError` (the broker's delivery limit then fails the evaluation). Evaluation writes go out once, after the last plan.
- **Q39:** server-set allocation fields: `ID` (`IdGen`), `EvalID`, `Name`, `Namespace`, `NodeID`, `NodeName`, `JobID`, `Job`, `TaskGroup`, `AllocatedResources` (per task: its own CPU, memory and `memory_max`, cores handed out in task order to tasks that ask cores, its devices; shared: disk and the group's ports), `DesiredStatus` `run`, `ClientStatus` `pending`, `DeploymentID` and `DeploymentStatus.Canary` when in a deployment, `PreviousAllocation`, `RescheduleTracker` (the previous allocation's events plus one for this reschedule) when `reschedule`, `Metrics`, `CreateTime`/`ModifyTime` = now. A stop sets `DesiredStatus` `stop`, `DesiredDescription` from `stop_description`, and `ClientStatus` `lost` when lost; a disconnect sets `ClientStatus` `unknown`; a reconnect only `ModifyTime`.
- **Q40:** `SchedulerConfiguration` is not in the state store yet; M7 schedules with `SchedulerConfiguration::default()` and the job's node pool from the state.
- **Q41:** cancelling a deployment needs a status string the docs do not give (memory: deployment statuses). The plan carries `cancel_deployment: Option<String>`; writing it waits for the protocol doc.

### Task 31: Verifying a node's new allocations

**Files:** Create `crates/ronin-scheduler/src/verify.rs`; Test `crates/ronin-scheduler/tests/verify.rs`.

**Interfaces:**
- Produces: `pub fn node_takes(node: &Node, live: &[&Allocation], adding: &[&Allocation]) -> Result<(), String>`: `live` are the node's allocations that stay (non-live ones are ignored, like `Usage::of`); the error is the first problem: `"cpu"`, `"memory"`, `"disk"` (dimension exhausted, `fit::DIM_*`), `"cores"` (a core taken twice or beyond the node's), `"reserved port collision"`, `"device collision"`.

- [ ] Step 1: tests `allocations_that_fit_pass`, `each_dimension_reports_its_reason` (one case per error string), `two_new_allocations_collide_with_each_other` (same port in `adding` twice), `stopped_allocations_do_not_count` (a `stop`/`complete` allocation in `live`). Run → FAIL.
- [ ] Step 2: implement with `Capacity::of` and per-allocation `Usage::of`, checking overlap before adding; run → PASS. Commit `feat(scheduler): verify a node's new allocations`.

### Task 32: Allocations from a plan

**Files:** Create `crates/ronin-server/src/plan_request.rs`; Test `crates/ronin-server/tests/plan_request.rs`.

**Interfaces:**
- Consumes: `ronin_scheduler::plan::{Plan, Outcome}`, `ronin_core::{IdGen, Clock}`.
- Produces:
  ```rust
  pub struct PlanRequest { pub eval_id: String, pub priority: i64, pub job: Option<Arc<Job>>, pub all_at_once: bool, pub snapshot_index: u64,
      pub upsert: IndexMap<String, Vec<Allocation>>, // by node: new allocations, in-place updates, marks, follow-up ids
      pub stop: IndexMap<String, Vec<Allocation>>,   // by node: stopped allocations
      pub deployment: Option<Deployment>, pub cancel_deployment: Option<String> }
  pub fn allocated_resources(group: &TaskGroup, placement: &Placement) -> AllocatedResources
  pub fn materialize(snapshot: &State, eval: &Evaluation, job: Option<&Arc<Job>>, plan: &Plan, followups: &[(String, Vec<String>)] /* eval id, alloc ids */, ids: &dyn IdGen, now: jiff::Timestamp) -> PlanRequest
  ```
- Rules: Q39. A new deployment gets an `IdGen` id, the job's version and its groups' states; its id goes into the placements it tracks.

- [ ] Step 1: tests `placements_become_pending_allocations` (every Q39 field), `resources_split_per_task` (two tasks, one asking 2 cores), `stops_carry_their_description_and_lost`, `in_place_updates_take_the_new_job`, `disconnects_and_reconnects_are_marked`, `rescheduled_allocations_extend_the_tracker`, `delayed_allocations_get_their_followup`, `a_new_deployment_tracks_its_placements`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(server): allocations from a plan`.

### Task 33: Evaluation writes

**Files:** Create `crates/ronin-server/src/eval_writes.rs`; Test `crates/ronin-server/tests/eval_writes.rs`.

**Interfaces:**
- Produces: `pub struct EvalWrites { pub update: Evaluation, pub create: Vec<Evaluation> }`; `pub fn followup_ids(outcome: &Outcome, ids: &dyn IdGen) -> Vec<(String, Vec<String>)>` (called before `materialize`); `pub fn eval_writes(eval: &Evaluation, job_type: &str, outcome: &Outcome, followups: &[(String, Vec<String>)], ids: &dyn IdGen, now: jiff::Timestamp) -> EvalWrites`; the trigger constants of Q34; `pub const TRIGGER_QUEUED_ALLOCS: &str = "queued-allocs"`.
- Rules: Q35; a follow-up of a `system`/`sysbatch` job uses `TRIGGER_ROLLING_UPDATE`, otherwise `TRIGGER_RESCHEDULE_LATER`.

- [ ] Step 1: tests `a_complete_run_updates_only_the_evaluation`, `failed_placements_create_a_blocked_evaluation` (both directions of the link, class eligibility, escaped class, docs strings), `followups_wait_until_their_time`, `system_followups_are_rolling_updates`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(server): evaluation writes`.

### Task 34: Plan queue and applier

**Files:** Create `crates/ronin-server/src/applier.rs`; Test `crates/ronin-server/tests/applier.rs`.

**Interfaces:**
- Consumes: Task 31, Task 32's `PlanRequest`.
- Produces: `pub struct PlanResult { pub committed: PlanRequest, pub rejected: Vec<(String, String)> /* node, reason */, pub refresh_index: Option<u64> }`; `pub fn apply(state: &State, plan: PlanRequest) -> PlanResult` (Q37); `pub struct PlanQueue` with `push(&mut self, plan: PlanRequest) -> Ticket`, `pop(&mut self) -> Option<(Ticket, PlanRequest)>` (Q36), `len`, `clear`; `#[derive(Copy, Eq, Hash, Ord)] pub struct Ticket(pub u64)`.

- [ ] Step 1: tests `a_plan_that_fits_is_committed_whole`, `a_full_node_loses_its_new_allocations` (other nodes kept, `refresh_index == state.index()`, reason logged in `rejected`), `the_plans_own_stops_free_room`, `a_node_that_is_gone_or_down_rejects`, `all_at_once_rejects_everything`, `stops_and_updates_of_vanished_allocations_are_skipped`, `the_queue_serves_priority_then_arrival`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(server): plan queue and applier`.

### Task 35: The leader applies plans

**Files:** Modify `crates/ronin-server/src/leader.rs`, `runtime.rs`, `lib.rs`; Test `tests/leader.rs`, `tests/runtime.rs`.

**Interfaces:**
- Consumes: Tasks 33, 34.
- Produces: `Outbox.plans: Vec<(Ticket, PlanResult)>`, `Outbox.evals: Vec<(Ticket, EvalWrites)>`; `Leader::submit_plan(&mut self, plan: PlanRequest) -> Option<Ticket>` (`None` when not leading), `Leader::submit_evals(&mut self, w: EvalWrites) -> Option<Ticket>`, `Leader::apply_plans(&mut self, state: &State)` (applies the queue head when no plan waits for its commit), `Leader::committed(&mut self, ticket: Ticket, index: u64)`, `Leader::outcome(&mut self, ticket: Ticket) -> Option<Committed>` with `pub enum Committed { Plan(PlanResult, u64), Evals(u64) }`; `revoke` drops queue, in-flight plan and outcomes. `LeaderHandle::submit_plan(&self, plan) -> Result<(PlanResult, u64), NotLeader>` and `write_evals(&self, w) -> Result<u64, NotLeader>` wait for the commit (they fail when leadership is lost); `run` calls `apply_plans` on the latest snapshot whenever the leader changes.

- [ ] Step 1: tests in `tests/leader.rs`: `plans_apply_one_at_a_time_in_queue_order`, `a_committed_plan_releases_the_next`, `revoke_drops_queued_plans`; in `tests/runtime.rs`: `a_submitted_plan_returns_after_its_commit`, `losing_leadership_fails_waiting_submitters`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(server): the leader applies plans`.

### Task 36: The scheduler processor

**Files:** Create `crates/ronin-server/src/scheduler.rs`; Modify `lib.rs`; Test `crates/ronin-server/tests/scheduler.rs`.

**Interfaces:**
- Consumes: Tasks 32–35, `StateView`, `ronin_scheduler::generic::process`.
- Produces: `pub trait PlanSink: Send + Sync + Debug + 'static { fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>>; fn write_evals(&self, w: EvalWrites) -> BoxFuture<'_, Result<u64, ProcessError>>; }` (implemented for `LeaderHandle`); `pub struct SchedulerProcessor { … }` with `new(sink: Arc<dyn PlanSink>, reader: StateReader, ids: Arc<dyn IdGen>, clock: Arc<dyn Clock>, rng: Arc<dyn Rng>, region: String) -> Self`, implementing `Processor`.
- Rules: job by `eval.namespace`/`eval.job_id`; deployment: the job's latest by `CreateIndex`; Q35 (not pending → nothing), Q38 (refresh and retry), Q40; `Unsupported` → the evaluation is written `failed` with the error as `StatusDescription`.

- [ ] Step 1: tests (a fake `PlanSink` that applies with `applier::apply` and commits into a `StateStore`): `an_evaluation_places_its_job_end_to_end` (allocations in the state, evaluation `complete`), `a_rejected_node_is_retried_on_fresh_state`, `retries_stop_after_five_plans`, `failed_placements_block_the_evaluation`, `evaluations_no_longer_pending_are_skipped`, `a_redelivered_evaluation_plans_nothing_new` (its plan already committed), `unsupported_types_fail_the_evaluation`; in `tests/runtime.rs`: `workers_schedule_through_the_leader` (`WorkerPool` + `LeaderHandle` + a test writer draining the outbox into a `StateStore` and reporting `committed` and `eval_committed`). Run → FAIL.
- [ ] Step 2: implement; run → PASS, all gates, mutation run on Tasks 31–36 files. Commit `feat(server): scheduler processor`.

### Task 37: `job plan`

**Files:** Create `crates/ronin-server/src/job_plan.rs`; Test `crates/ronin-server/tests/job_plan.rs`.

**Interfaces:**
- Produces: `pub fn plan_job(state: &State, job: &Job, region: &str, now: i64, rng: &dyn Random) -> JobPlanResponse`: Q33 version; an evaluation `{namespace, job_id, type, priority, annotate_plan: true}` run through `process` at `now`; `Annotations` from the plan (`PreemptedAllocs: null`), `FailedTGAllocs` (`null` when empty), `Diff: null` (Q32), `CreatedEvals: null`, `JobModifyIndex` of the stored job (0 when new), `Index` = state index, `Warnings` "". Nothing is written.

- [ ] Step 1: tests `the_recorded_scale_up_plan` (state with the fixture's job at count 1 and its one running allocation; planned count 2 → `DesiredTGUpdates["g"]` equals the fixture: `Place 1`, `InPlaceUpdate 1`, rest 0), `an_unchanged_job_plans_nothing`, `a_new_job_places_its_count`, `failed_placements_are_reported`, `plan_writes_nothing` (state index unchanged). Run → FAIL.
- [ ] Step 2: implement; run → PASS, gates. Commit `feat(server): job plan`.

### M7 Review Focus

- Two workers place on the same node from the same snapshot: the applier commits the first, rejects the second's node, and the second worker's retry places elsewhere; nothing overcommits a node (Tasks 34, 36).
- Leadership lost while a worker waits on its plan: the worker gets an error and nacks, no plan from the old term is applied later (Task 35).
- An evaluation redelivered after its plan was committed but before its ack: the scheduler sees its own allocations on the fresh snapshot and plans nothing new (Task 36).
- A plan whose stopped allocation vanished (garbage collected, job purged) in between: the stop is skipped, the rest commits (Task 34).
- `job plan` on a job whose stored version is the same: nothing planned, `InPlaceUpdate 0` (Task 37).

## M8: Placement equivalence (`compat-sched`)

**Goal:** A `compat-sched` suite (spec 08) that replays recorded scheduler scenarios of the reference binary against ronin's scheduler and reports parity per SCH-004: the same counts of placed, stopped and preempted allocations per group, the same filter and exhaustion metrics, the same nodes where the outcome does not depend on randomness, and the same node distribution (χ² over 1000 runs) where it does.

**Status (2026-12-21):** the corpus is recorded and at parity: 11 scenarios, 23 steps, no deviations. The two random scenarios run 200 times, not 1000, so their χ² verdict is provisional. Q1 stays open, `reschedule` is not recorded, and preemption, devices, host volumes, CSI and `spread` blocks are not covered. Details: `docs/protocol/scheduler.md`, "SCH-004 coverage".

**What stayed blocked when M8 was planned:** parity itself. No scheduler recordings exist (Q2), recording is the protocol team's work (spec 02, CR-2), and node choice among equal candidates depends on scores and the limit iterator (Q1). M8 builds the format, the harness, the comparison and the statistics, tested on hand-made data; the suite reports "no recordings" until `fixtures/sched/recorded/` has files.

**Architecture:** a recording is self-contained: for each step it holds the state *before* the step as the reference returned it (nodes from `GET /v1/node/:id`, allocations, the stored job and its versions, deployments), the job as stored after registration, and what the reference did (the evaluation and the allocations it created or stopped). The harness builds a `MemView` from the pre-state, runs `generic::process`, and compares observations. Steps are independent, so a difference in step 1 does not cascade. Everything lives in `crates/ronin-scheduler/tests/` (test-only code; `serde` and `serde_json` become dev-dependencies).

### M8 Open Questions

- **Q42 (needs the protocol team, through you):** recordings need a reference cluster with several clients whose resources, classes, pools, datacenters, attributes and meta the scenario sets (client config), and a recorder that waits for the evaluation to finish and captures the pre-state, the job as stored, the evaluation and the allocations. M8 proposes the recording schema below and writes the request as `docs/superpowers/specs/2026-12-09-compat-sched-recording.md` for the protocol team; M8 does not record and does not edit `docs/protocol`.
- **Q43:** the compared metrics are, per group: placed, stopped (by desired status `stop`/`evict`), preempted, queued; for failed groups the `AllocMetric` fields `NodesEvaluated`, `NodesFiltered`, `NodesInPool`, `NodesAvailable`, `ClassFiltered`, `ConstraintFiltered`, `NodesExhausted`, `ClassExhausted`, `DimensionExhausted`, `QuotaExhausted`, `CoalescedFailures`. Scores, `AllocationTime` and `ResourcesExhausted` are not compared (Q1, Q24).
- **Q44:** node choice is compared by node name, exactly for steps the scenario marks `deterministic = true`, otherwise as a χ² homogeneity test of the two node-count histograms (ronin runs with seeds 1…N, N = the recording's runs), bins with an expected count below 5 merged, passing at p ≥ 0.01.
- **Q45:** the reference binary has no seeding hook, so "the same nodes when seeded" (SCH-004) can only hold ronin against ronin (M4's `same_seed_same_plan`); against the reference, node identity is compared only for deterministic steps.
- **Q46:** known, accepted differences go to `fixtures/sched/deviations.toml` (`scenario`, `step`, `field`, `reason`), like `fixtures/gotemplate/deviations.toml`; a listed difference is reported, not failed.

**Recording schema (`fixtures/sched/recorded/<name>.json`, proposed):**

```json
{ "scenario": "binpack-fills-the-fuller-node", "deterministic": true, "runs": 1,
  "steps": [ { "name": "register",
    "before": { "nodes": [Node], "allocations": [Allocation], "jobs": [Job], "deployments": [Deployment] },
    "job": Job, "eval_type": "service",
    "runs": [ { "evaluation": Evaluation, "allocations": [Allocation] } ] } ] }
```

UUIDs are normalised to symbols consistently within a file (`<uuid:N>`), as in `compat-api`; node names stay readable. `runs` has one entry per repetition (1 for deterministic steps, 1000 for distributions).

Amended after the final review: `before` holds every allocation of the cluster, the scheduler configuration and the node pools (replayed through `SchedulerParams::of`); `deterministic` is required and a random recording has one step; only the step's job and its evaluation's placements are observed, preemptions counted from `PreemptedAllocations`; χ² takes one observation per run; deviations without a recording and recordings with no judged step fail the suite. The request document is the authority on the schema.

### Task 38: Recordings and the pre-state view

**Files:** Create `crates/ronin-scheduler/tests/compat/mod.rs`, `tests/compat/recording.rs`; Modify `crates/ronin-scheduler/Cargo.toml` (dev-dependencies `serde`, `serde_json`); Create `tests/data/compat/binpack.json` (hand-made, two nodes, one step); Test `tests/compat_sched.rs` (`mod compat;`).

**Interfaces:**
- Produces: `#[derive(Deserialize)] struct Recording { scenario: String, deterministic: bool, runs: usize, steps: Vec<Step> }`, `struct Step { name, before: Before, job: Job, eval_type: String, runs: Vec<Run> }`, `struct Before { nodes: Vec<Node>, allocations: Vec<Allocation>, jobs: Vec<Job>, deployments: Vec<Deployment> }`, `struct Run { evaluation: Evaluation, allocations: Vec<Allocation> }` (serde names as in the schema); `fn load(path: &Path) -> Result<Recording, String>`; `impl Before { fn view(&self, job: &Job) -> MemView }` (nodes, allocations, the submitted job; region `global`).

- [ ] Step 1: tests `a_recording_loads` (the hand-made file: 2 nodes, 1 step, 1 run), `a_broken_recording_names_its_file` (error contains the path), `the_view_holds_the_pre_state`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `test(scheduler): compat-sched recordings`.

### Task 39: Observations

**Files:** Create `tests/compat/observe.rs`; Test `tests/compat_sched.rs`.

**Interfaces:**
- Consumes: Task 38, `generic::{process, EvalInput}`, `testing::Seeded`.
- Produces: `#[derive(PartialEq, Debug)] struct Observed { groups: BTreeMap<String, GroupCounts>, failed: BTreeMap<String, Metrics>, nodes: Vec<String> /* node names of placements, sorted */ }`, `struct GroupCounts { placed: u64, stopped: u64, preempted: u64, queued: i64 }`, `struct Metrics` (the Q43 fields); `fn observe_reference(before: &Before, run: &Run) -> Observed` (placements = run allocations absent from `before`; stops = present in both with desired status changed to `stop`/`evict`; node IDs mapped to names through `before.nodes`); `fn observe_ronin(step: &Step, seed: u64) -> Observed` (runs `process` on `before.view(job)` with an evaluation of `eval_type`, `now` = the evaluation's `CreateTime`; preempted is 0 until M6).

- [ ] Step 1: tests `reference_placements_and_stops_are_counted`, `node_ids_become_names`, `ronin_observes_its_plan` (the hand-made binpack step: one placement on the fuller node), `failed_groups_keep_the_compared_metrics_only` (scores and `AllocationTime` dropped). Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `test(scheduler): compat-sched observations`.

### Task 40: χ² homogeneity

**Files:** Create `tests/compat/chi2.rs`; Test `tests/compat_sched.rs`.

**Interfaces:**
- Produces: `fn homogeneity(a: &BTreeMap<String, u64>, b: &BTreeMap<String, u64>) -> f64` (p-value of the two-sample χ² test; bins with an expected count < 5 merged into one; one bin left → 1.0), via `fn chi2_sf(x: f64, df: u64) -> f64` (upper regularized incomplete gamma: series below `a + 1`, continued fraction above; no new dependency).

- [ ] Step 1: tests `chi2_sf_matches_table_values` (`chi2_sf(3.841, 1) ≈ 0.05`, `chi2_sf(9.210, 2) ≈ 0.01`, `chi2_sf(0.0, 3) == 1.0`, within 1e-3), `equal_histograms_are_homogeneous` (p > 0.99), `opposite_histograms_are_not` (`{a: 900, b: 100}` vs `{a: 100, b: 900}` → p < 1e-6), `sparse_bins_are_merged`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `test(scheduler): chi-square homogeneity`.

### Task 41: Comparison and the suite

**Files:** Create `tests/compat/compare.rs`, `fixtures/sched/deviations.toml` (empty list with a header comment), `fixtures/sched/README.md` (schema, how the suite reads it, Q42–Q46); Create `tests/data/compat/spread.json` (hand-made, 3 equal nodes, `runs = 50`, non-deterministic); Test `tests/compat_sched.rs`.

**Interfaces:**
- Consumes: Tasks 38–40.
- Produces: `struct Difference { scenario: String, step: String, field: String, reference: String, ronin: String }`; `fn compare(rec: &Recording, deviations: &[Deviation]) -> Report` with `struct Report { passed: Vec<String>, failed: Vec<Difference>, accepted: Vec<Difference> }`: counts and metrics must match in every run (the reference's runs agree with each other, else the step is reported as non-deterministic in the recording); node choice per Q44; `fn suite(dir: &Path) -> Vec<Report>`.
- Tests: `compat_sched_corpus` walks `fixtures/sched/recorded/*.json` (none → passes and prints "compat-sched: no recordings"), fails listing every unaccepted difference; `the_harness_catches_differences` runs `compare` on the hand-made files and on altered copies (a changed count, a changed metric, a skewed histogram, a listed deviation) and checks each is reported in the right list.

- [ ] Step 1: tests above. Run → FAIL.
- [ ] Step 2: implement; run → PASS, gates (`./dev cargo test -p ronin-scheduler`, clippy, typos, trace). Commit `test(scheduler): compat-sched suite`.

### Task 42: The recording request

**Files:** Create `docs/superpowers/specs/2026-12-09-compat-sched-recording.md`.

- [ ] Step 1: write the request for the protocol team: the schema above with field meanings, the cluster setup a scenario needs (N clients with configured `cpu_total_compute`, `memory_total_mb`, class, pool, datacenter, meta, drivers), the capture sequence per step (pre-state reads, register, wait until the evaluation is terminal, read evaluation and allocations), normalisation (UUID symbols, times), `runs` for distributions (1000), and a first scenario list from the public scheduling docs: binpack vs spread, constraint operators filtering nodes, `distinct_hosts`, a full cluster (failed placements and metrics), node pool and datacenter filtering, a destructive update, a system job on mixed nodes, a sysbatch job. Commit `docs: compat-sched recording request`.

### M8 Review Focus

- A recording whose reference runs disagree on counts (the reference itself was non-deterministic): reported as such, not as an ronin failure (Task 41).
- Node IDs differ between the reference and ronin (UUID symbols): node choice is compared by name, never by ID (Task 39, `node_ids_become_names`).
- An allocation present before the step and unchanged: neither a placement nor a stop (Task 39).
- χ² with a node the reference never chose but ronin did (a zero bin): no division by zero, merged with sparse bins (Task 40, `sparse_bins_are_merged`).
- An empty `fixtures/sched/recorded/`: the suite passes and says so, so CI stays green until recordings arrive (Task 41).

## M6: Preemption

**Goal:** When an allocation fits on no node, a job whose type has preemption enabled may evict lower-priority allocations to make room (SCH-003): the scheduler picks the victims and the node, the plan evicts them, links victims and preemptor, and the victims' jobs get evaluations so they are placed again once there is room. `job plan` and `compat-sched` show the preemptions.

**Still blocked (Q1):** the docs give no formula for which victims "fit most closely" or how a node with preemptions is ranked. As M2 did for scores, M6 keeps both in one module, `preempt.rs`, marked provisional; a protocol doc replaces them without touching the rest. Until then ronin preempts by the documented rules (priority delta, lowest priority first) but may pick other victims than Nomad.

**Behaviour sources (public docs):** preemption concepts ("only allocations from jobs with a priority delta of 10 or greater … are eligible"; "selected starting from the lowest priority, and scored according to how closely they fit the job's required capacity"; "Preempted allocations will have their DesiredStatus set to 'evict'"; the preemptor lists its victims, each victim names its preemptor; evicted allocations are "temporarily displaced until the cluster has capacity"; "Preemption is enabled by default for system jobs"; the `job plan` "Preemptions:" table), operator scheduler API (`PreemptionConfig`: `SystemSchedulerEnabled` default true, `SysBatchSchedulerEnabled`, `BatchSchedulerEnabled`, `ServiceSchedulerEnabled` default false), job `priority` (1…`job_max_priority`, default 50).

### M6 Open Questions

- **Q47 (provisional until Q1):** victim choice on one node: eligible allocations sorted by job priority ascending, then by how closely their resources match what is still missing (distance of their CPU, memory and disk, each as a fraction of the node's capacity, to the shortfall; smaller first), then by `CreateIndex` descending and ID; taken one by one until the ask fits; then any victim whose return still leaves room is dropped again, highest priority first. Node choice: among nodes that fit with preemption, the one whose victims have the lowest highest priority, then the fewest victims, then the least resources evicted, then the normal score.
- **Q48:** eligible are live allocations on the node of other jobs (any namespace) whose job priority is at most the placing job's priority − 10; an allocation without its job is not eligible. The API's "can preempt any other jobs" is read as "enables preemption for this job type"; the delta rule always applies.
- **Q49:** when no scheduler configuration is stored, the documented defaults apply: system preemption on, sysbatch, batch and service off, `binpack`, node limit 100, no memory oversubscription. Until now the server used the all-false Rust default; `nomad_defaults()` replaces it there and in `compat-sched`.
- **Q50:** a victim gets `DesiredStatus` `evict`, `DesiredDescription` from `stop_description(StopReason::Preempted)` (provisional "preempted to make room for a higher priority allocation"), `PreemptedByAllocation` = the preemptor; the preemptor gets `PreemptedAllocations`. Each victim's job gets one `pending` evaluation (`TriggeredBy` provisional `preemption`, a constant), committed with the plan, so the reconciler places its replacement when there is room.
- **Q51:** preemption is tried only after a placement fits on no node, among the nodes that passed feasibility but were exhausted. A pinned (system) placement tries only its node.
- **Q52:** `DesiredTGUpdates.Preemptions` counts the victims on the placing group; `Annotations.PreemptedAllocs` lists the victims as `AllocListStub`s.
- **Q53:** preemption frees whatever `Usage` counts: CPU, memory, disk, cores, ports and device instances.
- **Q54:** no limit on victims per placement; an allocation evicted by one placement is not counted again by a later placement of the same plan, and a plan never evicts its own placements.

### Task 43: Preemption settings and the documented defaults

**Files:** Modify `crates/ronin-scheduler/src/select.rs`; Modify `crates/ronin-server/src/scheduler.rs`, `crates/ronin-scheduler/tests/compat/observe.rs`; Test `tests/select.rs`.

**Interfaces:**
- Produces: `SchedulerParams.preemption: Preemption` with `pub struct Preemption { pub system: bool, pub sysbatch: bool, pub batch: bool, pub service: bool }` and `impl Preemption { pub fn allows(&self, job_type: &str) -> bool }` (`""` is service); `SchedulerParams::of` fills it from `cfg.preemption_config`; `pub fn nomad_defaults() -> SchedulerConfiguration` (Q49). The server's `run_scheduler` and `observe_ronin` use `nomad_defaults()` when nothing is stored or recorded.

- [ ] Step 1: tests `preemption_follows_the_configuration`, `the_documented_defaults` (system on, others off, binpack, limit 100, `SchedulerParams::of(&nomad_defaults(), None).preemption.allows("system")`). Run → FAIL.
- [ ] Step 2: implement; update the struct literals of `SchedulerParams` in tests (`preemption: Preemption::default()`); run the crate's and the server's tests → PASS. Commit `feat(scheduler): preemption settings`.

### Task 44: Choosing victims on a node

**Files:** Create `crates/ronin-scheduler/src/preempt.rs`; Test `tests/preempt.rs`.

**Interfaces:**
- Consumes: `capacity::{Capacity, Usage}`, `fit::fit`, `ask::Ask`, `alloc::is_live`.
- Produces: `pub const PRIORITY_DELTA: i64 = 10`; `pub fn eligible(alloc: &Allocation, job: &Job) -> bool` (Q48); `pub fn victims<'a>(node: &Node, live: &[&'a Allocation], planned: &Usage, ask: &Ask, job: &Job, oversubscription: bool) -> Option<Vec<&'a Allocation>>` (Q47; `None` when even every eligible allocation is not enough; ports and devices checked through `ports`/`devices` assignment on the freed usage); `pub struct Cost { pub max_priority: i64, pub count: usize, pub freed: f64 }` with `pub fn cost(node: &Node, victims: &[&Allocation]) -> Cost` (ordering per Q47, `Ord` by `max_priority`, `count`, then `freed`).

- [ ] Step 1: tests `only_lower_priority_by_ten_or_more_is_eligible` (priority 50 vs 40 → yes, 41 → no, own job → no, stopped → no, no job → no), `lowest_priority_goes_first`, `the_closest_fit_goes_first_within_a_priority` (shortfall 500 MHz: a 500 MHz victim before a 900 MHz one), `unneeded_victims_are_returned` (the documented example's shape: a smaller later victim makes an earlier one unnecessary), `ports_and_devices_are_freed_too`, `not_enough_even_with_everything`, `costs_order_nodes`. Run → FAIL.
- [ ] Step 2: implement; run → PASS. Commit `feat(scheduler): choose preemption victims`.

### Task 45: Selection with preemption

**Files:** Modify `crates/ronin-scheduler/src/select.rs`; Test `tests/select.rs`.

**Interfaces:**
- Consumes: Tasks 43, 44.
- Produces: `Placement.preempted: Vec<String>` (victim IDs; empty without preemption); `select_tracked` keeps the nodes that passed feasibility but were exhausted, and when no node fits and `params.preemption.allows(job type)`, it asks `victims` on each, takes the one with the lowest `cost` (then the normal score, Q47), and returns its placement with `preempted`. The metric stays that of the failed pass (Nomad shows no preemption metric). Victims already in `proposed`/`planned` as preempted by the plan are not live any more (Task 46 hides them).

- [ ] Step 1: tests `a_full_cluster_preempts_when_enabled` (batch job, preemption on for batch: placed with one victim), `preemption_is_off_by_type`, `preemption_is_a_last_resort` (a node with room wins even with lower-priority allocations elsewhere), `the_cheapest_node_wins` (node A needs a priority-30 victim, node B a priority-10 one → B), `pinned_placements_preempt_on_their_node`. Run → FAIL.
- [ ] Step 2: implement; run → PASS (existing selection tests unchanged). Commit `feat(scheduler): select with preemption`.

### Task 46: Preemptions in the plan

**Files:** Modify `crates/ronin-scheduler/src/place.rs`, `src/plan.rs` (`StopReason::Preempted` in `reconcile.rs` and its description), `src/generic.rs`; Test `tests/place.rs`, `tests/generic.rs`, `tests/system.rs`, `tests/plan.rs`.

**Interfaces:**
- Produces: `place_all` hides each placement's victims in the overlay (`view.stop`) so later placements neither use nor evict them again (Q54); `process` adds `DesiredTGUpdates.preemptions` per placing group and, with `annotate_plan`, `Annotations.PreemptedAllocs` (`AllocListStub`s of the victims from the view); `PlannedAlloc.placement.preempted` carries the IDs.

- [ ] Step 1: tests `victims_are_not_evicted_twice` (two placements, two victims, each evicted once), `a_preempting_plan_is_annotated` (counts and stubs), `a_system_job_preempts_by_default` (system job, `nomad_defaults()`, full node with a low-priority batch allocation → placed, victim listed), `every_stop_reason_has_a_description` gains `Preempted`. Run → FAIL.
- [ ] Step 2: implement; run → PASS, gates, mutation run on the M6 files. Commit `feat(scheduler): preemptions in the plan`.

### Task 47: Evictions in the server and compat-sched

**Files:** Modify `crates/ronin-server/src/plan_request.rs`, `src/eval_writes.rs`, `src/scheduler.rs`; `crates/ronin-scheduler/tests/compat/observe.rs`; Test `crates/ronin-server/tests/plan_request.rs`, `tests/scheduler.rs`, `tests/job_plan.rs`, `crates/ronin-scheduler/tests/compat_sched.rs`.

**Interfaces:**
- Consumes: Task 46.
- Produces: `materialize` puts each victim into `stop` with `DesiredStatus` `evict`, the preempted description and `PreemptedByAllocation` = the preemptor's new ID, and sets the preemptor's `PreemptedAllocations` (Q50); `pub const TRIGGER_PREEMPTION: &str = "preemption"` (provisional) and `pub fn preemption_evals(eval: &Evaluation, plan: &Plan, state: &State, ids: &dyn IdGen, now: i64) -> Vec<Evaluation>` in `eval_writes.rs` (one `pending` evaluation per victim job, its type and priority from the job), added to `PlanRequest.evals`; the applier's `rebase_stop` keeps `PreemptedByAllocation` from the plan; `observe_ronin` counts `placement.preempted`.

- [ ] Step 1: tests `victims_are_evicted_and_linked`, `victim_jobs_get_an_evaluation` (two victims of one job → one evaluation), `a_preemption_commits_end_to_end` (processor with a sink: the victim is `evict` in the state, the preemptor placed), `job_plan_lists_preemptions`, `a_vanished_victim_rejects_the_node` (applier: the victim is gone, the preemptor no longer fits), `ronin_counts_its_preemptions` (compat). Run → FAIL.
- [ ] Step 2: implement; run → PASS, all gates, coverage baseline, mutation run on the M6 diff. Commit `feat(server): preemption evictions`.

### M6 Review Focus

- Two jobs ten priority levels apart on a full node: the higher one evicts the lower; jobs nine apart never preempt each other (Task 44).
- A placement that fits somewhere without preemption: nothing is evicted, even if another node would be "better" (Task 45, `preemption_is_a_last_resort`).
- Several placements in one plan on one full node: each victim is evicted once, and no placement evicts another placement of the same plan (Task 46).
- A victim that vanished before the plan is applied: the applier drops the eviction, re-checks the preemptor's node without it, and rejects the node if it no longer fits (Task 47, via M7's applier).
- A system job on a cluster with no stored scheduler configuration: preemption is on (documented default), not off (Task 43).

---

## M9: `job plan` diff

**Goal:** `job plan` with `Diff: true` returns the `JobDiff` between the stored job and the submitted one, as Nomad does (SCH-006): changed fields with old and new values, changed blocks as objects, every group and task with its change type, the annotations that say what a change forces, and per group the `Updates` the scheduler plans. With `Diff: false` it stays `null`.

**Behaviour sources:**
- The recorded fixture `plan-scale-up` (`fixtures/api/recorded/jobs.json`, count 1 → 2). Its `Diff` is the parity test:
  - The job: `Type` `Edited`, `ID`, `Fields` and `Objects` `null`.
  - Group `g`: `Edited`, one field `Count` `"1"` → `"2"` `Edited` with `["forces create"]`, `Objects` `null`, and `Updates` `{"create": 1, "in-place update": 1}`, without the zero counts.
  - Task `t`: unchanged, but listed with `Type` `None`, `Annotations`, `Fields` and `Objects` all `null`.
- The public job API (Create Job Plan, List Job Versions samples):
  - Type values `Added` and `Edited`.
  - Field shape: `{"Type":"Added","Old":"","New":"docker","Name":"Driver","Annotations":null}`, and `KillTimeout` `"5000000000"`, i.e. durations in nanoseconds as strings.
  - Map entries as fields named `Env[foo]`.
  - Job objects named `Datacenters`, `Constraint` and `Update`.
  - An added task `["forces create"]`; an added group `Updates` `{"create": 1}`.
- The `job plan` CLI docs:
  - Summaries `(7 create, 1 in-place update)` and `(3 create/destroy update)`.
  - `Count: "1" => "8" (forces create)`.
  - An edited task `(forces create/destroy update)` whose changed `Config` key reads `image: "redis:2.8" => "redis:7"`.
  - Verbose blocks `Config`, `Resources` and `Service`.

The docs do not give the general rules. Q55–Q60 fix them provisionally, all in one module, `diff.rs`. A protocol doc then replaces them there without touching the rest.

### M9 Open Questions

- **Q55 (values):**
  - A field's value is its wire JSON scalar rendered as text: a string as is, a number in decimal (durations are nanoseconds already), a bool as `true`/`false`.
  - A missing key, `null` or `""` is absent and renders `""`. `0` and `false` are values.
  - Field `Type`: `Added` when only the new value is present, `Deleted` when only the old one is, `Edited` when both are and differ. Unchanged fields are left out, since the API has no verbose switch.
- **Q56 (shapes):**
  - A JSON object under a key is an object named by that key (`Update`, `Resources`, `Config`, `EphemeralDisk`), diffed recursively.
  - The string maps `Meta` and `Env` are flattened into fields `Meta[k]` / `Env[k]` of their parent.
  - At the job, group or task level, an array of scalars is an object named by the key with one field per element of the same name, compared as sets: `Datacenters` → fields `Datacenters` `Added` or `Deleted`.
  - Inside a nested object, an array of scalars is flattened into fields `key[i]`, as for `Config.args`.
  - An array of objects gives one object per element, named in the singular: `Constraints`→`Constraint`, `Affinities`→`Affinity`, `Spreads`→`Spread`, `Services`→`Service`, `Checks`→`Check`, `Networks`→`Network`, `Templates`→`Template`, `Artifacts`→`Artifact`, `VolumeMounts`→`VolumeMount`, `ScalingPolicies`→`ScalingPolicy`. Any other key ending in `s` drops the `s`.
  - Elements are matched by equality: what only the old job has is `Deleted` with all its fields, what only the new job has is `Added`. There is no `Edited` element.
  - An object is `Edited` when anything in it changed. Unchanged objects are left out.
- **Q57 (order and nulls):**
  - Fields are sorted by `Name`; objects by `Name`, then the order of their JSON text.
  - Groups and tasks are sorted by name.
  - Empty `Fields`/`Objects`/`Tasks`/`TaskGroups` lists, and an empty `Updates`, are `null`. An absent `Annotations` is `null`.
- **Q58 (what is compared):**
  - At the job level, leave out `ID` (it is `JobDiff.ID`), `TaskGroups` (diffed as groups), and the fields registration sets itself, exactly those `job_plan::registered` clears: `Version`, `CreateIndex`, `ModifyIndex`, `JobModifyIndex`, `Status`, `StatusDescription`, `Stable`, `SubmitTime`.
  - In a group, leave out `Name` and `Tasks`; in a task, `Name`.
  - Groups and tasks are matched by name.
  - The job is `Added` when nothing is stored, otherwise `Edited` or `None`.
  - A group or task is `Added`, `Deleted`, `Edited` or `None`, and every one of them is listed, `None` too (the fixture lists its unchanged task).
- **Q59 (annotations):**
  - A group's `Count` field: `forces create` when it grows (fixture), `forces destroy` when it shrinks.
  - A task: `Added` → `forces create` (docs), `Deleted` → `forces destroy`, `Edited` → `forces create/destroy update` (docs). Under Q12 any task change is destructive.
  - No other field is annotated.
- **Q60 (`Updates`):**
  - The group's planned `DesiredTGUpdates`, non-zero counts only, under the keys `create` (`Place`), `in-place update` (`InPlaceUpdate`) and `create/destroy update` (`DestructiveUpdate`), which are documented, and provisionally `destroy` (`Stop`), `migrate`, `canary` and `ignore`.
  - `Preemptions`, `Reconnect`, `Disconnect`, `RescheduleNow` and `RescheduleLater` are not listed.
  - Keys are sorted, as a Go map is encoded.
  - The same `JobDiff` also serves `GET /v1/job/:id/versions?diffs=true` later. That endpoint is not part of M9.

### Task 48: Field and object diff

**Files:** Create `crates/ronin-scheduler/src/diff.rs` (register `pub mod diff;` in `lib.rs`); Test `crates/ronin-scheduler/tests/diff.rs`.

**Interfaces:**
- Produces:
  - `pub const DIFF_ADDED: &str = "Added"`, `DIFF_DELETED` (`"Deleted"`), `DIFF_EDITED` (`"Edited"`) and `DIFF_NONE` (`"None"`).
  - `pub fn diff_fields(old: Option<&serde_json::Value>, new: Option<&serde_json::Value>, skip: &[&str]) -> (Vec<FieldDiff>, Vec<ObjectDiff>)`: the fields and objects of two JSON objects by Q55–Q57, leaving out the keys in `skip`. `None` stands for an absent side, used for added and deleted groups and tasks.
  - `pub fn diff_type(fields: &[FieldDiff], objects: &[ObjectDiff]) -> DiffType`: `Edited` when either is non-empty, else `None`.

- [ ] Step 1: write the tests (`// req: SCH-006 (...)` each). They use `serde_json::json!` inputs:
  - `scalars_render_as_text`: `{"Count":1}` vs `{"Count":2}` gives one field `Count` `"1"`→`"2"` `Edited`. A bool and a string render the same way. A duration `5000000000` stays `"5000000000"`.
  - `absent_and_empty_are_the_same`: `""`, `null` and a missing key make no field. `"" → "docker"` is `Added` with `Old` `""`, the other way round `Deleted`. `0 → 1` is `Edited`.
  - `unchanged_fields_are_left_out`.
  - `nested_objects_are_objects`: `{"Update":{"MaxParallel":1}}` vs `{"Update":{"MaxParallel":2}}` gives an object `Update` `Edited` with the field `MaxParallel`. An object only on the new side is `Added` with all its non-absent fields.
  - `string_maps_flatten`: `Meta`/`Env` `{"foo":"bar"}` added gives the field `Env[foo]` `Added` `"bar"` (the docs' sample).
  - `config_arrays_flatten_by_index`: `Config.args` `["-c","sleep 1"]`→`["-c","sleep 2"]` gives the object `Config` with the field `args[1]` `Edited`.
  - `scalar_lists_are_sets`: `Datacenters` `["a"]`→`["a","b"]` gives the object `Datacenters` `Edited` with one field `Datacenters` `Added` `"b"`.
  - `object_lists_match_by_equality`: one `Constraints` element changed gives a `Constraint` `Deleted` and a `Constraint` `Added`, sorted by name and then JSON text. An unchanged element appears nowhere.
  - `skipped_keys_are_ignored`.
  - `diff_type_follows_the_contents`.

  Run `./dev cargo test -p ronin-scheduler --test diff` → FAIL (the module does not exist).
- [ ] Step 2: implement by walking `serde_json::Map`s by key, with the singular table from Q56 as a `const` slice.
- [ ] Step 3: run the crate's tests → PASS, clippy clean.
- [ ] Step 4: commit `feat(scheduler): field and object diff`.

### Task 49: Job, group and task diff

**Files:** Modify `crates/ronin-scheduler/src/diff.rs`; Test `crates/ronin-scheduler/tests/diff.rs`.

**Interfaces:**
- Consumes: Task 48; `ronin_structs::{Job, JobDiff, TaskGroupDiff, TaskDiff, DesiredUpdates}`.
- Produces: `pub fn job_diff(old: Option<&Job>, new: &Job, updates: Option<&IndexMap<String, DesiredUpdates>>) -> JobDiff`.
  - Serializes both jobs with `serde_json::to_value`, which is the wire form.
  - Fills `JobDiff.ID` with `new.id`.
  - Applies Q58 (skips and matching), Q59 (annotations) and Q60 (`Updates`, from the `DesiredTGUpdates` passed in; `None` gives `null` everywhere).

- [ ] Step 1: write the tests:
  - `the_recorded_scale_up`: the stored job at count 1, the new one at count 2, updates `g: Place 1, InPlaceUpdate 1`. `serde_json::to_value(job_diff(..))` equals the fixture's `Diff`, read from `fixtures/api/recorded/jobs.json` (step `plan-scale-up`, `response.body.Diff`).
  - `a_new_job_is_added`: `Type` `Added`. The group is `Added` with `Updates` `{"create": n}`; the task is `Added` with `["forces create"]` and its fields `Added` (`Driver` `"raw_exec"`).
  - `an_unchanged_job_is_none`: the job is `None`, and its group and task are `None` and listed.
  - `registration_fields_are_not_compared`: `Version`, the indexes, `Status` and `SubmitTime` differ → `None`.
  - `count_annotations`: count 2→1 gives `["forces destroy"]`.
  - `task_annotations`: a changed `Config.command` gives the task `Edited` with `["forces create/destroy update"]`. A removed task is `Deleted` with `["forces destroy"]`.
  - `a_renamed_group_is_deleted_and_added`: the old group is `Deleted` and its tasks `Deleted`; the new one is `Added` with `Updates` `{"create": n}`, its tasks `Added`.
  - `missing_groups_and_tasks_are_null`: a job without `TaskGroups` gives `TaskGroups` `null`, and a group with `Tasks: null` gives `Tasks` `null`, with no panic.
  - `updates_list_non_zero_counts_sorted`: `DestructiveUpdate 3, Ignore 1, Preemptions 2` gives `{"create/destroy update": 3, "ignore": 1}`.

  Run → FAIL.
- [ ] Step 2: implement.
- [ ] Step 3: run → PASS. Run the gates and the mutation run on `diff.rs` (`-j 1`) → ≥ 85 %.
- [ ] Step 4: commit `feat(scheduler): job plan diff`.

### Task 50: `Diff` in `job plan`

**Files:** Modify `crates/ronin-server/src/job_plan.rs`; Test `crates/ronin-server/tests/job_plan.rs`.

**Interfaces:**
- Consumes: Task 49.
- Produces: `plan_job(state: &State, job: &Job, diff: bool, region: &str, now: i64, rng: &dyn Rng) -> Result<JobPlanResponse, Unsupported>`. With `diff` set, `Diff` is `job_diff(stored, job, annotations' DesiredTGUpdates)`; without it, `null`.
  - The submitted job is diffed as it arrives, not with the planned version.
  - `registered()` and Q58 must stay in step: Q58's skip list is the set of fields `registered()` clears, so name it once in `diff.rs` as `pub const REGISTRATION_FIELDS: &[&str]` and point `registered()`'s doc comment at it.
  - Module docs: remove "the `Diff` is not built yet".
  - Existing callers (only tests) pass `diff: false`, except the fixture test.

- [ ] Step 1: write the tests:
  - `the_recorded_scale_up_plan` additionally asserts `serde_json::to_value(r.diff)` equals the fixture's `Diff`.
  - `no_diff_unless_asked` (`diff: false` → `None`).
  - `a_new_job_diffs_as_added`.

  Run → FAIL.
- [ ] Step 2: implement.
- [ ] Step 3: run → PASS. Run all gates and update the coverage baseline.
- [ ] Step 4: commit `feat(server): job plan diff`.

### M9 Review Focus

- A job whose only change is a field registration sets itself, such as a resubmitted job with a new `SubmitTime` or `Version`: the diff is `None` everywhere, and no `forces` annotation appears (Task 49, `registration_fields_are_not_compared`).
- A string field set to `""` where it was unset, or the reverse: no field appears, so the diff does not churn on defaulting (Task 48, `absent_and_empty_are_the_same`).
- Two changed constraints in one list: two `Deleted` and two `Added` objects in a stable order, with the same output on every run (Task 48, `object_lists_match_by_equality`).
- A group renamed: the old one is `Deleted`, the new one `Added` with `Updates` `create`, and its tasks are `Added` (Task 49, `a_renamed_group_is_deleted_and_added`).
- A job with no `TaskGroups` at all, or a group with `Tasks: null`: `TaskGroups`/`Tasks` are `null`, and nothing panics (Task 49, `missing_groups_and_tasks_are_null`).
