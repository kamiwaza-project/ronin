# Scheduler (`rsmad-scheduler`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the pure scheduler crate (SCH-001…007) in milestones, starting with node feasibility (M1, detailed below).

**Architecture:** `rsmad-scheduler` is a pure, synchronous crate (ARC-2, SCH-007). It reads cluster state through its own `ClusterView` trait, because it sits in the same layer as `rsmad-state` and may not depend on it (`xtask/layers.toml`); `rsmad-server` implements the trait over `rsmad_state::State` with a newtype. Each milestone is a separate plan; this document fixes the cut and the shared interfaces, and details M1.

**Tech Stack:** Rust 1.99 (edition 2024), `rsmad-structs` types, `regex` 1.13.1, `semver` 1.0.28 (both on the spec 09 list), `proptest` for property tests.

**Spec:** `docs/spec/05-server.md` §4 (SCH-001…007), `docs/spec/03-architecture.md` (ARC-2, STS-4, layers), `docs/spec/08-testing.md` (COV-3, `compat-sched`), `docs/spec/02-clean-room.md`.

## Global Constraints

- Clean room (02 §2): implementation uses only `docs/`, public Nomad docs and fixtures; never Nomad source under BUSL. Wire-visible strings come from fixtures or public docs only.
- SCH-007: no async, no I/O, no clock except an injected `now`, no randomness except an injected `rsmad_core::Rng`. `cargo xtask layers` forbids tokio, mio, hyper, reqwest, axum, tonic, redb, openraft, bollard in this crate.
- COV-3: `rsmad-scheduler` needs ≥ 95 % line and ≥ 90 % branch coverage; SCH-007: mutation score ≥ 85 % (`cargo xtask mutants`).
- Lints: clippy pedantic; library code must not use `unwrap`, `expect`, `panic!` or indexing; tests opt out with the usual `#![allow(...)]` header.
- Every test carries `// req: SCH-00N (...)` for `cargo xtask trace`.
- Gates before each commit: `./dev cargo fmt --all`, `./dev cargo clippy --workspace --all-targets`, `./dev cargo test -p rsmad-scheduler`, `./dev cargo xtask layers`, `./dev cargo machete`, `./dev typos`, `./dev cargo xtask trace`, `./dev cargo deny check`, `./dev cov` (update `coverage-baseline.json` for `rsmad-scheduler`).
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
| M8 | Equivalence | `compat-sched` harness and the scenario corpus at parity (SCH-004), χ² comparison where Nomad is non-deterministic | **recorded corpus** | Q2 |

Shared interfaces fixed now (later milestones build on them):

- `ClusterView` (Task 1) is the only way the crate reads state.
- The scheduler's output is rsmad's own `Plan` type (M4); no plan struct is in the wire schema, and the plan applier lives in `rsmad-server` (M7).
- Placement metrics are reported in `rsmad_structs::AllocMetric` (wire-visible in evaluations and allocations).

## Open Questions (decisions or protocol work needed)

- **Q1 (blocks M2 scoring, M6):** the public docs give no scoring formulas, no limit-iterator semantics beyond "two, or log2 of the nodes", and no seeding hook. SCH-004 asks for the same nodes when randomness is seeded. This needs a protocol doc (`docs/protocol/scheduler.md`) from the protocol team, who may read MPL-2.0 Nomad ≤ 1.6.5 and observe the 2.0.7 binary. Without it, M2 can implement documented behaviour, but node choice will not match.
- **Q2 (blocks M8):** the `compat-sched` corpus (cluster state + job → plan metrics) must be recorded against the reference binary; no scenarios exist yet in `fixtures/`.
- **Q3:** the key format of `AllocMetric.ConstraintFiltered` (for example `${attr.kernel.name} = linux`) is not in any fixture. M1 isolates it in one function, `constraint_key`, and uses `"{LTarget} {Operand} {RTarget}"` until a fixture pins it.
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
- Create: `crates/rsmad-scheduler/src/view.rs`, `crates/rsmad-scheduler/src/testing.rs`
- Modify: `crates/rsmad-scheduler/src/lib.rs` (replace the skeleton docs; `pub mod view;` `#[cfg(any(test, feature = "testing"))] pub mod testing;`), `crates/rsmad-scheduler/Cargo.toml` (deps `rsmad-structs`, `rsmad-core`; feature `testing`; dev-dep on itself with `testing`)
- Create: `crates/rsmad-server/src/view.rs`; Modify: `crates/rsmad-server/src/lib.rs`, `crates/rsmad-server/Cargo.toml` (dep `rsmad-scheduler`)
- Test: `crates/rsmad-scheduler/tests/view.rs`, `crates/rsmad-server/tests/view.rs`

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
  `rsmad_scheduler::testing::MemView { nodes: Vec<Node>, allocs: Vec<Allocation>, jobs: Vec<Job>, region: String }` (builder methods `with_node`, `with_alloc`, `with_job`). `rsmad_server::view::StateView<'a> { state: &'a State, region: &'a str }` implementing `ClusterView`.

- [ ] **Step 1:** Write `memview_answers_every_query` (two nodes, three allocs over two jobs; asserts `node("n1")`, `allocs_by_node("n1")` IDs, `allocs_by_job("default","web")` IDs, `job(...)`, `region()`), and in `rsmad-server/tests/view.rs` `state_view_matches_the_state` (same data through `StateStore`, same assertions).
- [ ] **Step 2:** Run `./dev cargo test -p rsmad-scheduler --test view` and `-p rsmad-server --test view`. Expected: compile errors (types missing).
- [ ] **Step 3:** Implement the trait, `MemView` (keeps insertion order) and `StateView` (delegates to `State::nodes`, `allocs_by_node`, `allocs_by_job`, `node`, `job`).
- [ ] **Step 4:** Run both tests and `./dev cargo xtask layers`. Expected: PASS, `layers: ok`.
- [ ] **Step 5:** Commit `feat(scheduler): cluster view`.

### Task 2: Interpolation of constraint targets

**Files:**
- Create: `crates/rsmad-scheduler/src/interp.rs`
- Test: `crates/rsmad-scheduler/tests/interp.rs`

**Interfaces:**
- Produces: `pub fn resolve<'a>(target: &'a str, node: &'a Node, region: &'a str) -> Option<Cow<'a, str>>`: a target that is exactly `${...}` resolves the variable, `None` when the node lacks it; any other string is a literal. Variables (public interpolation docs): `${node.unique.id}`, `${node.unique.name}`, `${node.datacenter}`, `${node.class}`, `${node.pool}`, `${node.region}`, `${attr.<key>}` (from `Node.attributes`), `${meta.<key>}` (from `Node.meta`). `pub fn is_unique(target: &str) -> bool`: true for `${node.unique.*}`, `${attr.unique.*}`, `${meta.unique.*}` (class-unsafe, Task 7).

- [ ] **Step 1:** Write `node_variables_resolve` (each variable above against a node with `id = "n1"`, `name = "web-1"`, `datacenter = "dc1"`, `node_class = "large"`, `node_pool = "prod"`, attributes `kernel.name = linux`, meta `rack = r1`, region `global`), `missing_attributes_resolve_to_none` (`${attr.nope}`, `${meta.nope}`, `${node.nope}`), `literals_are_themselves` (`"linux"`, `""`, `"${attr.x"` unterminated), `unique_targets_are_marked`.
- [ ] **Step 2:** Run `./dev cargo test -p rsmad-scheduler --test interp`. Expected: FAIL (missing).
- [ ] **Step 3:** Implement `resolve` and `is_unique` in `interp.rs`.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): constraint target interpolation`.

### Task 3: Constraint operators

**Files:**
- Create: `crates/rsmad-scheduler/src/constraint.rs`
- Test: `crates/rsmad-scheduler/tests/constraint.rs`

**Interfaces:**
- Consumes: `interp::resolve`.
- Produces: `pub struct Matcher` (caches compiled regexes by string; `Matcher::default()`; `pub fn cached_patterns(&self) -> usize` for tests); `pub fn matches(&mut self, c: &Constraint, node: &Node, region: &str) -> bool` for every operator except `distinct_hosts` and `distinct_property` (those return `true` here; Task 6 owns them); `pub fn constraint_key(c: &Constraint) -> String` returning `format!("{} {} {}", c.l_target, c.operand, c.r_target)` (Q3).
- Operators (constraint docs): `=` (also the default when `operand` is empty), `!=`, `>`, `>=`, `<`, `<=`, `regexp` (RE2 via `regex`), `set_contains` and `set_contains_all` (all items), `set_contains_any`, `is_set`, `is_not_set`; `version` and `semver` fail until Task 4 adds them. Unknown operators fail. Ordering: numeric when both sides parse as `i64`, else when both parse as `f64`, else lexical. Sets: split on `,`, trim items (Q5). Missing left value: `!=` and `is_not_set` match; all others fail (Q4).

- [ ] **Step 1:** Write `equality_and_default_operator`, `ordering_is_numeric_for_numbers_and_lexical_otherwise` (cases from Review Focus), `regexp_matches_and_invalid_patterns_fail` (`"^linux$"` matches `linux`; `"("` fails without panic; a second check reuses the cache, asserted via `Matcher::cached_patterns() == 1`), `sets_contain_all_or_any` (`"a,b,c"` vs `"a, c"` all = true; `"a,x"` all = false, any = true), `is_set_and_is_not_set`, `missing_attributes_match_only_not_equal_and_is_not_set`, `unknown_operators_fail`, `constraint_keys_join_the_three_fields`.
- [ ] **Step 2:** Run `./dev cargo test -p rsmad-scheduler --test constraint`. Expected: FAIL.
- [ ] **Step 3:** Implement `Matcher` and `constraint_key`.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): constraint operators`.

### Task 4: `version` and `semver` constraints

**Files:**
- Create: `crates/rsmad-scheduler/src/version.rs`
- Modify: `Cargo.toml` (workspace dep `semver = "1.0.28"`), `crates/rsmad-scheduler/Cargo.toml`
- Test: `crates/rsmad-scheduler/tests/version.rs`

**Interfaces:**
- Produces: `pub struct VersionReq` with `pub fn parse_version(req: &str) -> Option<VersionReq>` and `pub fn parse_semver(req: &str) -> Option<VersionReq>`; `pub fn matches(&self, version: &str) -> bool`.
- `version` (constraint docs): comma-separated clauses of `=`, `!=`, `>`, `>=`, `<`, `<=`, `~>` (Q5) over dotted numeric versions of any length (`5.15`, `1.2.3`), missing segments read as 0, optional `-prerelease`; a prerelease version never satisfies a clause without a prerelease. `semver`: SemVer 2.0 versions only (via `semver::Version::parse`), the same comparison operators, no `~>`; prereleases do satisfy non-prerelease clauses.

- [ ] **Step 1:** Write `version_accepts_documented_examples` (`">= 0.1.0, < 0.2"`: `0.1.5` yes, `0.2.0` no; `"> 5.15"`: `5.15.1` yes), `pessimistic_operator_bounds` (`"~> 1.2"`: `1.9` yes, `2.0` no; `"~> 1.2.3"`: `1.2.9` yes, `1.3.0` no), `version_rejects_prereleases_semver_accepts_them` (`">= 1.0"` with `1.6.0-beta`), `semver_rejects_pessimistic_and_non_semver` (`"~> 1.0"` → `None`; version `"5.15"` does not match), `garbage_parses_to_none`. Add a proptest `clauses_agree_with_component_comparison` (random `a.b.c` pairs, each operator agrees with lexicographic comparison of the numeric triple).
- [ ] **Step 2:** Run `./dev cargo test -p rsmad-scheduler --test version`. Expected: FAIL.
- [ ] **Step 3:** Implement the parser and comparison; add the `version` and `semver` operators to `Matcher::matches` (Task 3), caching each `VersionReq` by string, and extend `constraint.rs`'s tests with `version_operators_use_version_req`.
- [ ] **Step 4:** Run the version and constraint tests. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): version and semver constraints`.

### Task 5: Node filters (readiness, pool, datacenter, drivers, host volumes)

**Files:**
- Create: `crates/rsmad-scheduler/src/filters.rs`
- Test: `crates/rsmad-scheduler/tests/filters.rs`

**Interfaces:**
- Produces: `pub fn ready(node: &Node) -> bool` (status `ready`, eligibility `eligible`, no `DrainStrategy`); `pub fn in_pool(job: &Job, node: &Node) -> bool` (job pool, `"default"` when empty); `pub fn in_datacenters(patterns: &[String], datacenter: &str) -> bool` (`*` matches any run of characters, no other metacharacters; empty list means `["*"]`); `pub fn missing_driver(group: &TaskGroup, node: &Node) -> Option<String>` (first task driver not `detected && healthy` in `Node.drivers`); `pub fn missing_host_volume(group: &TaskGroup, node: &Node) -> Option<String>` (first `type = "host"` volume request whose `source` is not in `Node.host_volumes`, or that needs write access to a read-only host volume).

- [ ] **Step 1:** Write `only_ready_eligible_undrained_nodes_pass`, `jobs_default_to_the_default_pool`, `datacenter_globs` (`["*"]`, `[]`, `["dc1"]`, `["us-*-1"]` against `us-east-1` yes / `us-east-2` no / `eu-west-1` no), `drivers_must_be_detected_and_healthy`, `host_volumes_must_exist_and_be_writable_when_needed`.
- [ ] **Step 2:** Run `./dev cargo test -p rsmad-scheduler --test filters`. Expected: FAIL.
- [ ] **Step 3:** Implement the five functions.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): node filters`.

### Task 6: `distinct_hosts` and `distinct_property`

**Files:**
- Create: `crates/rsmad-scheduler/src/distinct.rs`
- Test: `crates/rsmad-scheduler/tests/distinct.rs`

**Interfaces:**
- Consumes: `ClusterView`, `interp::resolve`.
- Produces: `pub struct Proposed<'a> { pub node_id: &'a str, pub task_group: &'a str }` (placements already in the plan for this job); `pub struct Distinct` built by `Distinct::new<V: ClusterView>(view: &V, job: &Job, group: &TaskGroup, proposed: &[Proposed<'_>]) -> Distinct`; `pub fn allows(&self, node: &Node, region: &str) -> Result<(), DistinctViolation>` with `pub enum DistinctViolation { Hosts, Property(String /* constraint_key */) }`. Counts only allocations of this job that are desired to run and not client-terminal (`complete`, `failed`, `lost`), plus `proposed`. Job-level constraints count the whole job; group-level ones count the group (constraint docs). `distinct_property`'s `RTarget` is the allowed count, default 1; a non-numeric or < 1 value filters every node.

- [ ] **Step 1:** Write `distinct_hosts_at_job_level_counts_every_group`, `distinct_hosts_at_group_level_counts_its_group`, `proposed_placements_count`, `distinct_property_allows_its_count_per_value` (`${meta.rack}` with `"2"`: third on `r1` refused), `stopped_allocations_do_not_count`, `nodes_without_the_property_are_refused`.
- [ ] **Step 2:** Run `./dev cargo test -p rsmad-scheduler --test distinct`. Expected: FAIL.
- [ ] **Step 3:** Implement `Distinct`.
- [ ] **Step 4:** Run the test. Expected: PASS.
- [ ] **Step 5:** Commit `feat(scheduler): distinct hosts and properties`.

### Task 7: Feasibility pipeline, class cache and metrics

**Files:**
- Create: `crates/rsmad-scheduler/src/feasible.rs`
- Test: `crates/rsmad-scheduler/tests/feasible.rs`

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
- [ ] **Step 2:** Run `./dev cargo test -p rsmad-scheduler --test feasible`. Expected: FAIL.
- [ ] **Step 3:** Implement `Feasibility`.
- [ ] **Step 4:** Run the crate's tests, then all gates from Global Constraints, then `./dev cargo xtask mutants -p rsmad-scheduler` (score ≥ 85 %). Expected: PASS; update `coverage-baseline.json`.
- [ ] **Step 5:** Commit `feat(scheduler): feasibility checks`.
