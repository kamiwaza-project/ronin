# Jobs HTTP API (`ronin-http`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Serve the jobs routes of the `/v1` HTTP API, starting with `POST|PUT /v1/job/:job_id/plan`. That route answers like Nomad 2.0.7 for the recorded `plan-scale-up` step: annotations, diff and headers.

**Architecture:**
- `ronin-http` builds an axum `Router` over an `Api` value: the state reader, the region, the clock and the randomness. It handles the observed conventions in one place: JSON bodies, `X-Nomad-Index`, plain-text errors and status codes.
- Jobs arrive raw, so `ronin-jobspec` canonicalizes and validates them first (JS-004). The route then calls `ronin_server::job_plan::plan_job` on a snapshot.
- Serving on a socket inside an agent process is a later milestone. The routes are tested in-process with `tower::ServiceExt::oneshot`.

**Tech Stack:** Rust 1.99 (edition 2024), axum 0.8.9, tower 0.5.3, http 1.5.0 (spec 09), tokio, serde_json, `ronin-structs` types.

**Spec:**
- `docs/spec/04-compatibility.md` §1 (API-001…004) and §2 (JS-003, JS-004).
- `docs/spec/03-architecture.md` (ARC-5, layers: `ronin-http` at layer 6, `ronin-jobspec` at layer 2).
- `docs/protocol/http-api.md` (observed conventions).
- `docs/spec/02-clean-room.md`.

## Global Constraints

- **Clean room (02 §2):** use only `docs/`, fixtures and public Nomad docs. Wire-visible strings come from fixtures or public docs; any other string is provisional, kept in a named constant and listed under Open Questions.
- **Compatibility target:** 2.0.7. The public jobspec docs consulted are the 2.1.x pages. Where they and a 2.0.7 fixture differ, the fixture wins.
- **COV-2/3:**
  - `ronin-jobspec`: ≥ 95 % line and ≥ 90 % branch coverage.
  - `ronin-http`: ≥ 90 % line and ≥ 80 % branch coverage.
  - Mutation score ≥ 85 % on the new files, run with `cargo mutants … -j 1`.
- **Lints:** clippy pedantic. Library code uses no `unwrap`, `expect`, `panic!` or indexing; tests opt out with the usual `#![allow(...)]` header.
- **Traceability:** every test carries `// req: API-00N (...)` or `// req: JS-004 (...)`.
- **Gates before each commit:** `./dev cargo fmt --all`, `./dev cargo clippy --workspace --all-targets -- -D warnings`, the touched crates' tests, `./dev cargo xtask layers`, `./dev cargo machete`, `./dev typos`, `./dev cargo xtask trace`, `./dev cargo deny check`, `UPDATE_BASELINE=1 ./dev cov` (commit the baseline).
- **Commits:** conventional commits, no attribution lines.

## Milestones

Each milestone ends in working, tested code. H1–H3 are detailed below; H4–H6 get their own section when they start.

| # | Milestone | Delivers | Blocked on |
|---|---|---|---|
| H1 | HTTP foundation | `Api`, `router`, JSON and error responses, `region`/`namespace` query params, write meta headers | — |
| H2 | Job canonicalization and validation | `ronin_jobspec::canonical::{canonicalize, validate}` for the defaults the fixtures and the jobspec docs pin (JS-004 subset) | — (the rest of JS-004 needs the jobspec corpus) |
| H3 | `job plan` route | `POST`/`PUT /v1/job/:job_id/plan`, parity with `plan-scale-up` | — |
| H4 | Reads | `GET /v1/jobs`, `/v1/job/:id`, `/versions`, `/summary`, `/evaluations`, `/allocations`, `/deployment`, plus 404s; blocking queries, `filter` and pagination later | — (list order provisional, Q8) |
| H5 | Agent | the `ronin` binary serves the router on `:4646` next to the server runtime; `compat-api` records the jobs scenario against ronin | `ronin-config`, Raft wiring |
| H6 | Writes | `PUT /v1/jobs`, `DELETE /v1/job/:id`, `POST …/evaluate` | FSM message types (protocol gap) |

## Open Questions

- **Q1 (provisional):** the request body of `job plan` is `{Job, Diff, PolicyOverride}` (public API docs). `PolicyOverride` is accepted and ignored, as Sentinel is Enterprise only. The `namespace` query parameter (default `default`) fills an empty `Job.Namespace`; `*` names no namespace, so `default` applies (decided 2026-12-11 with the review minors). A `Namespace` that is not a string is a malformed body (400). The `region` query parameter is not compared with `Job.Region`.
- **Q2 (provisional, status codes unknown):**
  - A body without `Job` is answered `400` with `PLAN_NO_JOB = "Job must be specified"`.
  - A path ID that differs from `Job.ID` is answered `400` with `PLAN_ID_MISMATCH = "Job ID does not match"`.
  - Neither is in a fixture. The protocol team should record both (API-003 says status codes MUST match).
- **Q3:**
  - An unparsable JSON body is answered `400` with `ERR_BAD_BODY = "failed to parse request body"`; the status is assumed, the text provisional.
  - Validation errors are `500` with the Go multierror text, as recorded: `1 error occurred:\n\t* Missing job task groups\n\n`.
  - An unsupported job type is a validation error: `PLAN_BAD_TYPE = "Invalid job type: {type}"` (provisional).
- **Q4:** a successful plan is `200` with `Content-Type: application/json` and `X-Nomad-Index` equal to the body's `Index`, without `X-Nomad-KnownLeader`, as in the fixture's headers. The body is `JobPlanResponse` as `ronin-structs` serializes it.
- **Q5 (canonical defaults):** what Task 3 fills in, and from where. Every default is applied only where the submitted value is zero or absent.
  - From the `versions` fixture (service):
    - Job: `Namespace` `default`, `NodePool` `default`, `Priority` 50, `Region` `global`, `Type` `service`, `Datacenters` `["*"]`. Job `Update`: only `MaxParallel` 1 and `Stagger` 30s, everything else stays zero.
    - Group: `Count` 1 when the group has no `Count` key in the request (an explicit `0` stays 0; see Task 3); `EphemeralDisk` `{SizeMB 300}`.
    - Group `Migrate` (service only): `{HealthCheck "checks", HealthyDeadline 5m, MaxParallel 1, MinHealthyTime 10s}`.
    - Group `ReschedulePolicy` for service: `{Delay 30s, DelayFunction "exponential", MaxDelay 1h, Unlimited true}`, with `Attempts` and `Interval` 0.
    - Group `RestartPolicy` for service and system: `{Attempts 2, Delay 15s, Interval 30m, Mode "fail"}`.
    - Group `Update` (service only): `{HealthCheck "checks", HealthyDeadline 5m, MaxParallel 1, MinHealthyTime 10s, ProgressDeadline 10m, Stagger 30s}`.
    - Task: `KillTimeout` 5s; `LogConfig` `{MaxFiles 10, MaxFileSizeMB 10}`; `RestartPolicy` a copy of the group's; `Identity` `{Audience ["nomadproject.io"], Name "default"}`.
  - From the public jobspec docs (2.1.x pages):
    - Batch `RestartPolicy`: `{Attempts 3, Delay 15s, Interval 24h, Mode "fail"}`. Sysbatch uses the batch one (provisional; the docs list none).
    - Batch `ReschedulePolicy`: `{Attempts 1, Interval 24h, Delay 5s, DelayFunction "constant", Unlimited false}`. System and sysbatch get none ("does not apply").
    - Task `Resources`: `CPU` 100 and `MemoryMB` 300 when absent or 0.
  - Left alone (provisional):
    - `KillSignal` (driver-dependent defaults are the client's).
    - `Update` for batch, system and sysbatch.
    - `Migrate` for groups that are not service.
    - Every block not listed here.

- **Q6 (open, for the protocol team):** whether a job without `Name` takes its `ID` as name. The `register-invalid` fixture (no `Name`, only `Missing job task groups` reported) fits both "Name defaults to ID" and "Name is not validated". Until it is recorded, a missing name stays empty, and shows as `Name: ""` in a plan diff.
- **Q5 addendum (2026-12-11, review minors):** zeros fall back to the default where the docs say so or a zero cannot mean anything: `Priority` 0 → 50 (docs: "will fallback to `job_default_priority`"), `Datacenters` `[]` → `["*"]`, task `CPU` 0 → 100 unless the task reserves `Cores`, `MemoryMB` 0 → 300. A missing `Region` is the servers' region, not `global`.

## Review Focus

- **A job JSON with unknown fields:** they are ignored (API-003) and nothing fails to parse. Pinned by Task 2, test `unknown_fields_are_ignored`.
- **A job that sets a default explicitly** (`Priority: 50`, `RestartPolicy` given): canonicalization keeps the user's values and fills only zero fields. Pinned by Task 3, test `set_values_are_kept`.
- **A batch job planned against nothing stored:** batch restart and reschedule defaults, no `Update` or `Migrate`, so the diff shows no deployment fields. Pinned by Task 3, test `batch_defaults`.
- **An invalid job (no groups) sent to `job plan`:** a `500` multierror, nothing planned, no index headers. Pinned by Task 5, test `an_invalid_job_is_a_500`.
- **The path says `a`, the body says `b`:** rejected (Q2), never planned under either ID. Pinned by Task 5, test `the_path_and_the_body_must_agree`.

---

## H1: HTTP foundation

### Task 1: The API router and its responses

**Files:**
- Modify `crates/ronin-http/Cargo.toml`: axum (default-features off; `http1`, `tokio`, `json`, `query`), tower, http, serde, serde_json, ronin-core, ronin-state, ronin-structs, ronin-server. Dev-dependencies: tokio (`macros`, `rt`), http-body-util.
- Rewrite `crates/ronin-http/src/lib.rs` (module docs per http-api.md); create `src/response.rs`.
- Test `crates/ronin-http/tests/response.rs`.

**Interfaces:**
- Produces:
  - `pub struct Api { pub reader: StateReader, pub region: String, pub clock: Arc<dyn Clock>, pub rng: Arc<dyn Rng> }`. It derives `Clone`.
  - `pub fn router(api: Api) -> axum::Router`, with no routes yet; Task 5 adds one.
  - In `response.rs`:
    - `pub fn json_write<T: Serialize>(index: u64, body: &T) -> Response`: 200, `application/json`, `X-Nomad-Index`.
    - `pub fn json_read<T: Serialize>(index: u64, body: &T) -> Response`: the same plus `X-Nomad-KnownLeader: true`, for H4.
    - `pub enum ApiError { BadRequest(String), NotFound { what: &'static str, index: u64 }, Invalid(Vec<String>) }` with `impl IntoResponse`. Responses are `text/plain; charset=utf-8`:
      - `BadRequest`: 400.
      - `NotFound`: 404 with `"{what} not found"`, `X-Nomad-Index` and `X-Nomad-KnownLeader`.
      - `Invalid`: 500 with `multierror(&errors)`.
    - `pub fn multierror(errors: &[String]) -> String`: one error gives `1 error occurred:\n\t* {e}\n\n` (recorded: `1 error occurred:\n\t* Missing job task groups\n\n`); several give `{n} errors occurred:\n\t* {a}\n\t* {b}\n\n` (plural form provisional, Q3).
    - `pub struct Scope { pub region: Option<String>, pub namespace: String }` from the query (`namespace` defaults to `default`), via `axum::extract::Query`.

- [ ] **Step 1: write the tests** in `tests/response.rs`:
  - `a_write_carries_its_index`: status 200; headers `content-type: application/json` and `x-nomad-index: 7`; no `x-nomad-knownleader`; body `{"A":1}`.
  - `a_read_carries_the_leader_header`.
  - `not_found_is_plain_text_with_headers`: 404; body `job not found`; `content-type: text/plain; charset=utf-8`; both index headers.
  - `validation_errors_are_a_500_multierror`: the recorded text byte for byte, no index headers.
  - `two_errors_use_the_plural`.
  - `bad_requests_are_400`.
  - `scope_defaults_to_the_default_namespace`.

  Run `./dev cargo test -p ronin-http` → FAIL (nothing exists yet).
- [ ] **Step 2: implement.**
- [ ] **Step 3: run → PASS, gates.** Add `ronin-http` to `coverage-baseline.json` through `UPDATE_BASELINE=1 ./dev cov`.
- [ ] **Step 4: commit** `feat(http): api router and responses`.

## H2: Job canonicalization and validation

### Task 2: Job JSON decoding

**Files:** Test `crates/ronin-http/tests/decode.rs` only. The structs already derive `Deserialize` with `#[serde(default)]`. This task pins that, so later tasks can rely on it.

**Interfaces:**
- Produces: `pub struct PlanBody { #[serde(rename = "Job")] pub job: Option<Job>, #[serde(rename = "Diff")] pub diff: bool, #[serde(rename = "PolicyOverride")] pub policy_override: bool }` in `crates/ronin-http/src/jobs.rs`, with `#[serde(default)]`. It is created here with only the derive, no route.

- [ ] **Step 1: write the tests:**
  - `the_recorded_plan_body_decodes`: the body of `plan-scale-up` from `fixtures/api/scenarios/jobs.toml`, read with the `toml` crate (dev-dep). It decodes to a job with `id`, `type`, `datacenters` `["*"]`, group `g` with count 2, task `t` with `config["command"]` and `resources.cpu == 50`, and `diff: true`.
  - `unknown_fields_are_ignored`: `{"Job":{"ID":"x","Bogus":1},"Other":true}` decodes.
  - `a_missing_job_is_none`.

  Run → FAIL (`PlanBody` missing).
- [ ] **Step 2: add `PlanBody` and register `mod jobs`.** Run → PASS.
  - If a struct fails to decode from JSON (for example `Opaque` config values), fix it in `ronin-structs` behind its own test, and add a ledger ruling.
- [ ] **Step 3: commit** `test(http): job plan request decoding`.

### Task 3: Canonicalization

**Files:**
- Modify `crates/ronin-jobspec/Cargo.toml` (ronin-structs, serde_json).
- Rewrite `crates/ronin-jobspec/src/lib.rs` (module docs: JS-004 subset, the rest pending).
- Create `src/canonical.rs`.
- Test `crates/ronin-jobspec/tests/canonical.rs`.

**Interfaces:**
- Produces:
  - `pub fn canonicalize(job: &mut Job, raw: &serde_json::Value)`. It applies Q5. `raw` is the job's JSON as submitted. The only reason to read it is to tell a missing group `Count` from an explicit `0`, because the decoded struct cannot tell them apart.
  - Durations are nanoseconds, as `i64` constants named after their docs value (`SECOND = 1_000_000_000`).
  - Each default is a `pub const`, with a doc comment that names its source: the fixture step, or the docs page.

- [ ] **Step 1: write the tests:**
  - `the_recorded_job_canonicalizes_as_stored`: decode the `register` body of `jobs.toml` and canonicalize it. Serialize to JSON, then compare with the `versions` recording's `Versions[0]`, leaving out the keys registration sets (`CreateIndex`, `ModifyIndex`, `JobModifyIndex`, `SubmitTime`, `Status`, `Version`, `Stable`) and `NomadTokenID`. The rest must be equal: every group, task and default.
  - `batch_defaults`: a batch job gets the batch restart and reschedule policies, `Update` and `Migrate` stay `null`.
  - `system_jobs_get_no_reschedule_policy`.
  - `set_values_are_kept`: an explicit `Priority` 70, `RestartPolicy {Attempts 5}` and `Resources {CPU 500}` stay as given.
  - `a_missing_count_is_one_and_an_explicit_zero_stays`.
  - `missing_resources_get_the_documented_defaults`: 100 MHz and 300 MB.

  Run `./dev cargo test -p ronin-jobspec` → FAIL.
- [ ] **Step 2: implement.**
- [ ] **Step 3: run → PASS, gates, and a mutation run on `canonical.rs`.**
- [ ] **Step 4: commit** `feat(jobspec): job canonicalization`.

### Task 4: Validation

**Files:** Modify `crates/ronin-jobspec/src/canonical.rs` (or a new `validate.rs`); Test `tests/validate.rs`.

**Interfaces:**
- Produces: `pub fn validate(job: &Job) -> Vec<String>`. It returns an empty list when the job is valid. The problems are listed in this order:
  - `"Missing job task groups"` (fixture `register-invalid`);
  - `PLAN_BAD_TYPE` for a type other than `service`, `batch`, `system` or `sysbatch` (Q3);
  - `"Missing job ID"` and `"Missing job name"` (provisional texts, as public docs require `ID` and `Name`).

  Further rules are JS-004 work outside this plan.

- [ ] **Step 1: write the tests:**
  - `a_job_without_groups_is_invalid` (the exact recorded text);
  - `an_unknown_type_is_invalid`;
  - `a_valid_job_has_no_errors`;
  - `problems_are_listed_together`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(jobspec): job validation`.

## H3: The `job plan` route

### Task 5: `POST`/`PUT /v1/job/:job_id/plan`

**Files:** Modify `crates/ronin-http/src/jobs.rs`, `src/lib.rs` (route), `Cargo.toml` (`ronin-jobspec`); Test `crates/ronin-http/tests/job_plan.rs`.

**Interfaces:**
- Consumes: Tasks 1–4; `ronin_server::job_plan::plan_job`.
- Produces: the route `/v1/job/{job_id}/plan` for `POST` and `PUT`. The handler:
  1. reads `Scope` and the body as `PlanBody`;
  2. checks Q1 and Q2;
  3. canonicalizes with the body's raw `Job` value;
  4. validates; any problem gives `ApiError::Invalid`;
  5. calls `plan_job(&snapshot, &job, body.diff, &api.region, now, &*api.rng)`, where `Unsupported` cannot happen after validation and maps to `Invalid` with `PLAN_BAD_TYPE`;
  6. answers `json_write(response.index, &response)`.

  The bad-request texts (Q2, Q3) are named constants in `jobs.rs`.

- [ ] **Step 1: write the tests.** Set up the state as after the `jobs` scenario's `register` step:
  - the canonicalized registered job (count 1) as version 0;
  - one running allocation of it on one ready node with `raw_exec`, like `ronin-server/tests/job_plan.rs`'s `state(true)` but with the canonicalized job.

  The tests:
  - `the_recorded_plan`: `POST` the recorded body. The status is 200, and the headers equal the recording's (`content-type`, an `x-nomad-index` present and equal to the body's `Index`). The body equals the recorded body once every key in the scenario's `index_keys` is replaced by `"<index>"` on both sides (a small test helper).
  - `put_is_the_same_as_post`.
  - `no_diff_unless_asked`.
  - `an_invalid_job_is_a_500`: a body without groups gives 500, the recorded multierror text, and no `x-nomad-index`.
  - `the_path_and_the_body_must_agree`: 400 with `PLAN_ID_MISMATCH`.
  - `a_body_without_a_job_is_a_400`.
  - `garbage_is_a_400`.
  - `the_namespace_comes_from_the_query`: `?namespace=other` for a job without a namespace plans it as new in `other` (diff `Added`).

  Run `./dev cargo test -p ronin-http` → FAIL.
- [ ] **Step 2: implement.**
- [ ] **Step 3: run → PASS, all gates, coverage baseline, and a mutation run on `jobs.rs` and `response.rs`.**
- [ ] **Step 4: commit** `feat(http): job plan route`.

### H3 Review Focus

- **The canonicalized registered job and the canonicalized plan job are compared field by field.** Any default the two paths fill differently shows up as diff noise. `the_recorded_plan` pins it with `Fields: null` at the job level.
- **A plan never writes:** the state index is unchanged after the request (`plan_job` is pure; assert it in `the_recorded_plan`).

---

## H4: Reads

**Goal:** the jobs read routes answer like Nomad 2.0.7 for the recorded `jobs` steps: `list`, `list-prefix`, `read`, `read-missing`, `versions`, `summary`, `evaluations`, `allocations-running` and `deployment`. The match covers bodies and headers. The state is built from the recorded objects themselves.

**Behaviour sources:**
- Recorded `jobs.json`. Its index placeholders show that a read's `X-Nomad-Index` is the index of the tables it reads, not the state index. For example:
  - `read` and `read-missing` report the jobs table;
  - `list` reports the higher of jobs and job summaries, because a stub carries its summary;
  - `evaluations` reports evals, `allocations` allocs, `deployment` deployments, and `summary` job summaries.
- `docs/protocol/http-api.md` (stubs, 404 text, read headers).
- The public jobs API docs for the query parameters: `prefix`, `namespace` (`*` for all), `meta`, `all`, `diffs` and `diff_version`.

### H4 Open Questions

- **Q7 (read index):** `X-Nomad-Index` (and a body's `Index`) is `State::max_index` over the tables the route reads:

  | Route | Tables |
  |---|---|
  | job, 404 | `Jobs` |
  | versions | `JobVersion` |
  | summary | `JobSummary` |
  | list | `Jobs` and `JobSummary` |
  | evaluations | `Evals` |
  | allocations | `Allocs` |
  | deployment | `Deployment` |

  The fixture pins each of these.
- **Q8 (order, provisional; http-api.md open item):** lists follow the state's iteration order. Jobs are listed by namespace, then ID; a job's evaluations and allocations by ID, as the state indexes them. Versions are listed newest first (provisional; no source shows two). The recorded lists hold one item each, so nothing pins the order; the protocol team should record lists of two.
- **Q9 (provisional):**
  - A job with no stored summary: the stub's `JobSummary` is `null`, and `/summary` is 404 `job not found`.
  - A job without a deployment: `/deployment` is 200 with body `null`.
  - `/summary` and `/deployment` of a missing job are 404 `job not found`.
  - `/evaluations` and `/allocations` of a missing job are `[]`. The docs do not say otherwise.

  Nothing maintains job summaries yet; registration (H6) and the FSM write them. The read only serves what is stored.
- **Q10 (query parameters):**
  - `prefix` filters job IDs. `namespace` defaults to `default`, and `*` lists every namespace.
  - `meta=true` adds each job's `Meta` to its stub.
  - `all=true` adds the allocations of an earlier job with the same ID, meaning allocations whose job has another `CreateIndex` (docs). Without it, only the current job's allocations are listed.
  - `diffs=true` fills `Diffs`. Each version is diffed with the next older one, and the oldest has none, so `Diffs` holds one entry fewer than `Versions`. With `diff_version=N`, each other version is diffed against version N instead. Both are provisional. Diffs use `job_diff` without `Updates`; the docs' sample shows `"Updates": null`.
  - `index`, `wait`, `stale`, `filter`, `per_page`, `next_token` and `reverse` are accepted and ignored until blocking queries and pagination land.

- **Q11 (open, for the protocol team):** boolean query parameters (`meta`, `all`, `diffs`) accept only `true` and `false`; another value such as `1` is a 400. Whether Nomad also accepts `1`, `t` or `TRUE` is not recorded, so a lenient parser could diverge just as well. Record one request with `?all=1`.

### Task 6: The recorded state and the job routes

**Files:**
- Create `crates/ronin-http/src/reads.rs`; modify `src/lib.rs` (routes) and `src/jobs.rs`.
- Test `crates/ronin-http/tests/common/mod.rs` (the recorded state, shared by Tasks 6–8) and `tests/job_reads.rs`.

**Interfaces:**
- Produces:
  - `GET /v1/job/{job_id}` gives the job, `json_read(index, &job)`, or `ApiError::NotFound { what: "job", index }`.
  - `GET /v1/job/{job_id}/versions` gives `JobVersionsResponse { versions, diffs, index, known_leader: true, .. }` (generated type).
  - `GET /v1/job/{job_id}/summary` gives the stored `JobSummary`.
  - The read query is `pub struct ReadQuery { #[serde(flatten)] scope: Scope, prefix, meta, all, diffs, diff_version }` in `reads.rs`.
  - `pub fn read_index(state: &State, tables: &[Table]) -> u64` per Q7.
- Test helper `common::recorded_state() -> (Api, StateStore)`. It builds the state at the moment of the recorded reads:
  1. Take the JSON objects from the recorded bodies: the `read` job, `versions` `Versions`, the `summary` body, `evaluations[0]`, `deployment`, and `allocations-running[0]`. The last is a stub; decode it as an `Allocation` (shared keys) and set its `job` to the read job.
  2. Add one ready node whose `ID` and `Name` are the stub's `NodeID` and `NodeName`.
  3. Replace `"<index:N>"` with `N` (as a number), `"<uuid:N>"` with a fixed UUID per N, and `"<time>"` with 0. In fields of Go type `time.Time` (`StartedAt`, `FinishedAt`, `LastRestart`, `RequireProgressBy`), use `"2026-01-01T00:00:00Z"` instead, a time that is not Go's zero time (which encodes as `null`).
  4. Commit each object in a transaction at its own `ModifyIndex`, in ascending order, so the table indexes are Nomad's.
- Test helper `common::matches_recording(response, step)`. It asserts:
  - the status;
  - the same set of headers (`content-type`, `x-nomad-index`, `x-nomad-knownleader`), with the index header equal to the recorded placeholder's `N`;
  - a body equal to the recorded one after the same placeholder replacement. For a 404, the text.

- [ ] **Step 1: write the tests:**
  - `the_recorded_job`;
  - `the_recorded_missing_job`;
  - `the_recorded_versions`;
  - `the_recorded_summary`;
  - `versions_with_diffs`: a second stored version with count 2; `?diffs=true` gives one diff with `Count` `Edited`; `?diffs=true&diff_version=0` diffs version 1 against version 0;
  - `a_job_in_another_namespace_is_missing_here`: `?namespace=other` gives 404;
  - `a_summary_that_is_not_stored_is_missing` (Q9).

  Run `./dev cargo test -p ronin-http` → FAIL.
- [ ] **Step 2: implement.**
- [ ] **Step 3: run → PASS, gates, coverage baseline.**
- [ ] **Step 4: commit** `feat(http): job read routes`.

### Task 7: The job list

**Files:** Modify `crates/ronin-http/src/reads.rs` and `src/lib.rs`; Test `tests/job_reads.rs`.

**Interfaces:**
- Consumes: Task 6.
- Produces:
  - `GET /v1/jobs` gives `Vec<JobListStub>`, read with `json_read`.
  - `pub fn job_stub(job: &Job, summary: Option<&JobSummary>, meta: bool) -> JobListStub`. `ParameterizedJob` and `Periodic` are whether the job has those blocks. `JobSummary` is the stored one. `Meta` is filled only with `meta`. Every other field is copied.

- [ ] **Step 1: write the tests:**
  - `the_recorded_list`;
  - `the_recorded_list_with_a_prefix`;
  - `a_prefix_that_matches_nothing_is_empty`;
  - `the_wildcard_namespace_lists_every_namespace` (two jobs in two namespaces, ordered by namespace, then ID);
  - `meta_only_when_asked`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): job list`.

### Task 8: A job's evaluations, allocations and deployment

**Files:** Modify `crates/ronin-http/src/reads.rs` and `src/lib.rs`; Test `tests/job_reads.rs`.

**Interfaces:**
- Consumes: Task 6; `ronin_scheduler::plan::alloc_stub(alloc, node_name)` (the node's name, `""` when the node is gone).
- Produces:
  - `GET /v1/job/{job_id}/evaluations` gives `Vec<Evaluation>`.
  - `GET /v1/job/{job_id}/allocations` gives `Vec<AllocListStub>`, honouring `all` (Q10).
  - `GET /v1/job/{job_id}/deployment` gives the job's deployment with the highest `CreateIndex`, or `null` (Q9).

- [ ] **Step 1: write the tests:**
  - `the_recorded_evaluations`;
  - `the_recorded_allocations`;
  - `the_recorded_deployment`;
  - `allocations_of_an_earlier_job_only_with_all`;
  - `a_job_without_a_deployment_reads_null`;
  - `the_newest_deployment_wins`;
  - `lists_of_a_missing_job_are_empty`.

  Run → FAIL.
- [ ] **Step 2: implement.**
- [ ] **Step 3: run → PASS, all gates, coverage baseline, and a mutation run on `reads.rs`.**
- [ ] **Step 4: commit** `feat(http): job evaluations, allocations and deployment`.

### H4 Review Focus

- **The read index:** a route whose header names the wrong table still passes a single-route test if the indexes happen to coincide. `recorded_state` commits every object at its own index (jobs 2, versions 2, deployment 2, evals 3, summary 4, allocs 4). Equal indexes cannot tell their tables apart, so `each_read_reports_its_tables` writes one table at a fresh index per route and checks the header (added after the final review).
- **A job that was purged and registered again under the same ID:** `/allocations` lists only the new job's allocations unless `all=true` (Task 8, `allocations_of_an_earlier_job_only_with_all`).
- **`?namespace=*` on a single-job route:** `*` names no job, so 404, not the first match in any namespace (Task 6). Add the case to `a_job_in_another_namespace_is_missing_here`.
- **A stub whose node is gone:** `NodeName` is `""`, and nothing panics (Task 8; add it to `the_recorded_allocations` as a second request after deleting the node).
- **A version list with one version and `diffs=true`:** `Diffs` is `[]`, not `null`, matching an empty list of differences (Task 6, `versions_with_diffs`; provisional, Q10).

