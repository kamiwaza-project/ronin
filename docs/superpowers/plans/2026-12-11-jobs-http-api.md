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
| H5 | More reads | allocations, evaluations, nodes and status reads, as recorded in `allocations.toml`, `evaluations.toml`, `nodes.toml` and `example-status.toml` | — (`filter` waits for API-005) |
| H6 | Dev agent | `ronin agent -dev` serves the router on `127.0.0.1:4646` over an in-memory state; `compat-api` replays `example-status` against it | — (config files, non-dev agents, Raft and the client wait: `docs/protocol/cli.md`, a config protocol doc, FSM types) |
| H7 | Local writes | the write semantics as pure functions over a state transaction, a local log in the dev agent that drives the leader and the scheduler workers, and `PUT /v1/jobs`, `DELETE /v1/job/:id`, `POST …/evaluate`, `POST /v1/node/:id/eligibility`, `POST /v1/allocation/:id/stop` | — (the Raft path waits for the FSM message types; no recorded scenario passes without a client, Phase 2) |
| H8 | Blocking queries, filters and pagination | `index`/`wait` on every state read, go-bexpr `filter` (`ronin-structs::filter`) and `per_page`/`next_token`/`reverse` on the list routes | — (only `list-filtered` is recorded; the rest is provisional from the public API docs, Q32–Q38) |
| H9 | The remaining job routes | `revert`, `stable`, `scale` (read and write), `periodic/force`, `dispatch` (+`/payload`) and `/v1/validate/job` | — (none is recorded; all provisional from the public API docs, Q39–Q47) |
| H10 | Request and response conventions | recorded against the 2.0.7 reference: `pretty`, gzip and deflate responses, `X-Nomad-LastContact` on state reads, `Vary` and `X-Nomad-Protocol` headers, token headers ignored, `HEAD` refused (API-004, API-008 compression); the recorder learns raw and compressed bodies | — (CORS and `http_api_response_headers` need agent config files; ACL enforcement waits for the ACL milestone) |
| H11 | Follow-ups and deployments | the recorded differences of existing routes (empty-table index 0, list order and `<CreateIndex>.<ID>` tokens, UUID prefix errors, `evaluate` with a body, trailing-slash redirects) and the deployment routes (`/v1/deployments`, `/v1/deployment/:id`, `/allocations`, pause, promote, fail, allocation-health, unblock; `/v1/job/:id/deployments`), all recorded against 2.0.7 | — (no dev-agent replay of deployments: they need a client) |
| H12 | Node routes | node pools (the built-in `all` and `default`, list, read, upsert, delete, their nodes and jobs), node drain (set, cancel, `MarkEligible`, the dev agent's drainer driven by commits) and node purge, all recorded against 2.0.7 | — (no dev-agent replay of drain: it needs a client) |
| H13 | Namespaces | the `default` namespace at index 1, namespace list/read/upsert/delete, jobs refused in unknown namespaces (and the recorded text for unknown pools), the `?namespace=` query overriding the body, all recorded against 2.0.7 | — |
| H14 | Variables | `/v1/vars` and `/v1/var/:path` (read, create, update, delete), check-and-set, path rules, locks (acquire, renew, release, TTL expiry, lock delay), all recorded against 2.0.7; held decrypted in the dev agent's state | — (encryption, the keyring and `VariablesQuota` wait for the keyring milestone) |
| H15 | Operator and agent routes | the scheduler configuration (stored, bootstrapped, read, written with `cas`, used by the scheduler and the broker), `/v1/regions`, `/v1/agent/health`, `servers`, `members` and `self` (provisional shapes), recorded against 2.0.7 | — (the agent configuration surface of `agent/self` waits for the agent configuration protocol doc; `RejectJobRegistration` for ACLs) |
| H16 | Snapshot, Raft and autopilot routes | `/v1/operator/snapshot` save and restore in the dev agent (recorded against a 2.0.7 server without `-dev`, SNAP-001/002 through HTTP), `/v1/operator/raft/configuration`, `peer`, `transfer-leadership`, the autopilot configuration (stored, bootstrapped, written with `cas`) and health, all recorded against 2.0.7 | — (several servers and real transfers wait for Raft; encrypted variables for the keyring) |
| H17 | Metrics | `/v1/metrics` as JSON and with `format=prometheus` (API-009): the server gauges (broker, blocked evaluations, plan queue, job status, Raft peers, autopilot) in go-metrics' display form and the Prometheus exposition text, `ronin-telemetry::metrics`, recorded against 2.0.7 | — (counters, samples, statsd and the `telemetry {}` block wait for measurements and the agent configuration doc) |
| H18 | Event stream | `/v1/event/stream` (API-007): events from every committed write (a change journal in `Txn`), an event broker of 100 frames in the dev agent, the `index`, `topic` and `namespace` filters and 30-second heartbeats, recorded against 2.0.7 | — (ACL checks, the non-OSS topics, the buffer setting and client-driven events wait for Phase 2/3 and the agent configuration doc) |
| H19 | Scheduler parity | the dev agent's writes for a job it cannot place match the recorded 2.0.7 sequence (the blocked evaluation on its own, the plan carrying the evaluation, the completion), the deployment watcher's evaluations, job status while blocked and while stopping, the periodic and parameterized defaults and the answers' headers; `events` joins the compat-api defaults | — (placements on real nodes, the client and Raft; the job-status rule stays provisional until the probes in Q119 are recorded) |
| H20 | System and housekeeping routes | `PUT /v1/system/gc` (the leader's forced collection, written in the recorded order with `JobBatchDeregistered` events), `PUT /v1/system/reconcile/summaries`, `DELETE /v1/evaluations` (by ID or filter, with the broker paused), `GET /v1/job/:id/submission` with stored job sources (kept for the newest six versions, as job versions now are, and in snapshots as record 29), `/v1/agent/schedulers` and `/v1/agent/schedulers/config` (the worker pool's state and its runtime configuration, the leader pausing three quarters of its workers), recorded against 2.0.7; `system` joins the compat-api defaults | — (ACL checks; the `job_tracked_versions`, `job_max_source_size`, `num_schedulers` and `enabled_schedulers` agent settings wait for the agent configuration doc) |
| H21 | Recording the backlog | the open recording questions of H6–H20 settled against 2.0.7: the recorder keeps repeated headers; single reads of deployments, summaries, allocations and nodes answer the object's own index; boolean query parameters parse as Go's `strconv.ParseBool`; a filter naming an unknown field is a 400; a job without `Name` takes its `ID`; dispatch payloads read decoded; a scale to the current count writes a version again; deleting an evaluation by ID refreshes a dispatched child's parent; variables answer both `Vary` values; `backlog` joins the compat-api defaults (done 2026-12-20, Task 107: 12 defaults; Q136 job IDs with `/`, Q137 the replay's findings) | — (the event buffer's start between frames, and replays that need a client) |
| H22 | Search | `PUT`/`POST /v1/search` (prefix search over jobs, namespaces, node pools, variables, evaluations, deployments, allocations and nodes, 20 per context) and `/v1/search/fuzzy` (case-insensitive substring search with scopes, the derived job keys, the 20-object scan and its truncation), recorded against 2.0.7; `search` joins the compat-api defaults (done 2026-12-20, Task 111: 13 defaults; Q138–Q141 settled by the replay, Q142 the registration warning) | — (plugins, volumes, scaling policies and host volumes, which ronin does not store; the `search` agent settings; ACL filtering; classes in fuzzy job search) |
| H23 | Clean-up pass | nested job validation errors in Go's multierror frame (job → groups → tasks) for register, `job plan` and `/v1/validate/job`, and the `ShutdownDelay` checks, recorded against 2.0.7; `conventions`, `variables`, `system` and `backlog-client` re-recorded under the repeated-header recorder; the deferred items left from H19–H22; `validation` joins the compat-api defaults (done 2026-12-20, Task 116: 14 defaults, `validation` replayed five times with 0 violations; Q143–Q146 settled) | — (validation rules beyond the `validation` recording; H19's client-bound watcher items; the dev image re-pin) |

## Open Questions

- **Q1 (provisional):** the request body of `job plan` is `{Job, Diff, PolicyOverride}` (public API docs). `PolicyOverride` is accepted and ignored, as Sentinel is Enterprise only. The namespace follows Q84 (revised by H13): an explicit `namespace` query parameter names the job's namespace whatever `Job.Namespace` says; without it (or with `*` or an empty value) the body's counts, empty meaning `default`. A `Namespace` that is not a string is a malformed body (400). The `region` query parameter is not compared with `Job.Region`.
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

- **Q6 (settled by Q133, H21):** a job without `Name` takes its `ID` as name (recorded `backlog` `noname-read`; registration and `job plan` fill it). The question as first asked: whether a job without `Name` takes its `ID` as name. The `register-invalid` fixture (no `Name`, only `Missing job task groups` reported) fits both "Name defaults to ID" and "Name is not validated". Until it is recorded, a missing name stays empty, and shows as `Name: ""` in a plan diff.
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
    - `pub fn multierror(errors: &[String]) -> String` (superseded by H23: `ronin_jobspec::validate::multierror_texts`): one error gives `1 error occurred:\n\t* {e}\n\n` (recorded: `1 error occurred:\n\t* Missing job task groups\n\n`); several give `{n} errors occurred:\n\t* {a}\n\t* {b}\n\n` (plural form provisional, Q3).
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

  Nothing maintains job summaries yet; registration (H7) and the FSM write them. The read only serves what is stored.
- **Q10 (query parameters):**
  - `prefix` filters job IDs. `namespace` defaults to `default`, and `*` lists every namespace.
  - `meta=true` adds each job's `Meta` to its stub.
  - `all=true` adds the allocations of an earlier job with the same ID, meaning allocations whose job has another `CreateIndex` (docs). Without it, only the current job's allocations are listed.
  - `diffs=true` fills `Diffs`. Each version is diffed with the next older one, and the oldest has none, so `Diffs` holds one entry fewer than `Versions`. With `diff_version=N`, each other version is diffed against version N instead. Both are provisional. Diffs use `job_diff` without `Updates`; the docs' sample shows `"Updates": null`.
  - `index`, `wait`, `stale`, `filter`, `per_page`, `next_token` and `reverse` are accepted and ignored until blocking queries and pagination land.

- **Q11 (settled by Q131, H21):** boolean query parameters parse as Go's `strconv.ParseBool` (recorded for `diffs` and `meta`, `backlog` `diffs-*`, `meta-*`), any other value a 500; `all` on `/v1/job/:id/allocations` is not parsed at all (`backlog-client` `pa-all-*`). The rule as first written: boolean query parameters (`meta`, `all`, `diffs`) accept only `true` and `false`; another value such as `1` is a 400. Whether Nomad also accepts `1`, `t` or `TRUE` is not recorded, so a lenient parser could diverge just as well. Record one request with `?all=1`.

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

---

## H5: More reads

**Goal:** answer like Nomad 2.0.7, bodies and headers, every recorded read of the other route groups:
- **allocations:** `list`, `list-with-resources`, `list-prefix`, `read`, `read-missing`;
- **evaluations:** `read`, `read-related`, `allocations`, `read-forced`, `list`, `count`, `read-missing`;
- **nodes:** `list`, `list-with-resources`, `read`, `read-ineligible`, `allocations-empty`, `allocations-running`, `read-missing`;
- **status:** `leader`, `peers`.

The writes in those scenarios wait for H7. `evaluations.list-filtered` waits for the filter language (API-005).

**Behaviour sources:**
- The recordings: shapes, indexes and stub key counts.
  - Alloc stubs have 26 keys, 27 with `resources=true`.
  - Node stubs have 16 keys, 18 with `resources=true`.
  - A node's allocations are full allocations; an evaluation's allocations are stubs.
  - `/v1/evaluations/count` is `{Count, Index, KnownLeader, LastContact, NextToken}`.
  - Status bodies are a JSON string (leader) and a list of strings (peers), with no index headers.
  - The recorded allocation carries its own `NodeName`.
- `docs/protocol/http-api.md`.
- The public allocations, evaluations, nodes and status API docs, for the query parameters `prefix`, `resources`, `related`, `namespace` and `os`.

### H5 Open Questions

- **Q12 (read index, as Q7):**

  | Route | Tables |
  |---|---|
  | allocation, allocation list, an evaluation's or a node's allocations | `Allocs` |
  | evaluation, evaluation list, count | `Evals` |
  | node, node list | `Nodes` |

  Each 404 uses its route's tables. The recordings pin each one; `each_read_reports_its_tables` gets a case per route.
- **Q13 (stub node name):** an allocation stub's `NodeName` is the allocation's own `NodeName`, which placement stores (`plan_request.rs`) and the recorded allocation carries. It is not the current node's name. This changes H4's stubs: a gone node keeps its allocations' node name. Task 9 updates `the_recorded_allocations`.
- **Q14 (provisional):**
  - `GET /v1/allocation/:id` and `GET /v1/evaluation/:id` find the object by ID in any namespace. The docs pass no namespace for them, and ACLs come later.
  - Lists filter by the query namespace, `*` for all.
  - Node routes have no namespace.
  - Order is by ID, as the state indexes them. The recorded evaluation list holds two evaluations: the register one, then the forced one. This is consistent with both ID order and index order, because the placeholders hide the IDs. Record an evaluation list whose ID order differs from its index order to settle it.
- **Q15 (provisional):** `related=true` fills `RelatedEvals` with stubs (`EvaluationStub`) of the evaluations linked to this one through `PreviousEval`, `NextEval` and `BlockedEval`, transitively, without the evaluation itself. Empty is omitted. The recording has none.
- **Q16 (provisional):** `filter` is not supported until API-005. A list request with `filter` is a 400 `filter expressions are not supported` rather than an unfiltered list (`ERR_NO_FILTER`). `per_page` and `next_token` are ignored, as in H4.
- **Q17 (status):** `Api` gains `cluster: Arc<dyn ClusterStatus>` with `fn leader(&self) -> String` (`""` when there is none) and `fn peers(&self) -> Vec<String>` (server RPC addresses). H6 implements it over Raft. Tests use a fixed implementation (`StaticCluster`). `os=true` on the node list adds `Attributes` with only `os.name` (docs; provisional key set).

- **Q18 (resolved 2026-12-21: the field is the list of NUMA node IDs, raw bytes in msgpack and a number list in JSON; `ronin_structs::numa::NumaNodes`, and the node parity tests compare it again):** `NodeResources.Processors.Topology.Nodes` is a raw bitmap on the msgpack wire (schema evidence), but the API's node JSON shows `[0]`. That looks like the list of set NUMA nodes; a bitmap byte for node 0 would be `1`. The schema types it `[]byte`, so ronin encodes it as base64 and decodes no number list. Document the JSON form and how it maps to the bitmap. Until then the node parity tests leave out exactly this path, named in `tests/common::NODE_DEVIATIONS`.
- **Q19 (from the recording, Task 12):** a node stub's `Address` is the host of the node's `HTTPAddr`, and its `Version` the `nomad.version` attribute.

- **H5 review minors (2026-12-11):**
  - A read's index is at least 1 (provisional); an index of 0 would tell a blocking client not to block.
  - `X-Nomad-KnownLeader` and a body's `KnownLeader` follow `ClusterStatus`: `false` without a leader.
  - A node stub's `Address` drops the port and the brackets (`[fd00::1]:4646` gives `fd00::1`); a bare IPv6 address or host name stays as it is (Q19).

### Task 9: The recorded state for any scenario; stub node names

**Files:**
- Modify `crates/ronin-http/tests/common/mod.rs`, `src/reads.rs` (stub node name), `tests/job_reads.rs`.

**Interfaces:**
- Produces: `common::Recorded::new(scenario: &str) -> Recorded` with `job`, `version`, `summary`, `eval`, `alloc`, `deployment` and `node`, each `(self, step: &str, pointer: &str) -> Self`. Each takes the object at the JSON pointer of the step's response body, with the placeholders replaced. `fn build(self) -> (Api, StateStore)` commits each object at its own `ModifyIndex`, as before.
  - `alloc` decodes full allocations and stubs alike.
  - `node` also accepts an allocation's `NodeID`/`NodeName` through `node_of_alloc(step, pointer)`.
  - `recorded_state()` becomes `Recorded::new("jobs")` with the same objects.
  - `matches_recording(response, scenario, step)` takes the scenario.
- The job allocation stubs use `alloc_stub(a, &a.node_name)` (Q13).

- [ ] **Step 1: update the tests.**
  - The gone-node case of `the_recorded_allocations` now expects the recorded node name.
  - Run → FAIL. The other job read tests still pass through `Recorded`.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `test(http): recorded state for any scenario` (with the stub change, `fix(http): allocation stubs keep their node name` as its own commit).

### Task 10: Allocations

**Files:** Create `crates/ronin-http/src/allocs.rs`; modify `src/lib.rs`; Test `tests/alloc_reads.rs`.

**Interfaces:**
- Produces:
  - `GET /v1/allocations` gives `Vec<AllocListStub>`. It takes `prefix` (allocation ID), `resources` (keep `AllocatedResources`) and `namespace`.
  - `GET /v1/allocation/{alloc_id}` gives the allocation, or 404 `alloc not found`.
  - `pub fn stub(alloc: &Allocation, resources: bool) -> AllocListStub`, which Task 9's job route reuses.
- State, built with `Recorded::new("allocations")`: the `read` allocation (its `Job` is the job), and a node from the allocation.

- [ ] **Step 1: write the tests:**
  - `the_recorded_list`, `the_recorded_list_with_resources`, `the_recorded_list_with_a_prefix` (the `${alloc}` prefix is the allocation's ID);
  - `the_recorded_allocation`, `the_recorded_missing_allocation`;
  - `the_wildcard_namespace_lists_every_namespace`;
  - an `each_read_reports_its_tables` case.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): allocation reads`.

### Task 11: Evaluations

**Files:** Create `crates/ronin-http/src/evals.rs`; modify `src/lib.rs`; Test `tests/eval_reads.rs`.

**Interfaces:**
- Produces:
  - `GET /v1/evaluation/{eval_id}` gives the evaluation (with `related`, its `RelatedEvals`), or 404 `eval not found`.
  - `GET /v1/evaluation/{eval_id}/allocations` gives `Vec<AllocListStub>` without resources.
  - `GET /v1/evaluations` gives `Vec<Evaluation>` (`prefix`, `namespace`; `filter` per Q16).
  - `GET /v1/evaluations/count` gives `EvalCountResponse` (generated, if the schema has it; otherwise a local struct with the recorded keys).
  - `pub fn related(state: &State, eval: &Evaluation) -> Vec<EvaluationStub>` (Q15).
- State, built with `Recorded::new("evaluations")`: the `read-forced` and `read` evaluations (both at their own indexes), and the allocation of `allocations`.

- [ ] **Step 1: write the tests:**
  - `the_recorded_evaluation`, `the_recorded_related_evaluation`, `the_recorded_forced_evaluation`;
  - `the_recorded_allocations`, `the_recorded_list`, `the_recorded_count`, `the_recorded_missing_evaluation`;
  - `related_follows_the_links` (a chain a → b → c through `NextEval` and `BlockedEval`: each lists the other two);
  - `a_filter_is_not_supported_yet`;
  - `each_read_reports_its_tables` cases.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): evaluation reads`.

### Task 12: Nodes

**Files:** Create `crates/ronin-http/src/nodes.rs`; modify `src/lib.rs`; Test `tests/node_reads.rs`.

**Interfaces:**
- Produces:
  - `GET /v1/nodes` gives `Vec<NodeListStub>` (`prefix`, `resources`, `os`).
  - `GET /v1/node/{node_id}` gives the node, or 404 `node not found`.
  - `GET /v1/node/{node_id}/allocations` gives `Vec<Allocation>` (full allocations, as recorded).
  - `pub fn node_stub(node: &Node, resources: bool, os: bool) -> NodeListStub`. `Drain` is whether the node has a drain strategy (http-api.md: JSON only).
- State, built with `Recorded::new("nodes")`:
  - for `read`, `list`, `list-with-resources` and `allocations-empty`: the `read` node;
  - for `read-ineligible`: the `read-ineligible` node;
  - for `allocations-running`: the allocation of `allocations-running`.

  Each recorded step gets the state of its own moment (one `Recorded` per test).

- [ ] **Step 1: write the tests:**
  - `the_recorded_list`, `the_recorded_list_with_resources`;
  - `the_recorded_node`, `the_recorded_ineligible_node`, `the_recorded_missing_node`;
  - `the_recorded_empty_allocations`, `the_recorded_allocations`;
  - `os_adds_the_os_name`;
  - `each_read_reports_its_tables` cases.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): node reads`.

### Task 13: Status

**Files:** Modify `crates/ronin-http/src/lib.rs` (`ClusterStatus`, `Api.cluster`) and every `Api { … }` in tests (`common::api`); create `src/status.rs`; Test `tests/status.rs`.

**Interfaces:**
- Produces:
  - `pub trait ClusterStatus: Send + Sync + Debug { fn leader(&self) -> String; fn peers(&self) -> Vec<String>; }`;
  - `pub struct StaticCluster { pub leader: String, pub peers: Vec<String> }`, which implements it;
  - `GET /v1/status/leader` gives JSON `"<leader>"`;
  - `GET /v1/status/peers` gives JSON `["…"]`;
  - both `application/json`, with no index or leader headers.

- [ ] **Step 1: write the tests:**
  - `the_recorded_leader` and `the_recorded_peers`: the recorded `<addr>` is compared as "an address" (`ip:port`);
  - `no_leader_is_an_empty_string`.

  Run → FAIL.
- [ ] **Step 2: implement.**
- [ ] **Step 3: run → PASS, all gates, coverage baseline, and a mutation run on the new files.**
- [ ] **Step 4: commit** `feat(http): status leader and peers`.

### H5 Review Focus

- **A stub's `NodeName` after its node is gone or renamed:** it is the allocation's own name (Q13). This must hold for the job, allocation-list and evaluation-allocation routes alike; one shared `stub` function (Task 10) keeps them in step.
- **`GET /v1/evaluations?filter=…`:** a 400, never an unfiltered list that looks like a filtered one (Q16).
- **A node's allocations are full allocations, an evaluation's are stubs:** a mix-up passes key-count checks only by accident. The recorded comparisons check every key (Tasks 11, 12).
- **`related=true` on an evaluation whose links form a loop (`NextEval` back to itself or a cycle):** it terminates and lists each evaluation once (Task 11, `related_follows_the_links`; add a cycle).
- **Status without a leader:** `""`, not an error status; the CLI and the UI poll it (Task 13).

---

## H6: Dev agent

**Goal:**
- `ronin agent -dev` starts and serves the `/v1` routes on `127.0.0.1:4646` over an in-memory state.
- It stops cleanly on SIGINT or SIGTERM.
- `compat-api` replays the read-only `example-status` scenario against it and finds no difference from the Nomad recording.

This is the first run of the agent and the first end-to-end `compat-api` check. Anything that needs writes, config files, Raft or a client stays out (see "Still blocked").

**Behaviour sources (public docs, 2.1.x pages; the 2.0.7 fixtures win where they differ):**
- The `agent` command page:
  - `-dev` is "a pre-configured dual-role agent (client + server)".
  - The flags `-bind` (as `bind_addr`), `-region`, `-dc` (as `datacenter`) and `-node` (as `name`).
  - `-config` takes files or directories.
  - "The agent runs until it receives an interrupt signal"; any stop signal makes the agent exit after committing its state.
- The configuration page:
  - `bind_addr` defaults to `0.0.0.0`, and "Dev mode (-dev) defaults to localhost".
  - `ports { http = 4646, rpc = 4647, serf = 4648 }`.
  - `region` defaults to `global`, `datacenter` to `dc1`, `name` to the hostname.
  - `data_dir` is required outside dev mode.
- The status API page: the leader is reported as an address with the RPC port (`"127.0.0.1:4647"`), and the peers as a list of such addresses.
- Spec 03:
  - ARC-1: one binary.
  - ARC-3: tokio, multi-threaded.
  - ARC-5: `anyhow` only in the binary crate.
  - Layers: `ronin-cli` is at layer 3 and cannot reach `ronin-http`, so the agent's wiring lives in the `ronin` crate (layer 7), which gains a small library.
- Spec 04, CLI-005: flag names as Nomad's, single-dash long flags (`-dev`) handled by a pre-parser.

**Still blocked (not in H6):**
- `-config` and every agent option without a flag: needs a config protocol doc (`ronin-config`).
- Agents without `-dev` (`data_dir`, Raft, joining): needs Raft wiring and the FSM message types.
- The client half of dev mode (Phase 2).
- Scheduler workers: nothing creates evaluations until writes arrive (H7).
- The full flag set and output format: needs `docs/protocol/cli.md`.

### H6 Open Questions

- **Q20 (provisional):**
  - `ronin agent` accepts `-dev`, `-bind`, `-region`, `-dc` and `-node`.
  - Without `-dev` it exits with code 1 and `only -dev agents are supported yet` (`ERR_NOT_DEV`).
  - `-config` exits with code 1 and `-config is not supported yet` (`ERR_NO_CONFIG`).
  - Any other flag is a usage error, as clap reports it.
  - The pre-parser turns a single-dash long flag of the `agent` command (`-dev`, `-bind=x`, `-bind x`) into the double-dash form before clap sees it, and leaves every other argument alone.
- **Q21 (provisional):**
  - The dev agent binds the HTTP API to `<bind>:4646`, where `bind` defaults to `127.0.0.1`.
  - It has no RPC or Serf listener yet. It still reports itself as leader and only peer at `<bind>:4647`, the address Nomad's status sample shows, so that clients reading `/v1/status/leader` see a leader.
  - Region `global`, datacenter `dc1`, node name the hostname. None of these show up in any route yet.
- **Q22 (provisional):**
  - At startup the agent prints two lines to stderr: `ronin agent: HTTP API on http://<addr>` (`MSG_LISTENING`), then that dev mode has no RPC listener and the reported leader address cannot be joined (`MSG_NO_RPC`, added after the final review). The format is undocumented and no fixture covers it.
  - The reported leader is `<bound IP>:4647` as a socket address, so IPv6 reads `[::1]:4647`.
  - A port already in use exits with code 1 and the bind error.
  - SIGINT or SIGTERM stops accepting connections, lets requests in flight finish, and exits 0.
  - The signal handlers are installed before the agent starts. A second SIGINT or SIGTERM during the drain ends the agent at once with exit 1 (`ERR_FORCED`, added with the H6 review minors). `compat-api.sh` waits for the agent's own startup line, gives its drain 15 s, and the CI test job has a 60-minute limit.

### Task 14: Serving the router

**Files:** Modify `crates/ronin-http/src/lib.rs` and `Cargo.toml` (tokio `net`); Test `crates/ronin-http/tests/serve.rs`.

**Interfaces:**
- Produces: `pub async fn serve(listener: tokio::net::TcpListener, api: Api, shutdown: impl Future<Output = ()> + Send + 'static) -> std::io::Result<()>`. It is `axum::serve` with graceful shutdown.

- [ ] **Step 1: write the tests.** Each binds a listener on `127.0.0.1:0` and talks raw HTTP/1.1 over a `TcpStream` (no client crate):
  - `serves_the_routes`: `GET /v1/status/leader` with `Connection: close` gives `200` and the JSON body.
  - `stops_on_shutdown`: firing the shutdown future makes `serve` return `Ok`, and a new connection is refused.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): serve the API on a listener`.

### Task 15: The `agent` command line

**Files:** Modify `crates/ronin-cli/src/lib.rs`; Test in its `tests` module (as the existing CLI tests).

**Interfaces:**
- Produces:
  - `pub struct AgentArgs { pub dev: bool, pub bind: Option<String>, pub region: Option<String>, pub dc: Option<String>, pub node: Option<String>, pub config: Vec<String> }`.
  - `pub enum Outcome { Exit(u8), Agent(AgentArgs) }`.
  - `pub fn run(args, out, err) -> Outcome`. `ronin version` and usage errors stay `Exit`. `ronin agent …` gives `Agent` after the Q20 checks; a failed check gives `Exit(1)` with its message on stderr.
  - `pub fn single_dash(args: Vec<OsString>) -> Vec<OsString>` is the Q20 pre-parser.
  - `crates/ronin/src/main.rs` matches on `Outcome`. Task 16 implements the agent call.

- [ ] **Step 1: write the tests:**
  - `agent_dev_parses`: `ronin agent -dev -bind=0.0.0.0 -region eu -dc dc2 -node n1` gives `Agent` with those values.
  - `double_dash_works_too`.
  - `only_dev_agents_are_supported` gives exit 1 and `ERR_NOT_DEV`.
  - `config_is_not_supported` gives exit 1 and `ERR_NO_CONFIG`.
  - `unknown_agent_flags_are_usage_errors`.
  - `single_dash_leaves_other_arguments_alone`: it does not touch values that start with a dash after `--`, or the `version` command.
  - The existing `version` tests still pass.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(cli): agent command line`.

### Task 16: The dev agent

**Files:**
- Create `crates/ronin/src/lib.rs` and `crates/ronin/src/agent.rs`.
- Modify `crates/ronin/src/main.rs` and `Cargo.toml`: `ronin-http`, `ronin-state`, `ronin-core`; tokio with `rt-multi-thread`, `net` and `signal`; `anyhow`.
- Test `crates/ronin/tests/agent.rs`.

**Interfaces:**
- Produces:
  - `pub struct DevAgent { pub http_addr: SocketAddr, … }` with `pub async fn start(args: &AgentArgs, http_port: u16) -> anyhow::Result<DevAgent>`. `http_port` is 4646 from `main`; tests pass 0.
    - `start` builds the in-memory `StateStore`, an `Api` (`region`, `SystemClock`, the core RNG, and `StaticCluster { leader: "<bind>:4647", peers: [same] }`), binds, and spawns `serve`.
    - `pub async fn stop(self) -> anyhow::Result<()>` shuts it down.
  - `pub fn run_agent(args: AgentArgs) -> u8` is the binary's entry. It builds the multi-threaded runtime, starts the agent, prints `MSG_LISTENING`, waits for SIGINT or SIGTERM, stops, and returns 0. A start error prints it and returns 1.

- [ ] **Step 1: write the tests:**
  - `a_dev_agent_serves_the_api` (port 0): `/v1/status/leader` is `"127.0.0.1:4647"`, `/v1/status/peers` is `["127.0.0.1:4647"]`, `/v1/jobs` is `[]` with `X-Nomad-Index: 1` and `X-Nomad-KnownLeader: true`.
  - `bind_and_region_are_used`: `-bind 127.0.0.2` (on Linux; skipped where loopback aliases are missing) and `-region eu` (a job planned without a region gets `eu` through `job plan`).
  - `a_taken_port_is_an_error`.
  - `stop_ends_the_agent`.
  - `the_binary_prints_its_address_and_stops_on_sigterm`: `assert_cmd` runs `ronin agent -dev` with the binary's default port. The test is ignored by default (it needs port 4646 free) and runs in the compat step of Task 17.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates, coverage baseline (the `ronin` crate now has a library).
- [ ] **Step 3: commit** `feat: dev agent`.

### Task 17: `compat-api` against the dev agent

**Files:** Create `devenv/scripts/compat-api.sh` and add `./dev compat-api` to `dev`; modify `.github/workflows/ci.yml` (one step in the existing test job, inside the dev image); test with `devenv/tests/dev.bats` (the new subcommand dispatches).

**Interfaces:**
- Produces `./dev compat-api [scenario …]`. The default is `example-status`, the only scenario a dev agent without writes can pass. It:
  1. builds `ronin`;
  2. starts `ronin agent -dev` in the background;
  3. waits up to 10 s for `/v1/status/leader`;
  4. runs `cargo xtask fixtures record --target http://127.0.0.1:4646 --out target/compat-api <scenarios>`;
  5. then `cargo xtask fixtures diff fixtures/api/recorded/<name>.json target/compat-api/<name>.json` for each scenario;
  6. stops the agent with SIGTERM and fails on any difference or a non-zero agent exit.
- The scenarios that need writes are added to the default list as H7 makes them pass.

- [ ] **Step 1:** write the bats test for the dispatch. Run `./dev compat-api` → FAIL (no subcommand).
- [ ] **Step 2:** implement. Run `./dev compat-api` → `example-status` records, diffs clean, and the agent exits 0. Also run the ignored binary test of Task 16 from the script.
- [ ] **Step 3:** run all gates and a mutation run on `crates/ronin/src/agent.rs`.
- [ ] **Step 4: commit** `feat(devenv): compat-api against the dev agent`.

### H6 Review Focus

- **SIGTERM while a request is in flight:** the request finishes and the agent exits 0, without being killed mid-response (Task 14, `stops_on_shutdown`; extend it with a slow handler if serve's graceful path is not already exercised).
- **`ronin agent -dev` with port 4646 taken:** a clear error and exit 1, no panic and no hang (Task 16).
- **Single-dash pre-parsing on other commands:** `ronin version` and any future command's arguments are left alone. A value like `-bind -x` cannot become a flag (Task 15).
- **`/v1/status/leader` advertises `:4647` with no RPC listener:** a client that tries RPC there fails. That is acceptable until Raft lands, but the startup message and Q21 must say so, so nobody mistakes the dev agent for a server peers can join.
- **`compat-api` in CI:** the agent is always stopped, even when the diff fails (a `trap` in the script), so CI does not leave a process holding 4646 (Task 17).

---

## H7: Local writes

**Goal:**
- The dev agent accepts the recorded writes and carries them through: register, stop, purge, evaluate, node eligibility and allocation stop.
- A registered job is evaluated by the scheduler workers. The plan is applied and committed to the in-memory state, and the reads (H4, H5) show the result: allocations, evaluations, job summary and job status.

**Architecture:**
- **The write semantics:** what each write does to the state, as pure functions over a state transaction (`ronin-server::commit`). The FSM handlers will call these same functions once the FSM message types are documented (FSM-1). H7 builds no Nomad message type and no Raft log entry.
- **A local log (`ronin-server::log`)** owns the store, applies each write at the next index, and reports the commit to the leader. It plays the roles the runtime's docs give the Raft writer and the FSM hook.
- **The dev agent** runs the leader runtime, the scheduler workers and the local log. The HTTP API writes through a `Log` trait, so a Raft-backed log can replace the local one without touching the routes.

**Behaviour sources:**
- **Recorded write responses:**
  - `register`: `{EvalCreateIndex, EvalID, Index, JobModifyIndex, KnownLeader: false, LastContact: 0, NextToken: "", Warnings: ""}`.
  - `stop` and `purge`: as `register`, plus `VolumeEvalID: ""` and `VolumeEvalIndex: 0`, without `Warnings`.
  - `force-evaluate`: as `register`, with the job's own `JobModifyIndex`.
  - `ineligible` and `eligible`: `{EvalCreateIndex: 0, EvalIDs: null, Index, NodeModifyIndex: 0}`.
  - `stop-allocation`: `{EvalID, Index}`.
  - `eligibility-invalid`: 500 with `invalid scheduling eligibility "maybe"`.
- **Recorded state after them:**
  - The register evaluation is `job-register` with the job's priority and type. Its `CreateIndex`, `JobModifyIndex` and `SnapshotIndex` all equal the register index.
  - A job, its evaluation and the response share one index.
  - A stop writes a new version (`Version 1`, `Stop: true`, `JobModifyIndex` = the stop's index); its evaluation is `job-deregister`, and the job then reads `Status: dead`.
  - A forced evaluate is `job-register`, and an allocation stop is `alloc-stop`.
  - An allocation's `AllocModifyIndex` and `CreateIndex` are its placement's index, and its `ModifyIndex` is the client's later update.
- **The leader's own docs:** the `Outbox` fields; `committed`, `eval_committed`, `job_committed`, `job_removed`, `node_committed`; drains (`DrainWrites`), GC (`GcPlan`), deployments (`DeploymentWrites`), periodic launches (`Launch`); the applier's rule that an allocation is new while its `CreateIndex` is 0 and "the FSM sets it".

### H7 Open Questions

- **Q23 (index stamping, from the recordings):**
  - Every object a write creates or changes gets `ModifyIndex` = the write's index.
  - New objects also get `CreateIndex` (a job: only its first registration; an allocation: when its `CreateIndex` is 0).
  - An allocation's `AllocModifyIndex` is set on creation and whenever its desired status, desired description or desired transition changes, not on client updates.
  - A job's `JobModifyIndex` is set when its spec changes (register with changes, stop).
  - An evaluation's `CreateIndex` is set on creation, and its `ModifyIndex` on every write.
- **Q24 (register, provisional beyond the recordings):**
  - The job is canonicalized and validated as in `job plan`; invalid gives a 500 multierror.
  - Its version follows `job plan`'s rule: unchanged keeps the stored version, changed adds 1, new is 0.
  - It is stored with `Status: pending`, `SubmitTime` = now and `Stable: false`, and a job version is stored with it.
  - One evaluation is written in the same write: `pending`, `job-register`, the job's namespace, ID, type and priority, `JobModifyIndex` = the write's index, `CreateTime`/`ModifyTime` = now.
  - Periodic and parameterized parent jobs get no evaluation (`EvalID: ""`, `EvalCreateIndex: 0`); the periodic dispatcher and dispatch launch their children.
- **Q25 (stop and purge, provisional beyond the recordings):**
  - `DELETE /v1/job/:id` writes a new version with `Stop: true` and a `job-deregister` evaluation.
  - `?purge=true` deletes the job, its versions and its summary instead; its evaluation is also `job-deregister`.
  - A job that is not there is a 404 `job not found`.
- **Q26 (evaluate; revised by Q121 in H19):** `POST /v1/job/:id/evaluate` writes a `job-register` evaluation with the job's `ModifyIndex` as its `JobModifyIndex` (recorded; Q121). `EvalOptions.ForceReschedule` marks the job's failed allocations with `DesiredTransition.ForceReschedule: true` in the same write (provisional). A missing job is a 404 `job not found`.
- **Q27 (eligibility):**
  - Only `eligible` and `ineligible` are allowed. Anything else is a 500 with the recorded text.
  - The node's `SchedulingEligibility` changes, and the answer is the recorded zeros (`EvalCreateIndex: 0`, `EvalIDs: null`, `NodeModifyIndex: 0`) with `Index` = the write's index.
  - A missing node is a 404 `node not found`.
- **Q28 (allocation stop):** `POST /v1/allocation/:id/stop` sets `DesiredTransition.Migrate: true` on the allocation and writes an `alloc-stop` evaluation for its job (provisional field values as Q24), in one write. A missing allocation is a 404 `alloc not found`.
- **Q29 (job summary, provisional):**
  - Each write that changes a job's allocations, evaluations or the job itself recomputes its summary.
  - Per group, the allocations are counted by client status: `pending` as `Starting`, `running`, `complete`, `failed`, `lost`, `unknown`.
  - `Queued` is the group's `QueuedAllocations` in the job's newest evaluation.
  - A periodic or parameterized parent counts its children by status in `Children` (`Pending`, `Running`, `Dead`).
  - The summary is created with the job and deleted with a purge.
- **Q30 (job status, provisional; revised by Q119 in H19):**
  - Q119 replaces the stop and blocked rules below: a job with a non-terminal deployment is `running`, and a stopped job keeps its status while its `job-deregister` evaluation is pending.
  - A job is `dead` when it is stopped or has no non-terminal allocation and no pending or blocked evaluation, after it ran.
  - It is `running` while any allocation is non-terminal.
  - It is `pending` otherwise.
  - The status is recomputed with the summary.
- **Q31a (trigger constants):** `TRIGGER_JOB_REGISTER = "job-register"`, `TRIGGER_JOB_DEREGISTER = "job-deregister"` and `TRIGGER_ALLOC_STOP = "alloc-stop"` (all recorded) go into `eval_writes.rs`, with `TRIGGER_PERIODIC_JOB` (Task 20, provisional).
- **Q31 (the local log):**
  - Writes apply one at a time, each at the state's index + 1, and report to the leader in the same order.
  - An apply error halts the log, in the spirit of FSM-2: later writes are refused with `ERR_HALTED`, and the agent exits 1.
  - The `Outbox` parts that need clients or nodes (`expired`, `drain`) are applied like the others; the dev agent simply never produces them.

### Task 18: The commit layer: plans, evaluation writes, cancels and failures

**Files:** Create `crates/ronin-server/src/commit.rs` (register in `lib.rs`); Test `crates/ronin-server/tests/commit.rs`.

**Interfaces:**
- Produces:
  - `pub enum Write { Plan(Ticket, PlanResult), Evals(Ticket, EvalWrites), Cancel(Vec<Arc<Evaluation>>), Failed(Vec<Arc<Evaluation>>) }`. Later tasks add variants.
  - `pub struct Applied { pub tickets: Vec<Ticket>, pub evals: Vec<Arc<Evaluation>>, pub jobs: Vec<Arc<Job>>, pub removed_jobs: Vec<(String, String)>, pub nodes: Vec<Arc<Node>> }`.
  - `pub fn apply(txn: &mut Txn<'_>, write: Write, index: u64, now: i64) -> Result<Applied, CommitError>` stamps per Q23.
  - `pub fn report(leader: &mut Leader, applied: &Applied, index: u64)` calls `committed` for each ticket, then `eval_committed`, `job_committed`, `job_removed` and `node_committed`.
  - `pub fn writes_of(outbox: Outbox) -> Vec<Write>` splits an outbox in the order of its fields.

- [ ] **Step 1: write the tests:**
  - `a_plan_places_and_stops`: new allocations get `CreateIndex`, `ModifyIndex` and `AllocModifyIndex` = index; stops change the desired fields and `AllocModifyIndex`; a deployment and plan evaluations are written.
  - `eval_writes_update_and_create`.
  - `cancel_and_failed_write_their_status`: `canceled` / `failed` with `ModifyIndex`.
  - `report_tells_the_leader` (the broker gets the blocked evaluation; a ticket's outcome is ready).
  - `writes_of_keeps_the_outbox_order`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(server): commit layer for plans and evaluation writes`.

### Task 19: Job summaries and job status

**Files:** Create `crates/ronin-server/src/summary.rs`; modify `commit.rs` (recompute after each write for the jobs it touched); Test `tests/summary.rs`.

**Interfaces:**
- Produces:
  - `pub fn job_summary(state: &State, job: &Job, index: u64) -> JobSummary` per Q29. It keeps the stored summary's `CreateIndex`.
  - `pub fn job_status(state: &State, job: &Job) -> &'static str` per Q30.
  - `commit::apply` upserts both for every job whose allocations, evaluations or spec the write touched.

- [ ] **Step 1: write the tests:**
  - `the_recorded_summary_shape`: one running allocation gives `Running: 1`, and the rest are 0, as in `jobs.json`'s `summary`.
  - `client_statuses_are_counted`.
  - `queued_comes_from_the_newest_evaluation`.
  - `children_of_a_periodic_parent`.
  - `status_follows_allocations_and_evaluations`: pending, then running, then dead after a stop.
  - `a_plan_commit_updates_the_summary`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(server): job summaries and status on commit`.

### Task 20: The rest of the outbox

**Files:** Modify `crates/ronin-server/src/commit.rs`; Test `tests/commit.rs`.

**Interfaces:**
- Produces `Write::Expired`, `Write::Drain`, `Write::Launches`, `Write::Gc` and `Write::Deployments`, applied as their modules' docs say:
  - an expired node is written per `missed_heartbeat` (`disconnected` or `down`);
  - drain migrations mark `DesiredTransition.Migrate` with their evaluations, and complete drains clear `DrainStrategy` and set `LastDrain`;
  - launches register the child job (as Task 22's register, without a response) with an evaluation triggered by the new `TRIGGER_PERIODIC_JOB = "periodic-job"` (provisional, in `eval_writes.rs` next to the others);
  - GC deletes its targets;
  - deployment updates, allocation health and their evaluations are written.

  `writes_of` covers every outbox field.

- [ ] **Step 1: write a test per part,** with the field values each module's docs name. Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(server): commit layer for the leader's other writes`.

### Task 21: The local log and the dev agent's server

**Files:** Create `crates/ronin-server/src/log.rs`; modify `crates/ronin/src/agent.rs`; Test `crates/ronin-server/tests/log.rs` and `crates/ronin/tests/agent.rs`.

**Interfaces:**
- Produces:
  - `pub trait Log: Send + Sync + Debug { fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>>; fn reader(&self) -> StateReader; }`.
  - `pub struct LocalLog`, which owns the `StateStore` and a `LeaderHandle`. `write` applies at the next index and reports under `handle.with`. `run_outbox(self: Arc<Self>, supervisor)` loops over `handle.next_outbox()` and writes each part. A failed apply halts it (Q31).
  - The dev agent starts:
    - the leader (`Leader::new` with `LeaderConfig::default()` and the agent's clock, IDs and RNG);
    - `runtime::run` with leadership `Some(1)`;
    - a `WorkerPool` with the scheduler processor over the handle;
    - the local log's outbox loop.

    The `Api` gains `log: Arc<dyn Log>`, and `reader` comes from it.

- [ ] **Step 1: write the tests:**
  - `writes_apply_in_order_at_the_next_index`.
  - `a_failed_apply_halts_the_log`.
  - `the_outbox_loop_commits_a_submitted_plan`: a plan submitted through the handle comes back committed with its index.
  - `the_dev_agent_runs_a_scheduler`: a test hook upserts a node, a `pending` evaluation is written through the log, and the evaluation reads `complete` with an allocation placed within 5 s.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: local log drives the dev agent's server`.

### Task 22: `PUT /v1/jobs`

**Files:** Modify `crates/ronin-server/src/commit.rs` (`Write::Register { job, eval }`); create `crates/ronin-http/src/writes.rs` (routes); modify `src/lib.rs`; Test `crates/ronin-http/tests/job_writes.rs`.

**Interfaces:**
- Produces:
  - `PUT /v1/jobs` (and `POST`) reads `{Job}`. It canonicalizes and validates as in `job plan` (and `region`/`namespace` per Q1), builds the version (Q24) and the evaluation (IDs from the agent's `IdGen`), writes, and answers as recorded.
  - `pub struct JobRegisterResponse` is local if the schema has no such type, with the recorded keys.

- [ ] **Step 1: write the tests:**
  - `the_recorded_register_answer` (shape and the equal indexes).
  - `register_writes_the_job_and_its_evaluation` (fields per Q24, read back through `GET /v1/job/:id` and `/evaluations`).
  - `an_unchanged_job_keeps_its_version`.
  - `a_changed_job_gets_the_next_version`.
  - `an_invalid_job_is_the_recorded_500` (`register-invalid`).
  - `periodic_parents_get_no_evaluation`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: register jobs`.

### Task 23: Stop, purge and evaluate

**Files:** Modify `commit.rs` (`Write::Deregister`, `Write::Evaluate`) and `writes.rs`; Test `tests/job_writes.rs`.

**Interfaces:**
- Produces:
  - `DELETE /v1/job/{job_id}` (`purge` query parameter) per Q25.
  - `POST`/`PUT /v1/job/{job_id}/evaluate` per Q26.

  Both answer with the recorded shapes.

- [ ] **Step 1: write the tests:**
  - `the_recorded_stop_answer`.
  - `stop_writes_a_stopped_version` (`Version 1`, `Stop: true`, a `job-deregister` evaluation).
  - `the_recorded_purge_answer`.
  - `purge_removes_the_job` (`GET` gives the recorded 404).
  - `the_recorded_evaluate_answer` (the job's `JobModifyIndex`).
  - `force_reschedule_marks_failed_allocations`.
  - `missing_jobs_are_404`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: stop, purge and evaluate jobs`.

### Task 24: Node eligibility and allocation stop

**Files:** Modify `commit.rs` (`Write::Eligibility`, `Write::StopAlloc`) and `writes.rs`; Test `tests/node_writes.rs` and `tests/alloc_writes.rs`.

**Interfaces:**
- Produces:
  - `POST`/`PUT /v1/node/{node_id}/eligibility` (`{NodeID, Eligibility}`) per Q27.
  - `POST`/`PUT /v1/allocation/{alloc_id}/stop` per Q28.

- [ ] **Step 1: write the tests:**
  - `the_recorded_eligibility_answers` (both values).
  - `the_recorded_invalid_eligibility`.
  - `eligibility_is_written` (and `read-ineligible`'s value read back).
  - `the_recorded_allocation_stop_answer`.
  - `an_allocation_stop_marks_and_evaluates`.
  - `missing_nodes_and_allocations_are_404`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: node eligibility and allocation stop`.

### Task 25: End to end on the dev agent

**Files:** Test `crates/ronin/tests/agent.rs` (and the test hook from Task 21 that adds a node); modify `devenv/scripts/compat-api.sh` only if a scenario starts to pass (none is expected without a client).

- [ ] **Step 1: write `register_schedule_and_stop_end_to_end`** on a dev agent with one test node:
  - `PUT /v1/jobs` with the recorded register body;
  - the evaluation reads `complete`, and one allocation is placed (`pending`, since no client runs it);
  - the summary says `Starting: 1`, and the job is `pending`;
  - `DELETE` stops it: the allocation's desired status is `stop`, and a `job-deregister` evaluation completes.

  Also: `a_job_without_nodes_blocks` (no node: the evaluation is `complete` with `FailedTGAllocs`, and a `blocked` evaluation exists).
- [ ] **Step 2: run → PASS (Tasks 18–24 did the work), all gates, coverage baseline, `./dev compat-api`, and a mutation run on `commit.rs`, `summary.rs` and `log.rs`.**
- [ ] **Step 3: commit** `test: dev agent end to end`.

### H7 Review Focus

- **Two writes racing:** an HTTP register while the outbox loop commits a plan. Every write gets its own index, applies on the latest state, and reports in index order (Task 21, `writes_apply_in_order_at_the_next_index` with concurrent writers).
- **A plan whose ticket the leader no longer waits for** (leadership lost and regained): `report` must not panic on an unknown ticket (Task 18).
- **A stop while the job's evaluation is still running:** the plan of the old evaluation is re-checked by the applier and the stop wins. No allocation of the stopped job stays desired `run` (Task 25).
- **Summary drift:** the summary after any sequence of writes equals one recomputed from scratch, a property test over random writes (Task 19).
- **A halted log:** the HTTP write answers a 500 with the halt reason, not a hang, and the agent exits 1 (Task 21).


## H8: Blocking queries, filters and pagination

The read routes gain what Phase 1 lists for them and the CLI and UI rely on (spec 11 Phase 1; spec 04 API-004…006, BQ-1…3):

- **Blocking queries:** `index` and `wait` on every state read.
- **Filters:** `filter` expressions in go-bexpr syntax on the list routes.
- **Pagination:** `per_page`, `next_token` and `reverse` on the list routes.

Only the `list-filtered` step of `evaluations.toml` is recorded. Everything else comes from the public Nomad API docs (the "Blocking Queries", "Filtering" and "Pagination" sections of the HTTP API overview) and the go-bexpr README, and is provisional where the docs leave a choice (Q32–Q38). `docs/protocol/http-api.md` lists all three as open Phase 1 items.

**Spec additions:** `docs/spec/04-compatibility.md` API-004, API-005, API-006 and §Blocking queries (BQ-1…BQ-3); `docs/spec/03-architecture.md` STS-3.

### H8 Open Questions

- **Q32 (filter grammar; go-bexpr README and the Nomad "Filtering" docs):**
  - Expressions combine with `and`, `or`, `not` and parentheses. Precedence is `not`, then `and`, then `or`.
  - A match is one of ten forms, with selector `S` and value `V`:
    - `S == V`, `S != V`;
    - `S is empty`, `S is not empty`;
    - `V in S`, `V not in S`;
    - `S contains V`, `S not contains V`;
    - `S matches V`, `S not matches V`.
  - **Selectors:** identifiers (`[A-Za-z_][A-Za-z0-9_]*`) joined by `.`, or followed by `["key"]` (`Meta["team"]`, also `Meta.team`).
  - **Values:**
    - a double-quoted string with `\"` and `\\` escapes;
    - a backtick raw string;
    - or a bare word (no whitespace or parentheses), such as `50` or `true`.
  - **Keywords:** lowercase only.
  - **`matches`:** the value is a regular expression (Rust `regex`; its syntax is close to Go's RE2), searched unanchored. A regex that does not compile is a parse error.
- **Q33 (filter semantics, provisional; revised by Q132, H21):** a filter is evaluated against the JSON object the route answers for each item: its stub, or the evaluation itself. Field names are the JSON keys.
  - Revised by Q132 (recorded `backlog` `filter-jobs-unknown`, `filter-evaluations-unknown`; `backlog-client` `allocations-filter-stub-key`): a selector naming a field the item's full type has no key for is a 400, not "no value", and the filter runs over the full object while the list answers the stub. "No value" below now covers a key the type has but the item leaves out or sets `null`, and an unknown nested part, which is not checked (provisional).
  - **No value:** a selector whose path is missing, or that reaches `null`, has no value. It is not an error, because JSON alone cannot tell a missing map key from an unknown field.
  - **`==` / `!=`:**
    - a string compares as a string;
    - a number with `V` parsed as a number;
    - a bool with `V` as `true`/`false`;
    - no value: `==` is false and `!=` is true;
    - a list or object, or a `V` that does not parse as the field's type, is an evaluation error.
  - **`is empty`:** true for no value, `""`, `[]` and `{}`, and false for numbers and bools.
  - **`in` / `contains`:**
    - a list contains `V` if an element equals `V` by the `==` rules;
    - an object contains `V` if it has the key `V`;
    - a string contains `V` as a substring;
    - no value contains nothing;
    - a number or bool is an evaluation error.
  - **`matches`:** a string matches by regex search; no value never matches; anything else is an evaluation error.
  - **Negated forms:** `not …` and the negated operators invert the result, but an error stays an error.
  - **Error answers:** parse and evaluation errors are 400 with `ERR_BAD_FILTER = "invalid filter expression"` and `": <detail>"` appended (provisional text). An empty `filter` filters nothing.
- **Q34 (where, provisional):**
  - `filter` applies to `GET /v1/jobs`, `/v1/allocations`, `/v1/evaluations`, `/v1/evaluations/count` (it counts the matches) and `/v1/nodes`.
  - Pagination applies to the same lists except `count`.
  - The job sub-lists (`/v1/job/:id/allocations`, …) take neither.
  - Q16 is replaced.
- **Q35 (pagination, provisional beyond the docs' parameter names):**
  - **Parameters:** `per_page` (absent or `0` answers everything), `next_token` and `reverse=true`, which lists in the opposite order.
  - **Order:** filtering comes first, then the page. The page holds up to `per_page` matching items.
  - **Next page:** when more matching items follow, the answer carries `X-Nomad-NextToken` with the **position key** of the first item of the next page. Otherwise it carries no such header.
  - **Position key:**
    - the item's ID for evaluations, allocations, nodes and the jobs of one namespace;
    - `<namespace>.<id>` for jobs listed with `namespace=*` (namespace names hold no `.`).
  - **How a token is used:** a page starts at the first item whose key is at or past the token in list order (before or at it with `reverse`). A token whose item has gone therefore continues with the next one, and tokens round-trip (API-006).
  - **Errors:** a `per_page` that is not a number is axum's 400.
- **Q36 (blocking, BQ-1/BQ-2):**
  - **Where:** every `GET` that reads the state takes `index` and `wait`: the lists, the single-object reads, the job sub-routes, the node and evaluation allocation lists and `count`. The status routes do not.
  - **When it blocks:**
    - `index` absent or `0` never blocks;
    - a read whose index (Q7) is greater than `index` answers at once;
    - otherwise the route waits until one of the tables it reads changes after `index` (a table-level `WatchSet`, STS-3), then reads again;
    - it keeps waiting while the new index is still not greater, until the deadline.
  - **Deadline:** `wait` is a Go duration (`300ms`, `10s`, `5m`, `1h2m`, decimals allowed; units `ns`, `us`, `µs`, `ms`, `s`, `m`, `h`). It defaults to 5 min when blocking and is capped at 10 min. A jitter, uniform in `[0, wait/16)` from `Api::rng`, is added, and time comes from `Api::clock`.
  - **At the deadline:** the route answers the current read, which may carry the same index. It is not an error.
  - **Errors:** a malformed `index` or `wait` is 400 with `ERR_BAD_INDEX = "invalid index"` or `ERR_BAD_WAIT = "invalid wait"` (provisional texts).
  - **A 404 blocks too:** it carries its index.
  - **BQ-2 holds** because the index is `max_index` over the route's tables. With one writer it never decreases, deletes included, and it is at least 1 (Q7).
- **Q37 (stale, BQ-3):** `stale` is accepted and changes nothing: the dev agent is the only server. No `X-Nomad-LastContact` header is added, because the recorded reads show none.
- **Q38 (the watch):** a request dropped while blocking (the client hung up) drops its `Watch`, which unregisters. `StateReader::watch_registrations` returns to its earlier count.

### H8 Interfaces

- `ronin-structs::filter` (layer 1; `serde_json` and `regex` move to normal dependencies):
  - `pub fn parse(src: &str) -> Result<Filter, FilterError>`
  - `pub struct Filter`, with `pub fn expr(&self) -> &Expr` and `pub fn matches(&self, item: &serde_json::Value) -> Result<bool, FilterError>`
  - `pub enum Expr { And(Box<Expr>, Box<Expr>), Or(Box<Expr>, Box<Expr>), Not(Box<Expr>), Match { selector: Vec<String>, op: Op, value: Option<String> } }`
  - `pub enum Op { Equal, NotEqual, IsEmpty, IsNotEmpty, In, NotIn, Contains, NotContains, Matches, NotMatches }`. `In` and `NotIn` keep `S` as `selector` and `V` as `value`.
  - `pub enum FilterError { Parse { at: usize, message: String }, Eval { selector: String, message: String } }`
- `ronin-http::listing` (new):
  - `pub struct ListQuery { filter: Option<String>, per_page: Option<u64>, next_token: Option<String>, reverse: bool }`, which `Deserialize`s with defaults.
  - `pub fn list_page<T: Serialize>(items: Vec<(String, T)>, q: &ListQuery) -> Result<(Vec<serde_json::Value>, Option<String>), ApiError>`: the items with their position keys in list order, filtered, reversed and paged.
  - `pub fn json_list(index: u64, known_leader: bool, items: &[serde_json::Value], next: Option<&str>) -> Response`, with `HEADER_NEXT_TOKEN = "x-nomad-nexttoken"`.
  - `ERR_BAD_FILTER`.
- `ronin-http::blocking` (new):
  - `pub struct BlockingQuery { index: Option<String>, wait: Option<String>, stale: Option<String> }`
  - `pub async fn blocking(api: &Api, q: &BlockingQuery, tables: &[Table], read: impl Fn(&Snapshot) -> Result<Response, ApiError>) -> Result<Response, ApiError>`
  - `pub fn parse_wait(s: &str) -> Option<Duration>`
  - `DEFAULT_WAIT = 5 min`, `MAX_WAIT = 10 min`, `ERR_BAD_INDEX`, `ERR_BAD_WAIT`.
  - Each read handler takes `Query<BlockingQuery>` next to its own query and moves its body into `read`.

### Task 26: Filter expressions: parsing

**Files:** Create `crates/ronin-structs/src/filter.rs` (register in `lib.rs`; `regex` and `serde_json` become `[dependencies]` of `ronin-structs`); Test `crates/ronin-structs/tests/filter.rs`.

- [ ] **Step 1: write the tests** (`// req: API-005 (...)`):
  - `every_match_form_parses`: each of the ten forms of Q32 gives the expected `Expr::Match`. For example:
    - `Name == "web"` → `Match { selector: ["Name"], op: Equal, value: Some("web") }`;
    - `"a" in Tags` → `Match { selector: ["Tags"], op: In, value: Some("a") }`;
    - `Meta is not empty` → `value: None`.
  - `selectors_and_values`: `Meta["team"] == x` and `Meta.team == x` both give `["Meta", "team"]`. `` Name == `raw "q"` `` gives `raw "q"`. `Name == "a\"b"` gives `a"b`. `Priority == 50` gives `"50"`.
  - `precedence_and_grouping`: `a == 1 or b == 2 and not c == 3` is `Or(a, And(b, Not(c)))`. `(a == 1 or b == 2) and c == 3` is `And(Or(..), c)`.
  - `malformed_filters_are_parse_errors`: each of these gives `Err(FilterError::Parse { .. })`:
    - `""` (the route treats empty as no filter, but the parser rejects it);
    - `Name ==`;
    - `== "x"`;
    - `(Name == "a"`;
    - `Name === "a"`;
    - `Name == "a" and`;
    - `Name matches "("`;
    - `Name is full`;
    - `"unterminated`.
  - Run: `./dev cargo test -p ronin-structs --test filter` → FAIL (no module).
- [ ] **Step 2: implement `parse`.** Use a hand-written tokenizer and a recursive-descent parser (or, and, not, primary); no parser-generator dependency. Run → PASS. Then run the gates, the coverage gate for `ronin-structs` (≥ 95/90 per its floor) and mutants on `filter.rs`.
- [ ] **Step 3: commit** `feat(structs): parse filter expressions`.

### Task 27: Filter expressions: evaluation

**Files:** Modify `crates/ronin-structs/src/filter.rs`; Test `crates/ronin-structs/tests/filter.rs`.

- [ ] **Step 1: write the tests:**
  - `equality_by_type`, on `{"Name":"web","Priority":50,"Stop":false,"Meta":{"team":"a"},"Tags":["x","y"],"Gone":null}`:
    - true: `Name == "web"`, `Priority == 50`, `Stop == false`, `Meta.team == a`, `Gone != x`, `Missing != x`;
    - false: `Missing == x`;
    - errors: `Priority == fifty` and `Tags == x` give `Err(Eval { .. })`.
  - `emptiness`:
    - empty: `Gone`, `Missing`, `""`, `[]` and `{}`;
    - not empty: `Name` and `Priority`.
  - `membership`:
    - true: `x in Tags`, `Tags contains y`, `team in Meta`, `Name contains we`;
    - false: `z in Tags` and `x in Missing`;
    - error: `x in Priority`.
  - `regex_search`:
    - true: `Name matches "^w"` and `Name matches "e"`;
    - false: `Missing matches "."`;
    - error: `Priority matches "5"`.
  - `negations_invert_but_keep_errors`: each negated operator and `not` invert. `not Priority == fifty` is still `Err`.
  - `the_recorded_filter`: `TriggeredBy == "job-register"` applied to each item of the recorded `evaluations/list` body keeps the items of the recorded `list-filtered` body.
  - `boolean_algebra` (proptest over random expressions on the sample object): whenever `e` evaluates, `not e` evaluates to the negation. `a and b` equals `a && b` and `a or b` equals `a || b` when both sides evaluate.
  - Run → FAIL.
- [ ] **Step 2: implement `Filter::matches` per Q33.** Run → PASS, then the gates, coverage and mutants.
- [ ] **Step 3: commit** `feat(structs): evaluate filter expressions`.

### Task 28: `filter` on the list routes

**Files:** Create `crates/ronin-http/src/listing.rs`; modify `reads.rs`, `allocs.rs`, `evals.rs`, `nodes.rs` (drop `no_filter`, `ERR_NO_FILTER` and the `filter` fields of their query structs); Test `crates/ronin-http/tests/listing.rs`; replace `eval_reads::a_filter_is_not_supported_yet`.

- [ ] **Step 1: write the tests:**
  - `the_recorded_filtered_list`: over the recorded evaluations state, `GET /v1/evaluations?filter=TriggeredBy%20%3D%3D%20%22job-register%22` equals the recorded `list-filtered` body after normalization, with the recorded headers.
  - `every_list_filters`:
    - two jobs: `GET /v1/jobs?filter=Priority%20%3D%3D%2070` lists the one at priority 70;
    - two allocations by `ClientStatus`;
    - two nodes by `SchedulingEligibility`;
    - `count` counts the matches only.
  - `a_bad_filter_is_400`: a parse error and an evaluation error (`Priority == fifty`) each give 400 with a text starting `invalid filter expression: `, and no list.
  - `an_empty_filter_filters_nothing`.
  - Run → FAIL.
- [ ] **Step 2: implement `listing::{ListQuery, list_page, json_list}`** (paging can stay unimplemented: `per_page` is ignored until Task 29) and use them in the four lists and `count`. Run → PASS, then the gates, coverage and mutants on `listing.rs`.
- [ ] **Step 3: commit** `feat(http): filter list routes`.

### Task 29: Pagination

**Files:** Modify `crates/ronin-http/src/listing.rs` and the list handlers (position keys per Q35); Test `crates/ronin-http/tests/listing.rs`.

- [ ] **Step 1: write the tests:**
  - `pages_follow_the_next_token`: five evaluations with `per_page=2` give pages of 2, 2 and 1. The first two carry `X-Nomad-NextToken` equal to the ID of the next page's first item; the last carries none. The pages together equal the unpaged list.
  - `reverse_pages`: the same with `reverse=true` gives the list in reverse, paged the same way.
  - `a_token_of_a_deleted_item_continues`: take page 1, delete (through the log) the item its token names, then ask for page 2. It starts at the item after the deleted one.
  - `filter_then_page`: six allocations, three of them `failed`. `filter=ClientStatus == "failed"&per_page=2` gives 2 failed allocations and then 1, with a token only on the first page.
  - `jobs_across_namespaces_page`: jobs in `default` and `other` with `namespace=*&per_page=1`: the tokens are `<namespace>.<id>` and every job comes once.
  - `per_page_zero_is_everything` and `a_malformed_per_page_is_400`.
  - `count_ignores_paging`.
  - Run → FAIL.
- [ ] **Step 2: implement paging in `list_page`** (collect, filter, reverse, seek to the token by key comparison, take `per_page`, return the next key). Run → PASS, then the gates, coverage and mutants.
- [ ] **Step 3: commit** `feat(http): paginate list routes`.

### Task 30: Blocking queries

**Files:** Create `crates/ronin-http/src/blocking.rs`; modify every state-reading `GET` handler (Q36); Test `crates/ronin-http/tests/blocking.rs`, which uses `writable_api` with its `FakeClock` and seeded `Rng`. The tests drive time with `FakeClock::advance` and await the request on a spawned task.

- [ ] **Step 1: write the tests** (`// req: BQ-1 / BQ-2 / BQ-3 / API-004 (...)`):
  - `parse_wait_takes_go_durations`: `300ms`, `10s`, `5m`, `1h2m`, `1.5s` and `0` parse. `5`, `m`, `-1s` and `10x` do not.
  - `an_older_index_answers_at_once`: after a register at index 1, `GET /v1/jobs?index=0` and then `?index=0&wait=1s` answer at once, without advancing the clock.
  - `a_change_wakes_the_query`:
    - `GET /v1/job/web?index=<current>&wait=1m` is still pending after `advance(30s)`;
    - a write to the job wakes it;
    - the answer carries the write's index and the new job.
  - `a_change_elsewhere_does_not_wake`:
    - blocking on `/v1/jobs`, a node write leaves it pending;
    - after advancing the clock past `wait + wait/16` it answers 200 with the old index.
  - `the_wait_times_out_with_jitter`: with `wait=16s` the answer is pending at 15.9 s and has arrived by 17 s.
  - `wait_defaults_and_caps`:
    - without `wait`, an index blocks: pending at 4 min 59 s, answered by 5 min 19 s;
    - `wait=20m` is capped: pending at 9 min 59 s, answered by 10 min 38 s.
  - `bad_index_and_wait_are_400`: `index=x`, `index=-1` and `wait=10` each give 400 with the Q36 texts.
  - `every_read_route_blocks` (table-driven): every state-reading `GET` route with `index=<current>` is pending until a write that touches its tables, and then answers. The status routes ignore `index`.
  - `a_404_blocks_too`: `GET /v1/job/nope?index=<current>` waits; when the job is registered it answers 200.
  - `stale_is_accepted`: `?stale` answers as without it.
  - `a_dropped_request_unregisters`: abort a blocked request's task. `watch_registrations` is back to 0.
  - Run → FAIL.
- [ ] **Step 2: implement `blocking` and `parse_wait`, and route every handler through it.** Run → PASS, then the gates, coverage and mutants on `blocking.rs`.
- [ ] **Step 3: commit** `feat(http): blocking queries`.

### Task 31: Blocking reads on the dev agent

**Files:** Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write `a_blocking_summary_sees_the_placement`.** On a dev agent with the test node:
  - `PUT /v1/jobs` (index N);
  - then `GET /v1/job/fixture-jobs/summary?index=N&wait=10s` answers once the scheduler's plan commits, with `Summary.g.Starting == 1` and an `X-Nomad-Index` greater than N, within 10 s of real time.
- [ ] **Step 2: run.** Expected: PASS, since Tasks 26–30 did the work. Then:
  - all gates and the coverage baseline;
  - `./dev compat-api` (`example-status` still passes; the other scenarios still wait for a client);
  - mutants on `filter.rs`, `listing.rs` and `blocking.rs`.
- [ ] **Step 3: commit** `test: blocking reads on the dev agent`.

### H8 Review Focus

- **A blocking query whose wait elapses with nothing changed:** a 200 with the same index after `wait` plus jitter, never later than 10 min plus jitter, and not an error (Task 30, `the_wait_times_out_with_jitter`, `wait_defaults_and_caps`).
- **A client that hangs up while blocked:** its watch unregisters and no task lingers (Task 30, `a_dropped_request_unregisters`).
- **`filter` combined with `per_page`:** the page holds `per_page` *matching* items, and the token points past the last match, not past the last scanned item (Task 29, `filter_then_page`).
- **A `next_token` whose item was deleted between pages:** the next page continues after it, with no error and no restart from the first item (Task 29, `a_token_of_a_deleted_item_continues`).
- **A filter naming a field with a typo, or an invalid regex:** a typo is "no value" (Q33), so the list may come back empty, not as an error. That is the provisional rule to check against the docs. An invalid regex is a 400 with no partial list (Tasks 26–28).

## H9: The remaining job routes

The job routes of the public Jobs and Validate API pages that H3–H7 did not build, so that `nomad job revert`, `job scale`, `job dispatch`, `job periodic force` and `job validate` work against the dev agent (spec 04 API-001):

| Route | Method | Answer (docs sample) |
|---|---|---|
| `/v1/job/{job_id}/revert` | `POST`/`PUT` | `EvalID`, `EvalCreateIndex`, `JobModifyIndex` |
| `/v1/job/{job_id}/stable` | `POST`/`PUT` | `JobModifyIndex` |
| `/v1/job/{job_id}/scale` | `GET` (blocking) | `JobCreateIndex`, `JobID`, `Namespace`, `JobModifyIndex`, `JobStopped`, `TaskGroups{<name>: {Desired, Events, Healthy, Placed, Running, Unhealthy}}` |
| `/v1/job/{job_id}/scale` | `POST`/`PUT` | as register: `EvalCreateIndex`, `EvalID`, `Index`, `JobModifyIndex`, `KnownLeader`, `LastContact`, `Warnings` |
| `/v1/job/{job_id}/periodic/force` | `POST`/`PUT` | `EvalCreateIndex`, `EvalID` |
| `/v1/job/{job_id}/dispatch`, `…/dispatch/payload` | `POST`/`PUT` | `Index`, `JobCreateIndex`, `EvalCreateIndex`, `EvalID`, `DispatchedJobID` |
| `/v1/validate/job` | `POST`/`PUT` | `DriverConfigValidated`, `ValidationErrors`, `Warnings`, `Error` |

Nothing here is recorded. Field names and parameters come from the public docs; every rule beyond them is provisional (Q39–Q47) and should be recorded by the protocol team. Each write is one `Write` applied atomically by the commit layer, so check-and-set rules hold against concurrent writes.

### H9 Open Questions

- **Q39 (revert, provisional beyond the docs' parameters):**
  - Body `{JobID, JobVersion, TaggedVersion, EnforcePriorVersion}`. A `JobID` that is set and differs from the path is 400 `PLAN_ID_MISMATCH` (Q2). A non-empty `TaggedVersion` with a non-zero `JobVersion` is 400 `ERR_REVERT_BOTH = "specify either JobVersion or TaggedVersion"`. A non-empty `TaggedVersion` selects the version whose `VersionTag.Name` equals it.
  - In the write: a missing job is 404 `job not found`; a missing version (or tag) is 404 `ERR_NO_VERSION = "job version not found"`; an `EnforcePriorVersion` that differs from the current version is 400 `ERR_REVERT_PRIOR = "current job version does not match EnforcePriorVersion"`; the current version as target is 400 `ERR_REVERT_CURRENT = "can't revert to the current job version"`.
  - Effect: the target version's spec is registered as the next version (current + 1) with `Stable: false` and no `VersionTag`, plus a `job-register` evaluation (none for periodic and parameterized parents, as Q24). The answer is register's shape, all indexes the write's (the docs sample's differing `EvalCreateIndex` comes from two writes in Nomad; ronin writes once).
- **Q40 (stability, provisional):** body `{JobID, JobVersion, Stable}` (`JobID` as Q39). A missing job or version is 404 as Q39. The stored version gets `Stable` and `ModifyIndex` = the write's index; when it is the current version, the job gets the same (its `JobModifyIndex` stays: the spec did not change). The answer is `{Index, JobModifyIndex}` with `JobModifyIndex` = the write's index, plus the write meta fields (Q46).
- **Q41 (scale status, provisional):**
  - `Desired` is the group's `Count` in the current job. `Placed`, `Healthy` and `Unhealthy` are the group's `PlacedAllocs`, `HealthyAllocs` and `UnhealthyAllocs` in the job's newest deployment for its current version (0 without one). `Running` counts the job's allocations in the group with client status `running` and desired status `run`. `Events` is `null`: the schema has no scaling events (scaling events are not stored, Q42).
  - `JobStopped` is the job's `Stop`. It blocks on `Jobs`, `Deployment` and `Allocs`, and its index is the greatest of the three (Q7, Q36). A missing job is 404 `job not found`.
- **Q42 (scale, provisional beyond the docs):**
  - Body `{Count, Target: {Group}, Message, Error, Meta, EnforceIndex, JobModifyIndex, PolicyOverride}`. `PolicyOverride` is ignored (Sentinel is Enterprise). Route checks, each 400: no `Target.Group` (`ERR_SCALE_NO_GROUP = "missing task group name"`); a negative `Count` (`ERR_SCALE_NEGATIVE = "scaling count can't be negative"`); neither `Message` nor `Error` on a scale without `Count` (`ERR_SCALE_NO_MESSAGE = "one of Message or Error is required"`, per the docs; provisional). A scale with a `Count` needs neither (recorded `backlog` `scale-same`, `scale-two`, found in Task 107's replay).
  - `Message`, `Error` and `Meta` describe a scaling event; ronin does not store scaling events yet (no schema type), so they are accepted and dropped.
  - Without `Count`, nothing is written: the answer has `EvalID: ""`, `EvalCreateIndex: 0`, the current `JobModifyIndex` and `Index` = the state's index.
  - In the write, each 400 with its text: a group the job does not have (`ERR_SCALE_NO_SUCH_GROUP = "task group not found in job"`); an active deployment (status `running`) of the job (`ERR_SCALE_DEPLOYMENT = "job scaling blocked due to active deployment"`, the docs' 400, recorded `backlog` `scale-deploying`, Q134); a `Count` outside the group's `Scaling.Min`/`Max` when the group has a scaling policy (`ERR_SCALE_BOUNDS = "count is outside the scaling policy's bounds"`); `EnforceIndex` with a `JobModifyIndex` other than the job's (`ERR_SCALE_INDEX = "job modify index does not match"`). A missing job is 404.
  - Effect: the job with the group's new count is registered by register's version rule (Q24), with an evaluation triggered by `TRIGGER_JOB_SCALING = "job-scaling"` (provisional, next to the other triggers). The answer is register's shape.
  - Revised by Q134 (H21, recorded `backlog` `scale-same`, `scale-two`): a scale writes a new version even when the count is unchanged; the job, its evaluation and the answer's `Index` are three ranks; the answer carries `KnownLeader: true`.
- **Q43 (validate; the answer revised by Q145, H23, and settled by the `validation` replay, Task 116):** the body is `{Job}` as in register; a body without a `Job` key is taken as the job itself (the docs say the body "contains the entire job file"; provisional). The job is canonicalized and validated as in register. The answer is 200 `{DriverConfigValidated: true, ValidationErrors, Warnings: "", Error}` (recorded `validation` `validate-*`): `ValidationErrors` is the text of each top-level item, nested frames included (`null` when none), and `Error` their multierror text, register's refusal (`""` when none). A malformed body is 400 `ERR_BAD_BODY` (provisional). No index headers (nothing is read from the state).
- **Q44 (periodic force, provisional):** the route asks the leader's dispatcher for a forced launch and writes it itself, so the answer can carry its evaluation. A missing job is 404 `job not found`; every other `ForceError` is a 500 with its text, and without a leader handle the answer is 500 `ERR_NO_LEADER = "No cluster leader"`. The child and its `periodic-job` evaluation are written as the outbox's launches are (Task 20). The answer is `{EvalCreateIndex, EvalID, Index}` plus the write meta fields (Q46).
- **Q45 (dispatch, provisional beyond the docs):**
  - Body `{Payload, Meta, IdPrefixTemplate}`; query `idempotency_token`. `Payload` is base64 (malformed is 400 `ERR_BAD_BODY`) and at most 16384 bytes decoded (`ERR_PAYLOAD_SIZE = "payload exceeds maximum size of 16384 bytes"`, 400). `…/dispatch/payload` takes the raw body as the payload and no meta.
  - Route checks against the snapshot, each 400: the job is not parameterized (`ERR_NOT_PARAMETERIZED = "job is not parameterized"`); it is stopped (`ERR_DISPATCH_STOPPED = "can't dispatch a stopped job"`); its `ParameterizedJob.Payload` is `forbidden` and a payload is given, or `required` and none is (`ERR_PAYLOAD_FORBIDDEN = "payload is not allowed"`, `ERR_PAYLOAD_REQUIRED = "payload is required"`); a `MetaRequired` key is missing or a key is in neither `MetaRequired` nor `MetaOptional` (`ERR_META_MISSING = "missing required meta keys: {keys}"`, `ERR_META_UNEXPECTED = "unexpected meta keys: {keys}"`, keys sorted, comma-separated). A missing job is 404.
  - The child: ID `<parent>/dispatch-<unix seconds>-<first 8 hex digits of a new UUID>` (the docs sample), or `<parent>/dispatch-<template>-<unix seconds>-<8 hex>` with `IdPrefixTemplate`; `Name` = ID; `ParentID` = the parent's ID; `Dispatched: true`; `ParameterizedJob: null`; `Payload`; `Meta` = the parent's meta overlaid with the dispatch meta; `DispatchIdempotencyToken`; otherwise the parent's spec. It is registered as a new job (version 0) with a `job-register` evaluation, and the parent's summary counts it (Q29).
  - Where the checks run (revised 2026-12-13 with the H9 minors): the write derives the child from the stored parent (`Write::Dispatch` carries the request, the time and the ID suffix), so every check above applies to the state the write commits to; a refusal is `CommitError::Rejected` (400) or `NotFound` (404).
  - Idempotency: when a child of the parent with the same non-empty token exists (any status), nothing is written and the answer names that child: `DispatchedJobID` its ID, `JobCreateIndex` its `CreateIndex`, `EvalID: ""`, `EvalCreateIndex: 0`, `Index` the state's index. The write re-checks parent and token, so concurrent dispatches with one token create one child.
- **Q46 (write meta fields):** the new write answers that have no schema type also carry `KnownLeader: false`, `LastContact: 0` and `NextToken: ""`, as every recorded write answer does.
- **Q47 (status codes of write-time checks):** a commit-time refusal that the docs call a client error is answered 400 with its text through a new `CommitError::Rejected(String)`; `CommitError::Refused` stays 500.

### H9 Interfaces

- `ronin-server::commit` gains:
  - `CommitError::Rejected(String)` (400, Q47) and `CommitError::Duplicate { id: String, create_index: u64 }` (the idempotent dispatch answer).
  - `pub enum VersionRef { Number(u64), Tag(String) }`.
  - `Write::Revert { namespace: String, job_id: String, target: VersionRef, enforce_prior: Option<u64>, eval_id: String }`
  - `Write::Stability { namespace: String, job_id: String, version: u64, stable: bool }`
  - `Write::Scale { namespace: String, job_id: String, group: String, count: i64, enforce_index: Option<u64>, eval_id: String }`
  - `Write::Dispatch { child: Box<Job>, eval_id: String }` (answered by `CommitError::Duplicate` when the token is taken; the route turns that into Q45's idempotent answer): re-checks that the parent (`child.parent_id`) is still a parameterized, running job and that no child carries the token, then registers the child.
- `ronin-server::eval_writes::TRIGGER_JOB_SCALING`.
- `ronin-server::dispatch` (new): `pub fn dispatched_child(parent: &Job, request: &DispatchRequest, now_unix: i64, suffix: &str) -> Result<Job, DispatchError>` with `pub struct DispatchRequest { pub payload: Vec<u8>, pub meta: BTreeMap<String, String>, pub id_prefix_template: String, pub idempotency_token: String }` and `pub enum DispatchError` (one variant per Q45 route check; `Display` gives the texts). The texts' constants live here.
- `PeriodicDispatcher::force` and `Leader::force_periodic` return the `Launch` and no longer queue it in the outbox (the pending entry stays, so overlap and same-second checks still see it); the caller writes it.
- `ronin_http::Api` gains `pub leader: Option<LeaderHandle>`; the dev agent sets it, read-only test APIs leave it `None`.
- `ronin-http::job_routes` (new) holds the H9 handlers and their local answer types: `JobStabilityResponse`, `JobScaleStatus` with `TaskGroupScaleStatus`, `PeriodicForceResponse`, `JobDispatchResponse`, `JobValidateResponse`. Revert and scale answer `JobRegisterResponse`.

### Task 32: Revert and stability

**Files:** Modify `crates/ronin-server/src/commit.rs`; create `crates/ronin-http/src/job_routes.rs` (register in `lib.rs`, routes in `router`); modify `crates/ronin-http/src/writes.rs` (`refused` maps `Rejected` to 400); Test `crates/ronin-server/tests/commit.rs`, `crates/ronin-http/tests/job_routes.rs`.

**Interfaces:** Produces `CommitError::Rejected`, `VersionRef`, `Write::Revert`, `Write::Stability`; `POST`/`PUT /v1/job/{job_id}/revert` and `/stable`.

- [ ] **Step 1: write the tests:**
  - commit: `revert_registers_the_target_spec_as_the_next_version` (v0 count 1, v1 count 3; revert to 0 gives v2 with count 1, `Stable: false`, a `job-register` evaluation); `enforce_prior_version_is_checked_in_the_write` (a register lands between the route's read and the revert: the write is `Rejected(ERR_REVERT_PRIOR)`); `revert_by_tag`; `revert_to_the_current_version_is_rejected`; `stability_marks_the_version_and_the_current_job` (`JobModifyIndex` unchanged, `ModifyIndex` = index); `stability_of_an_old_version_leaves_the_job`.
  - http: `revert_answers_like_register`; `revert_errors` (path/body mismatch 400, both selectors 400, missing job 404, missing version 404 `job version not found`, prior mismatch 400); `stable_answers_its_index`; `stable_of_a_missing_version_is_404`.

  Run `./dev cargo test -p ronin-server --test commit revert stability` and `-p ronin-http --test job_routes` → FAIL (no such variants/routes).
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: revert jobs and mark versions stable`.

### Task 33: Scale status

**Files:** Modify `crates/ronin-http/src/job_routes.rs`; Test `crates/ronin-http/tests/job_routes.rs`.

**Interfaces:** Produces `GET /v1/job/{job_id}/scale` (Q41), blocking via `blocking(&api, &b, &[Table::Jobs, Table::Deployment, Table::Allocs], …)`.

- [ ] **Step 1: write the tests:** `scale_status_has_the_docs_shape` (exactly the sample's keys, `Events: null`); `scale_status_counts` (a deployment with `PlacedAllocs 2, HealthyAllocs 1, UnhealthyAllocs 1`, one running allocation and one desired `stop`: `Placed 2, Healthy 1, Unhealthy 1, Running 1`, `Desired` = count); `a_deployment_of_an_older_version_is_ignored`; `scale_status_of_a_missing_job_is_404`; `scale_status_blocks` (a write to the job's allocations wakes it). Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): job scale status`.

### Task 34: Scale

**Files:** Modify `commit.rs`, `eval_writes.rs`, `job_routes.rs`; Test `crates/ronin-server/tests/commit.rs`, `crates/ronin-http/tests/job_routes.rs`.

**Interfaces:** Produces `Write::Scale`, `TRIGGER_JOB_SCALING`, `POST`/`PUT /v1/job/{job_id}/scale` (Q42).

- [ ] **Step 1: write the tests:**
  - commit: `scale_registers_the_new_count` (next version, `job-scaling` evaluation); `scale_to_the_same_count_keeps_the_version`; `scale_to_zero`; `scale_is_rejected_during_a_deployment`; `scale_respects_the_policy_bounds` (min 1, max 3: 0 and 4 rejected, 3 accepted); `enforce_index_is_checked`; `an_unknown_group_is_rejected`.
  - http: `scale_answers_like_register`; `scale_without_count_writes_nothing` (state index unchanged, `EvalID: ""`); `scale_request_errors` (no group, negative count, no message: 400 with the Q42 texts; missing job 404; active deployment 400 `ERR_SCALE_DEPLOYMENT`).

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: scale task groups`.

### Task 35: Validate

**Files:** Modify `job_routes.rs`; Test `crates/ronin-http/tests/job_routes.rs`.

**Interfaces:** Produces `POST`/`PUT /v1/validate/job` (Q43).

- [ ] **Step 1: write the tests:** `a_valid_job_validates` (`ValidationErrors: null`, `Error: ""`, `DriverConfigValidated: false` (superseded: `true` since H23 Task 113, recorded, Q145), `Warnings: ""`, status 200, no `X-Nomad-Index`); `an_invalid_job_lists_its_problems` (no task groups: `ValidationErrors: ["Missing job task groups"]`, `Error` the recorded multierror text); `a_bare_job_body_validates_too`; `a_malformed_body_is_400`; `validate_writes_nothing`. Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): validate jobs`.

### Task 36: Periodic force

**Files:** Modify `crates/ronin-server/src/periodic.rs`, `leader.rs`; modify `crates/ronin-http/src/lib.rs` (`Api::leader`), `job_routes.rs`, `crates/ronin/src/agent.rs` (set `leader`), `crates/ronin-http/tests/common/mod.rs` (a new `leading_api() -> (Api, Arc<LocalLog>, Arc<FakeClock>)` like `writable_api_with_clock`, with `leader` set and leadership established by `Leader::establish`; the existing helper stays without leadership, so the other write tests are unchanged); Test `crates/ronin-server/tests/periodic.rs` (adapt the force tests), `crates/ronin-http/tests/job_routes.rs`.

**Interfaces:** Consumes `Write::Launches` (Task 20). Produces the changed `force`/`force_periodic` (return `Launch`), `Api::leader`, `POST`/`PUT /v1/job/{job_id}/periodic/force` (Q44).

- [ ] **Step 1: write the tests:**
  - server: `a_forced_launch_is_not_queued` (after `force`, `take()` is empty; a second `force` in the same second is `Exists`); adapt the existing force tests to the `Launch` return.
  - http: `periodic_force_launches_a_child` (the child `<parent>/periodic-<unix>` exists with `ParentID`, its evaluation is `periodic-job`, the answer's `EvalID`/`EvalCreateIndex`/`Index` match it); `a_forced_launch_is_written_once` (after the outbox loop runs, still one child and one evaluation); `periodic_force_errors` (missing job 404; a non-periodic job 500 `job is not periodic`; twice in one second 500 `job "…" already exists`; an `Api` without a leader 500 `No cluster leader`).

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: force periodic launches over HTTP`.

### Task 37: Dispatch

**Files:** Create `crates/ronin-server/src/dispatch.rs` (register in `lib.rs`); modify `commit.rs`, `job_routes.rs`; Test `crates/ronin-server/tests/dispatch.rs`, `crates/ronin-server/tests/commit.rs`, `crates/ronin-http/tests/job_routes.rs`.

**Interfaces:** Produces `dispatched_child`, `DispatchRequest`, `DispatchError`, `Write::Dispatch`, `CommitError::Duplicate`; `POST`/`PUT /v1/job/{job_id}/dispatch` and `/dispatch/payload` (Q45).

- [ ] **Step 1: write the tests:**
  - dispatch: `the_child_follows_the_docs_id` (`example/dispatch-1767225600-0000000a`-style for a fixed time and suffix); `a_prefix_template_goes_into_the_id`; `meta_is_overlaid`; `payload_rules` (forbidden/required/optional); `meta_rules` (missing required, unexpected key; texts with sorted keys); `a_non_parameterized_or_stopped_parent_is_refused`.
  - commit: `dispatch_registers_the_child_and_its_evaluation`; `a_second_dispatch_with_the_token_is_a_duplicate`; `a_parent_stopped_before_the_write_is_rejected`.
  - http: `dispatch_answers_the_docs_shape`; `payload_size_limit` (16384 bytes accepted, 16385 is 400 `ERR_PAYLOAD_SIZE`); `bad_base64_is_400`; `the_raw_payload_route`; `idempotent_dispatch_names_the_existing_child`; `the_parent_summary_counts_children`; `dispatch_of_a_missing_job_is_404`.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: dispatch parameterized jobs`.

### Task 38: The job routes on the dev agent

**Files:** Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write `job_routes_end_to_end`** on a dev agent with one test node:
  - register a service job (count 1), then `POST …/scale` to 2: the `job-scaling` evaluation completes with two allocations placed, and `GET …/scale` says `Desired: 2`;
  - `POST …/revert` to version 0: version 2 has count 1, and its evaluation stops one allocation;
  - `POST …/stable` on version 2: `GET /v1/job/:id` reads `Stable: true`;
  - register a parameterized batch job and dispatch it: the child's evaluation completes with one allocation;
  - register a periodic batch job (enabled, hourly) and force it: the child and its evaluation exist once;
  - `POST /v1/validate/job` with the register body: no errors.
- [ ] **Step 2: run → PASS (Tasks 32–37 did the work),** all gates, coverage baseline, `./dev compat-api` (`example-status` still passes), and mutants on `job_routes.rs`, `dispatch.rs` and the changed parts of `commit.rs` and `periodic.rs`.
- [ ] **Step 3: commit** `test: the job routes on the dev agent`.

### H9 Review Focus

- **A revert racing a register:** `EnforcePriorVersion` is checked inside the write, never only against the route's snapshot (Task 32, `enforce_prior_version_is_checked_in_the_write`).
- **A dispatch whose parent is stopped or purged between the route's checks and the write, or two dispatches with one idempotency token:** one child at most, and no child of a stopped parent (Task 37, commit tests).
- **A payload at the size limit:** the limit is on decoded bytes: 16384 accepted, 16385 refused (Task 37, `payload_size_limit`).
- **A forced periodic launch:** written once, by the route, and not again by the outbox loop; a second force in the same second is an error, not a second child (Task 36).
- **Scaling to 0, or past a scaling policy, or during a deployment:** 0 is a valid count; out-of-bounds and active-deployment scales are 400 and write nothing (Task 34).

## H10: Request and response conventions

The conventions every route shares (spec 04 API-004, API-008, BQ-3), taken from the 2.0.7 reference agent instead of guessed. The public HTTP API overview (https://developer.hashicorp.com/nomad/api-docs) names `pretty`, gzip, `X-Nomad-LastContact` and the token headers but leaves the details open. On 2026-12-13 they were observed black-box (CR-2) with `curl` against the `nomad-reference` compose service (`hashicorp/nomad:2.0.7`, `./dev compose --profile reference up -d`). Task 39 turns the observations into recorded fixtures. The recording is the reference; where it differs from the list below, the recording wins and the later tasks follow it.

**Observed (2.0.7, to be fixed as fixtures by Task 39):**

- **`pretty`:**
  - It is on whenever the key is present, unless its value is exactly `0`. `?pretty`, `=true`, `=false`, `=FALSE`, `=f`, `=no`, `=00`, `=1` and `=-1` all format; only `=0` does not.
  - JSON is indented by 4 spaces, and the body ends with `\n`.
  - Writes are formatted too (`PUT /v1/jobs?pretty`). Text errors are unchanged. Headers do not change except `Content-Length`.
- **Compression:**
  - `Accept-Encoding: gzip` gives `Content-Encoding: gzip`, also for a 16-byte body and for a text 404.
  - `deflate` is offered too, as raw DEFLATE (RFC 1951; the body starts `00 10 00 ef ff`, not a zlib header). With `deflate, gzip;q=0.5`, deflate wins: the highest q-value.
  - `gzip;q=0`, `*`, `br`, `identity` and upper-case `GZIP` are not compressed.
  - Every response carries `Vary: Accept-Encoding`, compressed or not.
- **`X-Nomad-LastContact: 0`:** it is on every state read, 200 or 404, blocking or not, stale or not. It is not on the status routes (`/v1/status/leader`) or on writes. The recordings never showed it only because each scenario lists the headers it keeps (`normalize.headers`). Q37 and BQ-3's "stale reads set it" are revised: every state read sets it.
- **`X-Nomad-Protocol: HTTP/1.1`:** it is on every response (reads, writes, errors, status).
- **Tokens:** without ACLs, `X-Nomad-Token: garbage`, `Authorization: Bearer garbage`, `Authorization: Basic …`, a bare `Authorization: garbage` and `?token=x` all answer 200, as without them.
- **`HEAD /v1/jobs`:** 405 `Method Not Allowed`, text/plain. axum answers `HEAD` on every `GET` route, so ronin differs here today.

**Observed, outside H10 (for a follow-up milestone, recorded by Task 39 in a separate scenario so the facts are kept):**

- A read of an empty table answers `X-Nomad-Index: 0` (`GET /v1/jobs` on a fresh agent; also the 404 of a missing job). This contradicts spec 04 BQ-2 ("never 0, minimum 1") and Q7. It needs a ruling on the spec before code changes.
- `/v1/evaluations?per_page=1` answers `X-Nomad-Nexttoken: <CreateIndex>.<ID>` (`15.71e49c28-…`), not the bare ID of Q35.
- `POST /v1/job/:id/evaluate` with body `{}` is 400 `Job ID must be specified`; an empty body evaluates. ronin accepts `{}` today (Q26).

Not in H10: CORS and `http_api_response_headers` (API-008) are agent configuration, which waits for a config protocol doc (H6).

### H10 Open Questions

- **Q48 (flags, recorded):** `pretty` is on when present and its value is not exactly `0`. `stale` changes nothing visible on one server (LastContact is always set), so no rule is needed for it.
- **Q49 (`pretty`, recorded):** a JSON body is re-encoded with a 4-space indent and a trailing `\n`, and keys stay in the order ronin serializes them. A text body (`text/plain`) passes unchanged.
- **Q50 (compression, recorded; provisional where marked):**
  - Codings are matched case-sensitively (`gzip`, `deflate`), each with its q-value (default 1, `q=0` refuses). The highest q wins; on a tie, gzip wins (provisional: not observed).
  - `*` and unknown codings are ignored.
  - deflate is raw RFC 1951. Every body is compressed whatever its size or status.
  - `Vary: Accept-Encoding` goes on every response.
  - Compression runs after `pretty`. It buffers the whole body, which is fine for every H10 route; the streaming routes (API-007) need streaming compression later.
  - The work uses `flate2` (already a workspace dependency); no new crate.
- **Q51 (LastContact, recorded):** every state read (everything that goes through `blocking`), 200 or 404, carries `X-Nomad-LastContact: 0`. The dev agent is its own leader, so the value is 0. Status routes and writes carry none.
- **Q52 (tokens, recorded):** `X-Nomad-Token`, `Authorization` (any scheme) and `?token=` are accepted and ignored on every route until ACLs exist.
- **Q53 (protocol header, recorded; provisional for HTTP/2):** every response carries `X-Nomad-Protocol` with the request's HTTP version as `HTTP/1.1`, `HTTP/1.0` or `HTTP/2.0`. Only HTTP/1.1 was observed.
- **Q54 (`HEAD`, recorded):** `HEAD` on any route is 405 with the recorded body and `text/plain; charset=utf-8`.

### H10 Interfaces

- `xtask::fixtures` (Task 39):
  - A step gains `raw: bool` (default false): the body is recorded as its exact text under `"raw"` instead of parsed JSON.
  - A compressed response (`Content-Encoding: gzip` or `deflate`) is recorded as `{"encoding": <coding>, "body": <the decoded body, parsed or raw as above>}`.
  - `diff` compares both forms. `compat-api` replays them against ronin.
- `ronin-http::response`: `pub fn pretty_flag(value: Option<&str>) -> bool` (Q48), `pub const HEADER_LAST_CONTACT: &str = "x-nomad-lastcontact"` and `pub const HEADER_PROTOCOL: &str = "x-nomad-protocol"`.
- `ronin-http::conventions` (new), `axum::middleware::from_fn` middlewares in this order, outermost first:
  1. `compress` (Q50);
  2. `protocol_and_head` (Q53, Q54: adds `X-Nomad-Protocol`, answers `HEAD` with 405);
  3. `pretty` (Q49).
- `ronin-http::blocking::block` adds `HEADER_LAST_CONTACT: 0` to every answer, including a 404. `ApiError::NotFound` gains `last_contact: bool`; it is `true` from `blocking` and `false` elsewhere (writes).

### Task 39: Record the conventions

**Files:** Modify `xtask/src/fixtures.rs` (raw and compressed bodies; `flate2` from the workspace becomes a normal dependency of `xtask`); create `fixtures/api/scenarios/conventions.toml` and `fixtures/api/scenarios/followups.toml`; record `fixtures/api/recorded/conventions.json` and `followups.json` with `fixtures/api/record.sh` (2.0.7 image), twice, compared with `cargo xtask fixtures diff`; modify `docs/protocol/http-api.md` ("Observed conventions": a section per convention above, citing the scenario, CR-1); Test `xtask/src/fixtures.rs` unit tests.

**Interfaces:** Produces the recorder forms above and the two recordings later tasks test against.

- [ ] **Step 1: write the recorder tests:** `raw_bodies_keep_their_text` (`[\n    {` stays byte for byte, including the trailing `\n`); `compressed_bodies_are_decoded_and_marked` (gzip and raw deflate bodies from flate2 decode to `{"encoding": "gzip", "body": …}`, and a raw step keeps the decoded text); `diff_compares_raw_and_encoded_forms`. Run `./dev cargo test -p xtask fixtures` → FAIL.
- [ ] **Step 2: implement.** Run → PASS.
- [ ] **Step 3: write `conventions.toml`.** Use only steps whose bodies are deterministic, keeping `content-type`, `content-encoding`, `vary`, `x-nomad-index`, `x-nomad-knownleader`, `x-nomad-lastcontact` and `x-nomad-protocol`:
  - pretty: `/v1/jobs?pretty` (raw) after one registration, `?pretty=false` (raw), `?pretty=0` (raw), `/v1/evaluations/count?pretty` (raw), `PUT /v1/jobs?pretty` (raw);
  - compression: `/v1/jobs` with `gzip`, `deflate`, `deflate, gzip;q=0.5`, `gzip;q=0`, `*`, `GZIP`, and `/v1/job/gone` with `gzip`;
  - LastContact: `/v1/jobs`, `?stale`, a blocking `?index=<captured>&wait=1s`, `/v1/job/gone`, `/v1/status/leader`, a register;
  - tokens: `/v1/jobs` with each header form and with `?token=x`;
  - `HEAD /v1/jobs`.

  Write `followups.toml` with the three steps outside H10 (empty-table index, the evaluations next token, evaluate with `{}`).
- [ ] **Step 4: record** both, twice, and diff (`fixtures/api/record.sh /tmp/a …`, again into `/tmp/b`, `cargo xtask fixtures diff`): equal. Compare with the "Observed" list above. Where they differ, the recording wins: write a ruling in the ledger, and correct Q48–Q54 and the later tasks before Task 40.
- [ ] **Step 5: commit** `feat(xtask): record raw and compressed bodies; conventions scenarios`.

### Task 40: `pretty`

**Files:** Create `crates/ronin-http/src/conventions.rs` (register in `lib.rs`, layer in `router`); modify `src/response.rs` (`pretty_flag`); Test `crates/ronin-http/tests/conventions.rs`.

- [ ] **Step 1: write the tests:**
  - `the_pretty_flag`: on for `Some("")`, `"true"`, `"false"`, `"FALSE"`, `"f"`, `"no"`, `"00"`, `"1"`, `"-1"`; off for `None` and `"0"`.
  - `pretty_matches_the_recording`: the recorded raw bodies of `conventions.json`'s pretty steps (for example, an empty list is `"[]\n"`) are what ronin answers for the same requests.
  - `pretty_formats_writes`.
  - `pretty_leaves_text_alone`: the 404 text is unchanged, and `X-Nomad-Index`, `X-Nomad-KnownLeader` and `X-Nomad-NextToken` survive; `Content-Length` is the new body's.

  Run `./dev cargo test -p ronin-http --test conventions` → FAIL.
- [ ] **Step 2: implement `pretty`** (Q49; `serde_json`'s `PrettyFormatter::with_indent(b"    ")`, then `\n`; a body that is not JSON passes through). Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): pretty JSON as recorded`.

### Task 41: Compression and the shared headers

**Files:** Modify `conventions.rs` (`compress`, `protocol_and_head`), `src/lib.rs`; `flate2` (workspace) becomes a dependency of `ronin-http`; Test `tests/conventions.rs`.

- [ ] **Step 1: write the tests:**
  - `compression_follows_accept_encoding`: one case per recorded compression step, with the coding (or none) and the decoded body equal to the uncompressed answer; deflate is checked with `flate2::read::DeflateDecoder`, which reads raw DEFLATE.
  - `ties_prefer_gzip`: `gzip, deflate` gives gzip (Q50, provisional).
  - `vary_on_every_response`: a read, a write, a 404, a 500 and a status route carry `Vary: Accept-Encoding`.
  - `the_protocol_header`: the same five carry `X-Nomad-Protocol: HTTP/1.1`.
  - `head_is_refused`: `HEAD /v1/jobs` and `HEAD /v1/status/leader` match the recorded 405.
  - `compressed_pretty`: `?pretty` with gzip decompresses to the recorded raw body.

  Run → FAIL.
- [ ] **Step 2: implement** (Q50, Q53, Q54). Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): compression, Vary and X-Nomad-Protocol as recorded`.

### Task 42: LastContact and tokens

**Files:** Modify `crates/ronin-http/src/blocking.rs`, `src/response.rs` (`ApiError::NotFound { last_contact }` and every constructor); Test `crates/ronin-http/tests/blocking.rs` (replace `stale_is_accepted`), `tests/conventions.rs`.

- [ ] **Step 1: write the tests:**
  - `every_state_read_carries_last_contact`: the recorded LastContact steps: a list, `?stale`, a blocking read after its wake-up, and a 404 carry `X-Nomad-LastContact: 0`; `/v1/status/leader` and a register carry none.
  - `tokens_are_ignored`: each recorded token step answers like the plain read; a write with a token is written.
  - The H8 test `a_closed_connection_unregisters` serves through `router`, so it covers a hung-up long poll with the new middlewares in place. It must still pass unchanged.

  Run → FAIL.
- [ ] **Step 2: implement** (Q51, Q52). Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): last contact on every state read`.

### Task 43: The conventions replayed against ronin

**Files:** Modify `devenv/scripts/compat-api.sh` (add `conventions` to the scenarios it replays and requires to pass); Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write `conventions_over_a_socket`:** a raw HTTP/1.1 request to a dev agent, `GET /v1/jobs?pretty` with `Accept-Encoding: gzip` and `X-Nomad-Token: t`. It answers 200 with `Content-Encoding: gzip`, `Vary`, `X-Nomad-Protocol`, `X-Nomad-LastContact: 0`, and a body that gunzips to `"[]\n"`.
- [ ] **Step 2: run → PASS;** then `./dev compat-api conventions` → the recorded `conventions` scenario passes against the dev agent; `example-status` still passes. Then all gates, the coverage baseline, and mutants on `conventions.rs`, `blocking.rs` and the changed `response.rs`.
- [ ] **Step 3: commit** `test: the conventions replayed against the dev agent`.

### H10 Review Focus

- **A long-polling blocking query with compression:** the buffering waits only for the answer, and a client that hangs up still drops its watch (Task 42 keeps `a_closed_connection_unregisters`).
- **`Accept-Encoding` forms not recorded:** whitespace and case in parameters (`gzip ; q=0.5`, `gzip;Q=0`), a malformed q-value, repeated headers: no panic. A malformed q counts as refusing the coding (Task 41, a test per form).
- **`pretty` on bodies that are not JSON objects:** a JSON string (`/v1/status/leader`), an empty list, and a text error (Task 40).
- **Headers the middlewares must not drop or duplicate:** `X-Nomad-Index`, `X-Nomad-KnownLeader`, `X-Nomad-NextToken`, and a single `Content-Length` (or none) after re-encoding and compression (Tasks 40, 41).
- **`HEAD` and `OPTIONS` on routes with several methods** (`/v1/jobs` has GET, PUT and POST): `HEAD` is the recorded 405. `OPTIONS` stays what axum answers today unless Task 39 records otherwise (Task 41).

## H11: Follow-ups and deployments

Two parts, both taken from the 2.0.7 reference instead of guessed (CR-2):

- the differences H10 recorded in existing routes (`followups.toml`), and more of the same family found on 2026-12-13;
- the deployment route group: public API docs https://developer.hashicorp.com/nomad/api-docs/deployments for routes and bodies, the reference for everything else.

On 2026-12-13 a service job with `Canary: 1` and `HealthCheck: task_states` was driven through five versions with `curl` against the `nomad-reference` compose service. Task 44 turns the list below into recordings. The recording is the reference; where it differs from this list, the recording wins.

**Decided by the user (2026-12-13):** follow the reference on the empty-table index. Spec 04 BQ-2 becomes "never goes backwards; a table never written answers 0, as 2.0.7 does" (Task 45).

**Observed: existing routes**

- **Empty tables:** a read of a table never written answers `X-Nomad-Index: 0` (`followups.toml`).
- **List order and tokens:**
  - `/v1/evaluations`, `/v1/allocations` and `/v1/deployments` list by `CreateIndex`, then ID, not by ID.
  - Their next token is `<CreateIndex>.<ID>` of the first item of the next page. With `reverse=true` the order and the token turn around.
  - A token's index is compared as a number (`100.a` after index 81 gives `[]`).
  - A token without `.` starts at that index (`58` lists from 58 on).
  - A token that is no number (`x`) gives `[]`, status 200.
  - `/v1/jobs` and `/v1/nodes` keep their ID order.
  - `/v1/job/:id/deployments` lists by ID.
- **UUID prefixes:**
  - On `/v1/evaluations`, `/v1/allocations`, `/v1/nodes` and `/v1/deployments`, `prefix` is a UUID prefix. Hyphens are dropped (`c-d` = `cd`).
  - An odd number of hex digits is 500 `<what> lookup failed: index error: Input (without hyphens) must be even length`.
  - A non-hex character is 500 `<what> lookup failed: index error: Invalid UUID: encoding/hex: invalid byte: U+0078 'x'`, with the character and its code point.
  - `<what>` is `eval`, `alloc` and `node`. `/v1/deployments` has no `<what> lookup failed: ` lead.
  - `/v1/jobs?prefix=w` is a plain string prefix.
- **`evaluate` with a body:** `{}` is 400 `Job ID must be specified`, and an empty body evaluates (`followups.toml`). Task 44 records `{"JobID": "other"}` and `{"JobID": <the path's>}`.
- **Trailing slashes:**
  - `GET /v1/job` is 307 with `Location: /v1/job/`, `text/html; charset=utf-8` and the body `<a href="/v1/job/">Temporary Redirect</a>.` plus `\n\n`.
  - `/v1/job/` is the read of the job `""`: 404 `job not found` with the read headers.
  - `/v1/jobs/` is an unknown path.
  - Task 44 records the other prefixes ronin serves.

**Observed: deployments**

- **Reads:**
  - `GET /v1/deployment/:id` returns the deployment. Its read headers are as for other reads. A missing ID is 404 `deployment not found`.
  - `GET /v1/deployment/allocations/:id` returns allocation stubs as in `/v1/allocations`. A missing ID is 200 `[]`.
  - `GET /v1/deployments` and `GET /v1/job/:id/deployments` are as above.
- **Writes:**
  - All writes answer `{"DeploymentModifyIndex", "EvalCreateIndex", "EvalID", "Index", "RevertedJobVersion"}` (`null` unless reverted), with `X-Nomad-Index` = `Index`.
  - Body checks:
    - a body without `DeploymentID` is 400 `DeploymentID must be specified`;
    - another ID than the path's is 400 `Deployment ID does not match`;
    - a body that is not JSON is 400 with the Go decoder's text (provisional: ronin keeps `ERR_BAD_BODY`).
  - Errors:
    - an unknown deployment is 500 `deployment not found`;
    - a terminal one is 500 `can't promote terminal deployment`, `can't pause terminal deployment` or `can't fail terminal deployment`.
- **`pause`:**
  - `{"Pause": true}` sets status `paused`, "Deployment is paused", with no evaluation (`EvalID ""`, `EvalCreateIndex 0`). Pausing twice is fine and takes a new index.
  - `{"Pause": false}` sets `running`, "Deployment is running", plus an evaluation. The "requires manual promotion" text does not come back.
- **`promote`:**
  - `{"All": true}` promotes every group with canaries, also while `paused`, which stays `paused`. An evaluation follows.
  - With neither `All` nor `Groups`, or only unknown `Groups`, the answer is still 200 with an evaluation and nothing is promoted.
  - Promoted canaries let the rollout finish: `successful`, "Deployment completed successfully".
- **`fail`:** a running deployment becomes `failed`, "Deployment marked as failed", plus an evaluation. With `AutoRevert` the description gains ` - rolling back to job version N`, `RevertedJobVersion` is N, and the job gets a new version that is a copy of N.
- **`allocation-health`:**
  - `UnhealthyAllocationIDs: [canary]` fails the deployment: "Failed due to unhealthy allocations", `UnhealthyAllocs 1`, plus an evaluation.
  - An unknown allocation is 500 `unknown alloc "<id>"`.
- **`unblock`** of a running deployment that is not multiregion: 200 with every field zero (`EvalID ""`), `X-Nomad-Index: 0`. Unknown and terminal deployments are 500 (Q70, recorded).

Not in H11:

- a dev-agent replay of deployments: the dev agent has no client, so no allocation ever becomes healthy;
- multiregion;
- deployment GC;
- the job's `deployment` read (H4).

### H11 Open Questions

- **Q61 (BQ-2 revised, recorded; user decision 2026-12-13):** `read_index` is `max_index` over the route's tables without a minimum. A table never written gives 0, and so does an empty list. Q7 otherwise stands. Blocking with `index=0` still never blocks.
- **Q62 (list order, recorded):**
  - Evaluations, allocations and deployments list by `(CreateIndex, ID)`.
  - Their position key, and so their next token, is `<CreateIndex>.<ID>`. A token parses as `<u64>` or `<u64>.<rest>` and compares by number, then by the text after the `.`.
  - A token that does not parse gives an empty page.
  - Jobs, nodes and a job's deployments keep Q35 (ID). Q8 and Q35 are revised for the three lists.
  - With `prefix`, the order stays `(CreateIndex, ID)`. This is provisional: two items sharing a prefix cannot be recorded deterministically.
- **Q63 (UUID prefixes, recorded):** the check runs before the lookup, on the prefix with hyphens dropped.
  - It fails on odd length first, then on the first non-hex character (that character's error). Recorded: `xyz` gives the length error.
  - Texts: `ERR_PREFIX_ODD = "index error: Input (without hyphens) must be even length"`, `ERR_PREFIX_HEX = "index error: Invalid UUID: encoding/hex: invalid byte: U+{code:04X} '{char}'"`.
  - The status is 500.
  - The leads are per route: `eval lookup failed: `, `alloc lookup failed: `, `node lookup failed: `, none for deployments.
- **Q64 (`evaluate` body, recorded):** an empty body evaluates. A JSON body needs `JobID`, otherwise 400 `Job ID must be specified`. Another ID than the path's is 400 `JobID not same as job name`. The same ID evaluates.
- **Q65 (trailing slash, recorded):**
  - For `/v1/job`, `/v1/node`, `/v1/allocation`, `/v1/evaluation` and `/v1/deployment`, the bare prefix is 307 to the prefix plus `/`, with the query kept (`Location: /v1/job/?pretty`). Every method redirects.
  - `GET` carries `text/html; charset=utf-8` and `<a href="{location}">Temporary Redirect</a>.` plus `\n\n`. Other methods (`PUT` recorded) carry neither content type nor body.
  - `<prefix>/` is the object read with the ID `""`, recorded per route:
    - job: 404 `job not found`, with the read headers;
    - node: 500 `missing node ID`;
    - deployment: 500 `missing deployment ID`;
    - allocation: 500 `alloc lookup failed: index error: UUID must be 36 characters`;
    - evaluation: 500 `failed to lookup eval: eval lookup failed: index error: UUID must be 36 characters`.
  - The allocation and evaluation texts name a length check, but only `""` is recorded, and ronin's own fixtures read short IDs. So only `""` gets them (Task 47 ruling); every other unknown ID stays 404.
- **Q66 (deployment reads, recorded):** as observed. `/v1/deployment/:id` blocks on `Deployment`. `/v1/deployment/allocations/:id` blocks on `Allocs` and lists the stubs of `allocs_by_deployment` in `(CreateIndex, ID)` order (provisional; one item recorded).
- **Q67 (deployment writes, recorded):**
  - The body checks come first, then the deployment's lookup and terminal check (`successful`, `failed`, `cancelled`).
  - Every write that leads to an evaluation writes the `deployment-watcher` evaluation in the same write as the deployment change.
  - `RevertedJobVersion` is `null` unless a revert is written.
  - The JSON keys are in the order shown, as the reference sends them.
- **Q68 (pause, recorded; provisional where marked):** status `paused` / `DESC_PAUSED = "Deployment is paused"`, and resume gives `running` / `DESC_RESUMED = "Deployment is running"`. While paused (provisional; the public `deployment pause` docs say a paused deployment makes no progress):
  - the watcher does not move it;
  - its progress deadlines do not run;
  - health changes are still counted.
  - A promotion is written and the status stays `paused`.
  - `fail` and `allocation-health` work on a paused deployment as on a running one (provisional; not observed).
- **Q69 (promote, recorded; provisional where marked):**
  - Promotion targets every group with canaries (`All`) or the named groups that exist and have canaries. Names that do not exist are ignored.
  - An empty target is no error: 200, plus an evaluation, and the deployment's `ModifyIndex` moves.
  - Canaries that are not all healthy stay what the watcher says today (`DeploymentError::Unhealthy`, 500, its text provisional): the reference was not seen in that state.
- **Q70 (unblock, recorded):** an unknown deployment is 500 `deployment not found`, a terminal one 500 `can't unblock terminal deployment`. A running one (paused: provisional) gets the OSS answer: every field zero and `X-Nomad-Index: 0`.

### H11 Interfaces

- **`xtask::fixtures`:**
  - the HTTP transport no longer follows redirects (`max_redirects(0)`), so a 307 is recorded as it is;
  - a capture of a JSON number is substituted as its decimal text.
- **`ronin-http::reads::read_index`** loses `.max(1)` (Q61).
- **`ronin-http::listing`:**
  - `pub fn uuid_prefix(prefix: &str, lead: &str) -> Result<String, ApiError>`: the prefix without hyphens, or `ApiError::Failed(lead + text)` per Q63.
  - `pub fn index_key(create_index: u64, id: &str) -> Vec<String>` and a token parser, so that `page` orders and compares `(u64, String)` keys for these lists (Q62).
  - `ApiError` gains `Failed(String)`: 500 with that text as text/plain (the existing `Internal` carries no text). The deployment write errors use it too.
- **`ronin-http::deployments`** (new) holds the deployment handlers and their local types:
  - `DeploymentUpdateResponse`;
  - the request bodies `DeploymentPauseRequest { DeploymentID, Pause }`, `DeploymentPromoteRequest { DeploymentID, All, Groups }`, `DeploymentAllocHealthRequest { DeploymentID, HealthyAllocationIDs, UnhealthyAllocationIDs }` and `DeploymentSpecificRequest { DeploymentID }` (fail, unblock).
- **`ronin-server::deployments`:**
  - `DEPLOYMENT_PAUSED`, `DESC_PAUSED`, `DESC_RESUMED`;
  - `DeploymentWatcher::pause(&mut self, state: &State, id: &str, pause: bool) -> Result<DeploymentUpdate, DeploymentError>`;
  - `promote` takes `only: Option<&[String]>` as today, but an empty target is `Ok` (Q69);
  - `DeploymentError::Terminal { action: &'static str }` displays `can't {action} terminal deployment` (`promote`, `pause`, `fail`) and replaces `NotRunning` for terminal deployments;
  - `DeploymentError::UnknownAlloc(String)` displays `unknown alloc "{id}"`;
  - the Leader wrapper is `Leader::pause_deployment`.
- **The dev agent** calls `Leader::watch_deployments` after every committed write that touches `Deployment` or `Allocs`, and at the watcher's `next_deadline`, so deployments move without a client too: a progress deadline still fails them.
- **Route writes:** a deployment route asks the leader for the change (`api.leader.with(|l| …)`) and takes the watcher's collected writes (`DeploymentWatcher::take`), then writes them as `Write::Deployments` through the log. It answers from that write's index. The outbox never writes the same update twice, because `take` empties it.

### Task 44: Record the follow-ups and deployments

**Files:**
- Modify `xtask/src/fixtures.rs` (no redirects, number captures).
- Modify `fixtures/api/scenarios/followups.toml` (steps `evaluate-other-id`, `evaluate-same-id`).
- Modify `fixtures/api/scenarios/conventions.toml`:
  - redirect steps: `GET /v1/job`, `/v1/job?pretty`, `PUT /v1/job`, `/v1/node`, `/v1/allocation`, `/v1/evaluation`, `/v1/deployment`, `/v1/job/`, `/v1/node/`, `/v1/deployment/`; raw; keep `location`;
  - prefix steps: `/v1/evaluations?prefix=4`, `?prefix=4x`, `?prefix=xyz`, `?prefix=4-f`, the same for allocations, nodes and deployments, `/v1/jobs?prefix=w`;
  - `POST /v1/deployment/unblock/<zero UUID>` with its body.
  
  All of these are client-free, so CI replays them against the dev agent.
- Create `fixtures/api/scenarios/lists.toml`:
  - three batch jobs (`raw_exec /bin/true`, count 1) registered one after another, each waited for `complete`;
  - `/v1/evaluations` and `/v1/allocations` in full;
  - `?per_page=2` with the next page through a token built from captures (`${idx}.${id}` of the third item), `?reverse=true&per_page=2`, a token without `.`, `?next_token=x`, `?next_token=100000.a`;
  - `x-nomad-nexttoken` stays volatile (its index shifts between runs), so the token form is pinned by the page the captured token selects.
- Create `fixtures/api/scenarios/deployments.toml`:
  - the observed lifecycle with `time_keys` (`CreateTime`, `ModifyTime`, `RequireProgressBy`, `Timestamp`, `SubmitTime`, …) and `volatile_keys` (`TaskStates`);
  - `wait` steps on `/v1/job/web/deployment` (`/Status` equals `successful`; `/TaskGroups/g/HealthyAllocs` equals 1);
  - captures for the deployment and canary IDs;
  - no step whose list order depends on UUIDs.
- Record each scenario twice with `fixtures/api/record.sh` and compare with `fixtures diff`.
- Modify `docs/protocol/http-api.md`: a "Deployments" section, the list-order, prefix and redirect facts, covered routes, open items.

**Interfaces:** Produces the recordings Tasks 45–51 test against. If a recording differs from the H11 observed list, update the Q in this plan (Q61–Q70) in the same commit and say so in the ledger.

- [ ] **Step 1: write the recorder tests:** `redirects_are_recorded_not_followed` (a 307 from a stub transport keeps its status, `location` header and raw body); `number_captures_substitute_as_decimal`. Run `./dev cargo test -p xtask fixtures` → FAIL.
- [ ] **Step 2: implement.** Run → PASS.
- [ ] **Step 3: write the scenarios, record twice each, diff → ok;** update the docs and, where recordings differ, Q61–Q70.
- [ ] **Step 4: commit** `feat(xtask): record redirects; deployments, lists and follow-up scenarios`.

### Task 45: The empty-table index and the evaluate body

**Files:**
- Modify `docs/spec/04-compatibility.md` (BQ-2 per Q61, citing `followups.toml`).
- Modify `crates/ronin-http/src/reads.rs` (`read_index`) and `crates/ronin-http/src/writes.rs` (`evaluate`, Q64).
- Test `crates/ronin-http/tests/reads.rs` (or wherever the index tests live), `tests/writes.rs`, `crates/ronin/tests/agent.rs` (`a_dev_agent_serves_the_api` now expects `x-nomad-index: 0`).

- [ ] **Step 1: write the tests:**
  - `an_empty_table_answers_index_0`: the recorded `empty-jobs` step, also a 404 on an empty table;
  - `evaluate_body_rules`: `{}` is 400 `Job ID must be specified`; empty body and the same `JobID` evaluate; another `JobID` as recorded.
  - `blocking_on_an_empty_table`: `?index=0` answers at once; `?index=1` on an empty table waits for the first write.
  
  Adjust the tests that pinned 1. Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `fix(http): empty tables answer index 0; evaluate checks its body`.

### Task 46: List order, tokens and UUID prefixes

**Files:**
- Modify `crates/ronin-http/src/listing.rs`, `evals.rs`, `allocs.rs`, `nodes.rs`, `response.rs` (`Failed`).
- Test `crates/ronin-http/tests/listing.rs` or the H8 pagination tests, plus a new `tests/lists.rs` against `lists.json`.

**Interfaces:** Produces `uuid_prefix`, `index_key`, and the token parser (Q62, Q63) that Task 48 reuses.

- [ ] **Step 1: write the tests:**
  - `lists_follow_the_recording`: the `lists.toml` steps on a state seeded with the recorded evaluations and allocations, compared after normalization;
  - `tokens_compare_by_number` (`100.a` past every index → `[]`; `9.z` before `10.a`);
  - `a_token_without_a_dot_starts_at_its_index`;
  - `a_token_that_is_no_number_is_an_empty_page`;
  - `reverse_turns_order_and_token`;
  - `uuid_prefixes_as_recorded`: each recorded prefix step, all four leads, `c-d` = `cd`, `xyz` per the recording;
  - `job_and_node_lists_keep_id_order`.
  
  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `fix(http): list order, tokens and UUID prefixes as recorded`.

### Task 47: Trailing-slash redirects

**Files:** Modify `crates/ronin-http/src/lib.rs` (a route per bare prefix in `routes`, answering Q65 for every method; the `<prefix>/` reads), `allocs.rs`, `evals.rs`, `nodes.rs` (the empty and short IDs); Test `tests/conventions.rs`.

- [ ] **Step 1: write the tests:**
  - `bare_prefixes_redirect`: each recorded redirect step: status, `Location`, content type and raw body, also for `PUT` and with a query;
  - `a_slash_reads_the_empty_id`: each recorded `<prefix>/` step (status, text, headers);
  - `other_unknown_ids_stay_404`: `/v1/allocation/abc`, `/v1/evaluation/abc` and unknown full IDs stay 404;
  - `/v1/jobs/` stays an unknown path.
  
  Run → FAIL.
- [ ] **Step 2: implement.** The redirect is a handler, not axum's `NormalizePath` (that would also touch `/v1/jobs/`). Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): trailing-slash redirects as recorded`.

### Task 48: Deployment reads

**Files:** Create `crates/ronin-http/src/deployments.rs` (routes in `routes`); Test `crates/ronin-http/tests/deployments.rs`, with deployments and allocations seeded from `deployments.json` through `tests/common`'s state builder.

**Interfaces:** Produces `GET /v1/deployments`, `GET /v1/deployment/{id}`, `GET /v1/deployment/allocations/{id}` and `GET /v1/job/{job_id}/deployments` (Q66; lists via Task 46's helpers; `/v1/deployments` takes `prefix` with no lead, `filter`, `per_page`, `next_token` and `reverse`).

- [ ] **Step 1: write the tests:**
  - `deployment_reads_match_the_recording` (each recorded read step);
  - `a_missing_deployment_is_404`;
  - `allocations_of_a_missing_deployment_are_empty`;
  - `deployments_list_by_create_index`;
  - `job_deployments_list_by_id`;
  - `deployment_reads_block` (a write to the deployment wakes `/v1/deployment/{id}?index=…`);
  - `deployments_filter` (a bexpr on `Status`).
  
  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): deployment reads`.

### Task 49: The watcher pauses, promotes as recorded and runs in the dev agent

**Files:**
- Modify `crates/ronin-server/src/deployments.rs` (Q68, Q69, the new errors) and `leader.rs` (`pause_deployment`).
- Modify `crates/ronin/src/agent.rs`, or wherever the dev agent's log loop lives (watch after commits, wake at the deadline).
- Test `crates/ronin-server/tests/deployments.rs` (or the watcher's existing table tests), `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write the tests:**
  - `pause_and_resume` (paused / "Deployment is paused", no evaluation; resume → running / "Deployment is running" + evaluation; pausing twice is `Ok`);
  - `a_paused_deployment_does_not_move` (healthy canaries with `auto_promote`, a passed progress deadline: nothing is asked while paused);
  - `promotion_while_paused_stays_paused`;
  - `an_empty_promotion_is_ok` (no groups, unknown group: `Ok`, an evaluation, nothing promoted);
  - `resume_restarts_the_deadline` (a deadline that passed while paused does not fail the deployment on resume; it runs again from the resume);
  - `fail_and_health_work_while_paused`;
  - `terminal_deployments_name_the_action` (the three texts);
  - `unknown_alloc_health` (`unknown alloc "<id>"`);
  - agent: `the_dev_agent_watches_deployments` (a deployment seeded through the log with a progress deadline fails once the clock passes it).
  
  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(server): pause deployments and promote as recorded; the dev agent watches them`.

### Task 50: Deployment writes

**Files:** Modify `crates/ronin-http/src/deployments.rs`; Test `crates/ronin-http/tests/deployments.rs`.

**Interfaces:** Produces `POST`/`PUT /v1/deployment/{pause,promote,fail,allocation-health,unblock}/{id}` (Q67–Q70).

- [ ] **Step 1: write the tests:**
  - `deployment_writes_match_the_recording`: each recorded write step on the seeded state: status, body after normalization, `X-Nomad-Index`, and the deployment's status and description read back;
  - `body_checks` (no ID, another ID, not JSON);
  - `unknown_and_terminal_deployments` (500 texts);
  - `fail_with_auto_revert` (`RevertedJobVersion` N, the description suffix, a new job version copied from N);
  - `unblock_as_recorded` (running: all zero; unknown and terminal: the 500s);
  - `a_write_carries_its_evaluation` (resume, promote, fail and unhealthy all write a `deployment-watcher` evaluation in the same index; pause writes none);
  - `a_stale_watcher_update_is_dropped` (the watcher holds an update for the deployment's `ModifyIndex` when a fail lands; the update is not applied after it).
  
  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat(http): deployment writes`.

### Task 51: Replay and close

**Files:** Test `crates/ronin/tests/agent.rs`; `devenv/scripts/compat-api.sh` unchanged (the new `conventions` steps ride along).

- [ ] **Step 1: write `followups_over_a_socket`:**
  - against a fresh dev agent, `GET /v1/jobs` is index 0;
  - `GET /v1/job` is 307 to `/v1/job/`;
  - `GET /v1/evaluations?prefix=4` is the recorded 500;
  - `GET /v1/deployments` is `[]`;
  - `POST /v1/deployment/unblock/<zero UUID>` is the recorded 500 `deployment not found`.
  
  Run → PASS.
- [ ] **Step 2:** run:
  - `./dev compat-api`: `example-status` and `conventions` pass with the new steps;
  - all gates and the coverage baseline;
  - mutants on `listing.rs`, `deployments.rs` (http and server), `reads.rs` and the redirect code.
- [ ] **Step 3: commit** `test: follow-ups and deployments against the dev agent`.

### H11 Review Focus

- **A token from before this milestone** (a bare ID from an old client): it parses as no number and gives an empty page, not a 500 or the whole list (Task 46, `a_token_that_is_no_number_is_an_empty_page`).
- **A deployment write racing the watcher:** a promote or fail lands while the watcher has an update queued for the same `ModifyIndex`. The stale one is dropped by the index check and nothing is applied twice (Task 50, `a_stale_watcher_update_is_dropped`).
- **Pausing, then a passed progress deadline, then resuming:** the deployment does not fail at once on resume. Its deadline restarts from the resume (provisional, Task 49, `resume_restarts_the_deadline`).
- **Index 0 on a blocking read of an empty table:** `?index=0` never blocks, and `?index=1` on an empty table waits for the first write (Task 45).
- **A redirect with a body-carrying method:** `PUT /v1/job` with a JSON body is the recorded 307, and the body is not read (Task 47).

## H12: Node routes

The node pool, drain and purge routes. The routes and bodies come from the public API docs (https://developer.hashicorp.com/nomad/api-docs/node-pools and https://developer.hashicorp.com/nomad/api-docs/nodes). Everything else was observed black-box (CR-2) with `curl` against the `nomad-reference` compose service on 2026-12-14. Task 52 turns those observations into recordings. The recording is the reference; where it differs from the list below, the recording wins.

**What ronin has today** (H12 starts from this):
- The drainer in the leader (`ronin-server::drainer`) is complete, but only `Write::UpsertNode` can set a drain strategy, so nothing outside the tests starts or cancels a drain.
- Nodes are deleted only by GC, and `Leader::node_removed` has no callers.
- Node pools can be stored, read and used by the scheduler, but none exist (not even `all` and `default`), nothing creates one, and nothing checks a pool's name.

**Observed: node pools**
- **Built-in pools:** a fresh agent has `all` ("Node pool with all nodes in the cluster.") and `default` ("Default node pool."), both at index 1, with `Hash: null`, `Meta: null`, `NodeIdentityTTL: 86400000000000` and `SchedulerConfiguration: null`.
- **`GET /v1/node/pools`:**
  - lists by name;
  - `prefix` is a plain string;
  - with `per_page`, the next token is the next pool's name;
  - `X-Nomad-Index` is the pools table's index.
- **`GET /v1/node/pool/:name`:** the pool, or 404 `node pool not found` with the read headers.
- **`GET /v1/node/pool/:name/nodes`:** node stubs (index of the nodes table).
- **`GET /v1/node/pool/:name/jobs`:** job stubs of the jobs whose `NodePool` is the name (index of the jobs tables, 0 when empty). An unknown pool gives `[]` on both.
- **`PUT`/`POST /v1/node/pools`** and **`PUT`/`POST /v1/node/pool/:name`** with the pool as the body (not wrapped):
  - the answer is 200 with an empty body, no content type, and `X-Nomad-Index`;
  - an update keeps `CreateIndex`;
  - a user pool gets a `Hash` (base64 of 32 bytes, computed by the reference in an unobserved way).
- **Errors on writing a pool:**
  - a path name that is not the body's is 400 `Node pool name does not match request path`;
  - a name outside `^[a-zA-Z0-9-_]{1,128}$` (also empty) is 400 `invalid node pool "<name>": 1 error occurred:\n\t* invalid name "<name>", must match regex ^[a-zA-Z0-9-_]{1,128}$\n\n`;
  - writing `all` is 400 `modifying node pool "all" is not allowed`.
- **`DELETE /v1/node/pool/:name`:**
  - 200, empty body;
  - an unknown pool is 500 `node pool <name> not found`;
  - a pool with nodes is 500 `1 error occurred:\n\t* node pool "default" has nodes in regions: [global]\n\n`.

**Observed: drain** (`POST`/`PUT /v1/node/:id/drain`, body `{"DrainSpec": {"Deadline", "IgnoreSystemJobs"} | null, "MarkEligible", "Meta"}`)
- **Answer:** `{"EvalCreateIndex", "EvalIDs", "Index", "NodeModifyIndex"}` with `X-Nomad-Index` = `Index`.
- **Setting a drain:**
  - The node gets `Drain: true`, `SchedulingEligibility: "ineligible"` and `DrainStrategy {Deadline, ForceDeadline, IgnoreSystemJobs, StartedAt: now}`.
  - `ForceDeadline` is `StartedAt + Deadline` for a positive deadline and `null` for `-1`.
  - `LastDrain` becomes `{AccessorID: "token:acls-disabled", Meta, StartedAt and UpdatedAt (whole seconds), Status: "draining"}`, and the node gets the event `Node drain strategy set` (subsystem `Drain`).
  - No evaluation is written (`EvalCreateIndex: 0`, `EvalIDs: null`); the drainer moves the allocations afterwards (`DesiredTransition.Migrate`, "alloc is being migrated", a `node-drain` evaluation).
- **Ending a drain:**
  - When the drainer completes, `LastDrain.Status` is `complete`, the node stays `ineligible`, and the event is `Node drain complete`, with details `{"deadline_reached": "true"}` when the deadline ended it.
  - `DrainSpec: null` cancels a drain: `DrainStrategy: null`, `Drain: false`, `LastDrain.Status: "canceled"`, and the event `Node drain disabled`. The node stays `ineligible` unless `MarkEligible: true`.
  - With `MarkEligible: true` the node becomes `eligible`, and the answer names the evaluations written with it (`EvalIDs: [...]`, `EvalCreateIndex` the next index).
  - `{}` on a node that is not draining writes, moves the index and changes nothing visible.
- **Errors:**
  - a node ID that is not 36 characters is 500 `node lookup failed: index error: UUID must be 36 characters`;
  - a body that is not JSON is 400 with the Go decoder's text.
- **`GET` on the route** is the recorded 405 `Invalid method`.

**Observed: purge** (`PUT`/`POST /v1/node/:id/purge`)
- **Answer:**
  - It is `{"EvalCreateIndex", "EvalIDs": null, "Features": 0, "HeartbeatTTL": 0, "Index", "KnownLeader": false, "LastContact": 0, "LeaderRPCAddr": "", "NextToken": "", "NodeModifyIndex", "NumNodes": 0, "SchedulingEligibility": "", "Servers": null, "SignedIdentity": null}`.
  - `EvalCreateIndex` is the index after the purge's, but `EvalIDs` is `null`.
- **Effect:** the node is gone (404 `node not found`).
- **Errors:**
  - a short ID gives the 36-character text above;
  - an unknown full ID gives 500 `node not found`.

Not in H12:
- a dev-agent replay of drain and purge: no client, so no allocations to move;
- node pool `SchedulerConfiguration` (Enterprise);
- governance (NG-1);
- `node_identity_ttl` beyond its default.

### H12 Open Questions

- **Q71 (built-in pools, recorded):**
  - The dev agent seeds `all` and `default` before anything else, as the reference does: index 1 is that seeding write.
  - Every other index in the dev agent moves up by one, and the recordings expect that.
  - The pools are kept as recorded (`Hash: null`).
- **Q72 (pool reads, recorded; provisional where marked):**
  - The list is by name, with name tokens (Q35).
  - `prefix` is a plain prefix; `filter` applies.
  - `/nodes` blocks on `Nodes`; the pool `all` lists every node (provisional, not recorded).
  - `/jobs` blocks on `Jobs` and `JobSummary` and lists the jobs of the pool across the request's namespace. The pool `all` lists the jobs whose pool is `all`, which is `[]` as recorded.
- **Q73 (pool writes, recorded; provisional where marked):**
  - The checks run in order: path against body, then name regex, then the built-ins.
  - Writing `all` or `default` is 400 `modifying node pool "<name>" is not allowed`.
  - `Hash` (provisional, not wire-observable in its derivation): base64 of SHA-256 over the pool's name, description, sorted meta and node identity TTL. It is `null` for the built-ins; recordings mark it volatile.
  - A zero `NodeIdentityTTL` becomes 24 h.
  - Deleting:
    - `all` or `default`: 500 `deleting node pool "<name>" is not allowed`, except that `default` with jobs or nodes answers the multierror below (recorded `delete-default`);
    - an unknown pool: 500 `node pool <name> not found`;
    - a pool with non-terminal jobs, nodes, or both: 500, the multierror `node pool "<name>" has non-terminal jobs in regions: [<region>]` and/or `node pool "<name>" has nodes in regions: [<region>]`, jobs first.
- **Q74 (drain set and cancel, recorded):**
  - One write, `Write::NodeDrain`, applies the observed node changes and appends the node event.
  - `ForceDeadline` follows the drainer's encoding: negative means force (no `ForceDeadline`), zero means none, positive means `StartedAt + Deadline`.
  - `MarkEligible` (also without a drain running) makes the node `eligible`. It writes a `node-update` evaluation per job with a non-terminal allocation on the node, and names them in `EvalIDs` (`null` when none).
  - With `MarkEligible`, `EvalCreateIndex` is the write's index plus one, even with no evaluation. Without it, `EvalCreateIndex` is 0 and `EvalIDs` is null.
  - A request without a drain to cancel and without `MarkEligible` writes and moves the index, and changes nothing else.
- **Q75 (drain completion, recorded):** the drainer's `complete` write appends `Node drain complete`, with `deadline_reached` when its deadline forced the drain.
- **Q76 (the drainer in the dev agent):** the local log calls the leader after every commit, as it does for deployments (H11 Task 49). The drainer then sees a new drain at once, not only at its next deadline.
- **Q77 (purge, recorded; provisional where marked):**
  - `Write::NodePurge` deletes the node. It marks the node's non-terminal allocations `lost` (provisional) and writes a `node-update` evaluation per job they belong to.
  - The answer has the recorded shape: `EvalIDs` names those evaluations (`null` when none), and `EvalCreateIndex` is the write's index plus one.
  - The leader is told (`node_removed`), and so is it when GC deletes a node (today it is not).
- **Q78 (node IDs on node writes, recorded):** drain, purge and eligibility check the ID's length first (Q65's text with `node lookup failed`). Then an unknown node is 500 `node not found` for drain and purge (recorded). Eligibility with a short ID gives the same length text (recorded).

### H12 Interfaces

As built (the ledger rulings of Tasks 53–56 explain where this differs from the first plan):

- **`ronin-server::commit`:**
  - `Write::UpsertNodePool(Box<NodePool>)`
  - `Write::DeleteNodePool { name, region }`
  - `Write::NodeDrain { node_id, strategy: Option<DrainSpec>, mark_eligible: bool, meta: Option<IndexMap<String, String>> }`
  - `Write::NodePurge { node_id }`
  - `Write::Evaluations(Vec<Arc<Evaluation>>)`: the follow-up evaluations, written at the next index.
  - `CommitError::Failed(String)`: a 500 with its text.
  - `Applied.removed_nodes`: nodes a purge or GC deleted; `report` calls `Leader::node_removed` for them.
  - `DrainWrites.complete: Vec<DrainCompletion { node_id, started_at, deadline_reached }>`.
  - `Write::UpsertNode` creates a pool the node names that does not exist (not the built-ins).
- **`ronin-server::node_pools`:**
  - `POOL_ALL`, `POOL_DEFAULT`, `DEFAULT_NODE_IDENTITY_TTL`;
  - `builtin_pools()` and `bootstrap(&mut StateStore)`, which the dev agent calls before its log exists (index 1);
  - `validate(&NodePool) -> Result<(), String>`;
  - `pool_hash(&NodePool) -> Vec<u8>`;
  - `check_job_pool(&State, &Job) -> Result<(), String>`;
  - `multierror`.
- **`ronin-server::Leader`:** `state_committed(&mut self, state: &State)` runs the deployment watcher and the drainer; the local log calls it after every commit. `pause_deployment`, `take_deployment_writes`, `requeue_deployment_writes` (H11).
- **`ronin-http::node_pools`:** `list`, `read`, `nodes`, `jobs`, `upsert_any`, `upsert_named`, `delete`.
- **`ronin-http::nodes`:** `drain` and `purge` (answers `NodeEligibilityUpdateResponse` and `NodeUpdateResponse` from `ronin-structs`), `check_node_id`, `NodeDrainRequest`.

### Task 52: Record node pools, drain and purge

**Files:**
- Create `fixtures/api/scenarios/node_pools.toml`:
  - client-free;
  - the built-ins, list, prefix, page;
  - upsert by both routes, read, update;
  - the errors: path mismatch, bad name, empty name, `all`;
  - delete; delete an unknown pool;
  - delete `all` and `default`;
  - a pool with a job (`NodePool: "web"`) and its `/jobs`; delete it.
  
  `Hash` is volatile. This scenario joins compat-api's defaults in Task 57.
- Create `fixtures/api/scenarios/node_drain.toml`:
  - with the reference client: a service job;
  - drain with a 5 s deadline, waited to `complete` (LastDrain status) with the node and its allocation read back;
  - cancel with `MarkEligible`;
  - drain `-1`, cancel without it, `{}`;
  - deadline `0`;
  - errors: short ID, unknown full ID, not JSON;
  - eligibility with a short ID;
  - `/v1/node/pool/default/nodes`;
  - purge last, with an unknown full ID and a short ID, and the node read after.
  
  Time keys: `StartedAt`, `UpdatedAt`, `ForceDeadline`, `Timestamp`, ….
- Record each twice and diff.
- Update `docs/protocol/http-api.md` (sections, covered routes) and Q71–Q78 here where the recordings differ.

- [ ] **Step 1:** write both scenarios, record twice each, `fixtures diff` → ok. Then docs and Q updates.
- [ ] **Step 2: commit** `feat(fixtures): node pools, drain and purge scenarios`.

### Task 53: Built-in pools and pool reads

**Files:**
- Modify `crates/ronin-server/src/commit.rs` (`Write::BuiltinPools`).
- Modify `crates/ronin/src/agent.rs` (the first write).
- Create `crates/ronin-http/src/node_pools.rs` (`list`, `read`, `nodes`, `jobs`; routes).
- Test `crates/ronin-http/tests/node_pools.rs` (state seeded through the log), `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write the tests:**
  - `builtin_pools_as_recorded` (list and both reads, index 1);
  - `pool_reads_match_the_recording` (prefix, page and token, missing pool 404, `/nodes` and `/jobs` of an unknown pool `[]`, `/jobs` of a pool with a job);
  - `the_all_pool_lists_every_node`;
  - `pool_reads_block`.
  
  Adjust agent tests that assumed the first write is index 1. Run → FAIL.
- [ ] **Step 2: implement** (Q71, Q72). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: built-in node pools and pool reads`.

### Task 54: Pool writes

**Files:**
- Create `crates/ronin-server/src/node_pools.rs`.
- Modify `commit.rs`.
- Modify `crates/ronin-http/src/node_pools.rs`.
- Test `crates/ronin-server/tests/commit.rs`, `crates/ronin-http/tests/node_pools.rs`.

- [ ] **Step 1: write the tests:**
  - `pool_writes_match_the_recording` (both routes, update keeps CreateIndex, empty 200 body with the index);
  - `pool_write_errors` (each recorded text);
  - `deleting_pools` (unknown, with nodes, with jobs, built-ins as recorded);
  - `the_hash_is_stable_and_follows_the_pool`;
  - `a_zero_identity_ttl_is_a_day`.
  
  Run → FAIL.
- [ ] **Step 2: implement** (Q73). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: node pool writes`.

### Task 55: Drain

**Files:**
- Modify `commit.rs` (`Write::NodeDrain`; the `complete` part of `Write::Drain` appends its event).
- Modify `leader.rs` (`committed`) and `log.rs` (calls it).
- Modify `crates/ronin-http/src/nodes.rs` (`drain`).
- Test `crates/ronin-server/tests/commit.rs`, `tests/drainer.rs`, `crates/ronin-http/tests/node_writes.rs`, `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write the tests:**
  - commit:
    - `setting_a_drain_as_recorded` (strategy, ForceDeadline per deadline, eligibility, LastDrain, the event);
    - `cancelling_a_drain` (with and without `MarkEligible`, its evaluations);
    - `an_empty_drain_request_writes_nothing_visible`;
    - `drain_completion_events` (with and without `deadline_reached`).
  - http:
    - `drain_answers_as_recorded`;
    - `drain_errors` (short ID, unknown ID, not JSON).
  - agent: `the_dev_agent_drains_a_node` (a node with an allocation of a service job; drain; the allocation is marked to migrate and the drain completes).
  
  Run → FAIL.
- [ ] **Step 2: implement** (Q74–Q76, Q78). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: node drain`.

### Task 56: Purge

**Files:**
- Modify `commit.rs` (`Write::NodePurge`; GC reports deleted nodes).
- Modify `leader.rs`.
- Modify `crates/ronin-http/src/nodes.rs` (`purge`).
- Test `crates/ronin-server/tests/commit.rs`, `tests/gc.rs`, `crates/ronin-http/tests/node_writes.rs`.

- [ ] **Step 1: write the tests:**
  - `purge_answers_as_recorded` (shape, `EvalIDs: null`, node gone);
  - `purging_marks_allocations_lost_and_evaluates`;
  - `purge_errors`;
  - `the_leader_forgets_a_purged_node` (heartbeats);
  - `gc_tells_the_leader`.
  
  Run → FAIL.
- [ ] **Step 2: implement** (Q77, Q78). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: node purge`.

### Task 57: Replay and close

**Files:** Modify `devenv/scripts/compat-api.sh` (`node_pools` joins the defaults); Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1:** write `node_routes_over_a_socket` against a fresh dev agent:
  - `GET /v1/node/pools` is the two built-ins at index 1;
  - a pool is created and deleted;
  - a drain of an unknown node is the recorded 500.
  
  Run → PASS.
- [ ] **Step 2: run `./dev compat-api`** (`example-status`, `conventions`, `node_pools`), all gates, the coverage baseline, and mutants on the new and changed modules. Use `CARGO_TARGET_DIR=/cache/target/mutants`, and run task-done with `./dev cargo nextest run`.
- [ ] **Step 3: commit** `test: node routes against the dev agent`.

### H12 Review Focus

- **The first write of a dev agent is now the pool seeding.** Every index that tests or recordings assumed for the first job write moves by one. Index 0 for an untouched jobs table (Q61) must stay.
- **A drain set while the drainer has writes queued for that node** (a completion decided on the old strategy): the queued `complete` must not end the new drain. The commit of `complete` checks the node's strategy is the one the drainer judged.
- **Purging a node that is draining**, or one whose allocations a drain is migrating: nothing is left pointing at the node, and the drainer and heartbeats forget it.
- **A pool deleted while a job or node is written into it:** the delete re-checks in its write, so no node or job is left in a deleted pool.
- **`MarkEligible` without a drain running:** eligibility changes, LastDrain stays, and no event that claims a cancel is appended.

## H13: Namespaces

Routes and bodies come from the public API docs (https://developer.hashicorp.com/nomad/api-docs/namespaces). Everything else was observed black-box (CR-2) with `curl` against the `nomad-reference` compose service on 2026-12-14. Task 58 turns those observations into recordings. The recording is the reference; where it differs from the list below, the recording wins.

**What ronin has today:**
- `ronin-structs::Namespace` and a namespaces table exist in the state (reads `namespace`, `namespaces`; snapshot record), but no namespace is ever written.
- The routes take `?namespace=` (Q1) without checking that the namespace exists.
- `job plan` and register fill an empty `Job.Namespace` from the query; a set one wins.

**Observed:**
- **The `default` namespace:**
  - A fresh agent has `default` ("Default shared namespace") at index 1, the same write as the built-in node pools.
  - It has a `Hash` (base64 of 32 bytes; derivation not observable) and `Quota: ""`.
  - The configuration fields (`Capabilities`, `ConsulConfiguration`, `NodePoolConfiguration`, `VaultConfiguration`, `OptionalExtraClaims`, `RequiredExtraClaims`) are `null`.
- **Reads:**
  - `GET /v1/namespaces` lists by name at the namespaces table's index; `prefix` is a plain string.
  - `GET /v1/namespace/:name` answers at the namespace's own `ModifyIndex`, or 404 `Namespace not found` with the read headers.
  - `GET /v1/namespace` (no name) is the 405 `Invalid method`.
- **Writes:**
  - `PUT`/`POST /v1/namespace` and `/v1/namespace/:name` take the namespace as the body and answer 200 with an empty body and the index.
  - An update keeps `CreateIndex`. `default` can be updated.
- **Errors on writing a namespace:**
  - a path name that is not the body's is 400 `Namespace name does not match request path`;
  - a name outside `^[a-zA-Z0-9-]{1,128}$` (no `_`; also empty) is **500** `Invalid namespace "<name>": 1 error occurred:\n\t* invalid name "<name>". Must match regex ^[a-zA-Z0-9-]{1,128}$\n\n`;
  - a `Quota` is 500 `namespace "<name>" using non-existent quota "<quota>"` (quotas are Enterprise).
- **`DELETE /v1/namespace/:name`:**
  - 200, empty body;
  - `default` is 500 `can not delete default namespace`;
  - an unknown namespace is 500 `namespace not found`;
  - with non-terminal jobs it is 500 `1 error occurred:\n\t* namespace "<name>" has non-terminal jobs in regions: [global]\n\n`;
  - after the job's purge it deletes.
- **Jobs:**
  - Registering into a namespace that does not exist is 500 `1 error occurred:\n\t* job "<id>" is in nonexistent namespace "<ns>"\n\n`.
  - A job in a nonexistent node pool is 500 `1 error occurred:\n\t* job "<id>" is in nonexistent node pool "<pool>"\n\n`. This corrects H12's provisional 400 and bare text.
  - `PUT /v1/jobs?namespace=a` with `Job.Namespace: "b"` registers the job in `a`: the query wins over the body, and the body counts only without the query. This revises Q1.
  - Reads in a nonexistent namespace (`/v1/jobs`, `/v1/job/:id`, `/v1/evaluations`, `/v1/allocations`) answer as for an empty one (`[]`, 404), not with an error.

Not in H13:
- namespace capabilities, Consul/Vault configuration and node pool configuration (Enterprise or agent configuration);
- ACL-scoped namespace lists.

### H13 Open Questions

- **Q79 (default namespace, recorded):**
  - `ronin_server::node_pools::bootstrap` (renamed `bootstrap` in a `ronin-server::builtins` module, or extended in place) writes `default` with the pools at index 1.
  - Its `Hash` is ronin's own (as Q73). Recordings mark `Hash` volatile.
- **Q80 (namespace reads, recorded):**
  - The list is by name. `prefix` is plain.
  - `per_page` and `next_token` are ignored: `per_page=1` answered all three namespaces without a token (recorded `list-page`). `filter` applies (provisional).
  - A single read answers at the namespace's `ModifyIndex`. A missing one is 404 `Namespace not found` at the table's index.
- **Q81 (namespace writes, recorded):**
  - The checks run in order: path against body (400), then the name regex (500), then a quota (500).
  - An update keeps `CreateIndex`, and the hash follows the content.
  - The configuration fields are kept as sent: ronin stores them and does not act on them.
- **Q82 (namespace deletes, recorded):**
  - The checks run in order: `default` first, then unknown, then non-terminal jobs (status other than `dead`, as Q73).
  - The delete re-checks in its write.
- **Q83 (jobs and namespaces, recorded):**
  - `register` and `revert` check that the namespace exists in the write (the review fix of H13). `job plan` does not check (it writes nothing; provisional, not recorded). `dispatch` children and periodic launches inherit a running parent's namespace, which cannot have been deleted.
  - The check runs before the pool check. Both are 500 multierrors with the recorded texts.
  - A failing check returns `CommitError::Failed`, so the text passes unchanged.
- **Q84 (the namespace query, recorded):**
  - An explicit `?namespace=` names the job's namespace, whatever `Job.Namespace` says.
  - Without it, `Job.Namespace` counts, and empty means `default`.
  - `*` names none, so the body or `default` counts (Q1 kept for `*`).
  - An empty `?namespace=` counts as not given: the body or `default` counts (provisional, not recorded).
  - Q1 is revised accordingly for `job plan`, register and validate.

### H13 Interfaces

- **`ronin-server::commit`:**
  - `Write::UpsertNamespace(Box<Namespace>)`
  - `Write::DeleteNamespace { name, region }`
- **`ronin-server::namespaces`** (new): `DEFAULT`, `DESC_DEFAULT`, `validate(&Namespace) -> Result<(), String>` (the recorded texts), `namespace_hash`, `check_job_namespace(&State, &Job) -> Result<(), String>`.
- **`ronin-server::node_pools`:** `bootstrap` also writes `default`, or a new `ronin_server::builtins::bootstrap` does both and the dev agent calls it.
- **`ronin-http::namespaces`** (new): `list`, `read`, `upsert_any`, `upsert_named`, `delete`.
- **`ronin-http::response::Scope`:** it records whether `namespace` was given, so register and plan can tell an explicit query from the default.

### Task 58: Record namespaces

**Files:**
- Create `fixtures/api/scenarios/namespaces.toml`. It is client-free; compat-api replays it in Task 62. Steps:
  - the default namespace;
  - list, prefix, page;
  - upsert by both routes, read, update;
  - update `default` and read it;
  - errors: path mismatch, bad name, `_`, empty, quota;
  - `GET /v1/namespace`;
  - register a parameterized job into `dev`, then into a missing namespace (body only, query only);
  - a job into a missing node pool;
  - the query against the body;
  - reads in a missing namespace;
  - delete with jobs, purge, delete, delete `default`, delete unknown.

  `Hash` is volatile.
- Record twice and diff.
- Update `docs/protocol/http-api.md` (a Namespaces section; the corrected pool text; covered routes) and Q79–Q84 where the recording differs.

- [ ] **Step 1:** write the scenario, record twice, `fixtures diff` → ok. Then the docs and Q updates.
- [ ] **Step 2: commit** `feat(fixtures): namespaces scenario`.

### Task 59: The default namespace and namespace reads

**Files:**
- Create `crates/ronin-server/src/namespaces.rs`.
- Modify the bootstrap (Q79).
- Create `crates/ronin-http/src/namespaces.rs` (`list`, `read`; routes).
- Test `crates/ronin-http/tests/namespaces.rs`, `crates/ronin-server/tests/namespaces.rs`, `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write the tests:**
  - `the_default_namespace_as_recorded`;
  - `namespace_reads_match_the_recording` (list, prefix, page, read at its own index, 404);
  - `namespace_reads_block`;
  - in the agent tests, a fresh agent lists `default` at index 1.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: the default namespace and namespace reads`.

### Task 60: Namespace writes

**Files:** Modify `commit.rs`, `ronin-server/src/namespaces.rs`, `ronin-http/src/namespaces.rs`; Test the server and http namespace tests.

- [ ] **Step 1: write the tests:**
  - `namespace_writes_match_the_recording`: both routes, the `default` update, the error texts and statuses, the empty 200;
  - `deleting_namespaces`: default, unknown, with jobs, after the purge;
  - `the_hash_follows_the_namespace`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q81, Q82). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: namespace writes`.

### Task 61: Jobs need their namespace; the query wins

**Files:**
- Modify `commit.rs` (register check, Q83), `node_pools::check_job_pool` (the recorded 500 multierror text), `crates/ronin-http/src/jobs.rs` and `response.rs` (Q84).
- Test the server tests (namespaces, node_pools), `crates/ronin-http/tests/job_writes.rs`, `tests/job_plan.rs`.

- [ ] **Step 1: write the tests:**
  - `a_job_needs_its_namespace` (body only, query only: the recorded texts);
  - `a_job_in_a_missing_pool_as_recorded` (500 multierror);
  - `the_query_namespace_wins` (`?namespace=a` with `Namespace: "b"` registers into `a`; without the query, `b`; `*`, the body or `default`);
  - `reads_in_a_missing_namespace_are_empty`.

  Adjust the H12 test `a_job_needs_its_pool` to the recorded text and status. Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `fix: jobs need their namespace; the namespace query wins`.

### Task 62: Replay and close

**Files:** Modify `devenv/scripts/compat-api.sh` (`namespaces` joins the defaults); Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1:** write `namespace_routes_over_a_socket`:
  - `default` at index 1;
  - create and delete `dev`;
  - a job into a missing namespace is the recorded 500.

  Run → PASS.
- [ ] **Step 2:** run:
  - `./dev compat-api` (`example-status`, `conventions`, `node_pools`, `namespaces`);
  - all gates and the coverage baseline;
  - mutants on the new and changed modules, with their own `CARGO_TARGET_DIR` (never the shared one);
  - task-done with `./dev cargo nextest run`.
- [ ] **Step 3: commit** `test: namespace routes against the dev agent`.

### H13 Review Focus

- **Every existing test that registers a job in a namespace other than `default`** (the H8 cross-namespace job lists, `namespace=*` reads, the deployment namespace test) now needs that namespace to exist. Those tests must create it, not lose their cross-namespace coverage.
- **The bootstrap writes `default` and the pools in one write at index 1.** Index 0 for an untouched jobs table (Q61) and the pools' recorded index 1 must both stay.
- **The query/body precedence (Q84) for every route that takes a job body:** plan, register, validate and `/v1/job/:id` PUT. An explicit `?namespace=default` must override a body's `b`.
- **A namespace deleted while a job is registered into it:** the register's check is in its write, so no job is left in a deleted namespace.
- **Pool and namespace checks on a job update** that only changes other fields: an existing job in a namespace deleted since (impossible by Q82) or a pool deleted since (possible only for terminal jobs) re-registers per the same rules.

## H14: Variables

Routes and bodies come from the public API docs (https://developer.hashicorp.com/nomad/api-docs/variables). Everything else was observed black-box (CR-2) with `curl` against the `nomad-reference` compose service on 2026-12-14. Task 63 turns those observations into recordings. The recording is the reference; where it differs from the list below, the recording wins.

**What ronin has today:**
- Generated structs `VariableDecrypted`, `VariableEncrypted`, `VariableMetadata`, `VariableItems` (`map[string]string`) and `VariablesQuota`. `Lock` is `Opaque` (Go `interface{}`).
- Snapshot kinds 22 (`VariableEncrypted`) and 23 (`VariablesQuota`) in `docs/protocol/snapshot.md`.
- No variables table in `ronin-state`, no routes, no keyring.
- `ronin_http::blocking::parse_wait` parses Go durations; nothing formats them.

**Observed:**
- **Reads:**
  - `GET /v1/vars` on a fresh agent is `[]` at index 1.
  - `GET /v1/var/:path` answers the variable with `Items` and `Lock`. A missing one is 404 `variable not found` with the read headers.
  - `GET /v1/var/` is 400 `missing variable path`.
- **List:**
  - The entries are metadata without `Items`, sorted by namespace, then path.
  - `prefix` is a plain string. `namespace=*` lists all namespaces.
  - `per_page=2` answers `X-Nomad-Nexttoken: <namespace>.<path>` (e.g. `default.d`).
  - `filter=Path contains "a"` is 400 `failed to read result page: error finding value in datum: /Path at part 0: couldn't find key: struct field with name "Path"`.
- **Writes (`PUT /v1/var/:path`, body `{"Items":{…}}`):**
  - 200 with the JSON variable `{CreateIndex, CreateTime, Items, ModifyIndex, ModifyTime, Namespace, Path}` (times in unix nanoseconds) and `X-Nomad-Index`.
  - The path comes from the URL; a body `Path` is ignored. An update keeps `CreateIndex`.
  - A write into a namespace that does not exist (`ghost`) is **accepted**: 200, `Namespace: "ghost"`.
- **Body errors:**
  - `Items` missing or `{}` is 400 `variable missing required Items object`.
  - A non-string item is 400 `json: cannot unmarshal number into Go struct field .Items.x of type string`.
  - A body that is not JSON is 400 with the decoder text.
- **Paths:**
  - Allowed: alphanumerics, `~`, `_`, `-` and `/`. Anything else, `.` included (also as `%2E`), is 400 `RPC Error:: 400,invalid path "<path>"` with `X-Nomad-Index: 0`.
  - A trailing `/` is allowed and names its own path (`a/b/` is not `a/b`).
  - `a//b` is a 307 to `/v1/var/a/b`.
  - Under `nomad/`, only `nomad/jobs` and `nomad/job-templates` and below are valid; `nomad/other` is 400 `RPC Error:: 400,only paths at "nomad/jobs" or "nomad/job-templates" and below are valid paths under the top-level "nomad" directory`.
- **Check-and-set (`?cas=N`):**
  - `N` equal to the variable's `ModifyIndex` writes (200). `cas=0` on a new path creates.
  - A mismatch is **409** with `Content-Type: text/plain`, the current variable as JSON (with `Items`) as the body, and `X-Nomad-Index` at the current index.
  - `cas=N` (N≠0) on a missing variable is 409 with a zero body `{CreateIndex:0, CreateTime:0, ModifyIndex:0, ModifyTime:0, Namespace, Path}` and `X-Nomad-Index: 0`.
- **Delete (`DELETE /v1/var/:path`):**
  - 204 No Content with `X-Nomad-Index`, also for a path that does not exist.
  - A `cas` mismatch is 409 with the current variable.
- **Locks:**
  - `PUT ?lock-acquire` with `"Lock":{"TTL":"15s"}` is 200 with `"Lock":{"TTL":"15s","LockDelay":"15s","ID":"<uuid>"}`. Reads show the lock, ID included.
  - A second acquire is 409 with the zero body.
  - `?lock-renew` with the right ID is 200 without `Items` and without `X-Nomad-Index`. A wrong ID is 409 `attempting to modify locked variable`.
  - A plain `PUT` or `DELETE` on a locked variable is 409 with the zero body (index 0).
  - `?lock-release` with `Items` is 400 `RPC Error:: 400,lock release operation doesn't take variable items`.

Not observed yet (Task 63 records them): `?lock-release` without `Items`, TTL expiry and the lock delay after it, `@` in a path, the size limit, deleting a namespace that holds variables, other `filter` selectors.

Not in H14:
- encryption at rest, the keyring, root key rotation and `operator root keyring` (VAR-002; the keyring milestone);
- `VariablesQuota` (snapshot kind 23) and the snapshot record of variables;
- ACL path rules and the implicit `nomad/jobs/<job>/…` workload access (ACL-001, VAR-001 second half; the ACL milestone);
- `nomad var` CLI and templates reading variables.

### H14 Open Questions

- **Q85 (variables state, provisional):**
  - `ronin-state` gets a `variables` table keyed by `(namespace, path)`, holding `Arc<VariableDecrypted>`, with its own index.
  - The dev agent holds variables **decrypted in memory**. Nothing is written to disk or to a snapshot in H14. The keyring milestone moves the table to `VariableEncrypted` (spec 05 VAR-002).
  - SEC-004: item values never reach `tracing` or a `Debug` print. The route logs path and namespace only, and the variable type in the state has a `Debug` that prints item keys, not values (a wrapper, since the generated struct derives `Debug`).
- **Q86 (variable reads, recorded):**
  - A single read answers at the variable's `ModifyIndex`; a missing one is 404 `variable not found` at the table's index.
  - The list answers metadata only, ordered by `(namespace, path)`, at the table's index (1 on a fresh agent: the bootstrap write; 0 never, unlike Q61, because the recording says 1).
  - Paging tokens are `<namespace>.<path>`; `next_token` starts at the first entry whose token is `>=` it (as Q66).
  - `filter` (recorded): a filter that does not parse is 400 `failed to create result paginator: failed to read filter expression: <parser text>`. On a page with entries every selector fails: 400 `failed to read result page: error finding value in datum: /<a>/<b> at part 0: couldn't find key: struct field with name "<a>"` (the selector's parts joined by `/`, the first part named). An empty page answers `[]`.
- **Q87 (paths, recorded):**
  - Valid: `^[a-zA-Z0-9~_\-/]+$` (plus whatever Task 63 records for `@`), checked on the decoded path.
  - Under `nomad/`, only `nomad/jobs`, `nomad/job-templates` and paths below them.
  - Both checks are 400 `RPC Error:: 400,<text>` at index 0, after the body is read and its items checked (observed after H14: `{}` on `a.b` is the missing-items 400). The path is quoted as Go's `%q` quotes it (`"a\x00b"`, `"a\nb"`, `"ä"`; observed).
  - Percent-encoded slashes are kept as written (observed after H14: `a%2F%2Fb` is the path `a//b`, `%2F` the path `/`); only a literal `//` in the URL redirects.
  - `//` in a `/v1/var/` path is a 307 to the path with runs of `/` collapsed (H11's redirect helper). Other routes keep their behaviour.
- **Q88 (variable writes, recorded):**
  - The body is read as Go's `json.Decoder.Decode` reads it (observed by `curl` in Task 65): the first value only, what follows ignored; an empty body is 400 `Request body is empty`; one that ends inside its value `unexpected EOF`; syntax errors in Go's scanner words; field names matched without case; type errors `json: cannot unmarshal <kind> into Go struct field .<Field> of type <type>` (`.Items.<key>` of `string`, `.Items` of `structs.VariableItems`, a top-level non-object `… into Go value of type structs.VariableDecrypted`); a `null` item is `""`; a repeated `Items` merges. All without an index header.
  - The path comes from the URL. The namespace is the body's `Namespace` when it names one, else the query's, else `default` (observed: the body wins, unlike jobs, Q84). `*` is 400 `RPC Error:: 400,can not target wildcard ("*")namespace`, index 0.
  - `cas` that is not a `uint64` is 400 `can not parse cas: strconv.ParseUint: parsing "<cas>": invalid syntax` (or `value out of range`), no index; `cas` with a lock operation is 400 `CAS can't be used with lock operations` (observed).
  - The namespace is not checked (recorded `ghost`).
  - An update keeps `CreateIndex` and `CreateTime`; `ModifyIndex` is the write's index and `ModifyTime` the write's time.
  - The answer is the written variable with `Items` and the write's index.
  - The size limit (observed by `curl`): the lengths of all keys and values together over 65536 bytes is 400 `RPC Error:: 400,variables are limited to 64KiB in total size`, index 0.
  - Body errors (`Items` missing or empty, not JSON, a non-string item) carry no index header; path, size and TTL errors carry index 0 (recorded).
  - An answer omits `Items` when the variable has none (recorded after an acquire without `Items`).
- **Q89 (check-and-set, recorded):**
  - `cas` is checked in the write (not in the route), so two concurrent writes with the same `cas` cannot both win.
  - A conflict is a new `CommitError::Conflict(Option<Arc<VariableDecrypted>>)`: the route answers 409 `text/plain` with the current variable (with `Items`) at its index, or the zero body at index 0 when it does not exist.
  - Delete answers 204 whether or not the path existed; its `cas` follows the same rules.
- **Q90 (locks, recorded):**
  - `lock-acquire` writes the body's `Items` (none allowed: the variable then has none) with a new lock: a fresh UUID `ID`, `TTL` and `LockDelay` from the body, each `15s` when missing or zero, written in Go's duration form. A `TTL` outside 10 s–24 h is 400 `RPC Error:: 400,` + the multierror `TTL must be between 10 seconds and 24 hours`, index 0; a duration that does not parse is 400 `time: invalid duration "<text>"`, no index. On a locked variable: 409 zero body, no index header. The answer is the variable (with `Items` if any) at the write's index.
  - `lock-renew` writes nothing. Missing variable: 404 `variable doesn't exist`; no lock: 409 `variable doesn't hold a lock`; another ID: 409 `attempting to modify locked variable`; all without an index header. The right ID restarts the lock's lapse and answers the variable without `Items` and without an index header.
  - `lock-release`: `Items` given: 400 `RPC Error:: 400,lock release operation doesn't take variable items`, index 0; missing variable: 500 `variable doesn't exist`, index 0; no lock: 500 `variable doesn't hold a lock`, index 0; another ID: 409 zero body, no index header. The right ID clears the lock (a write, `ModifyTime` kept) and answers the variable without `Items` at the write's index.
  - A plain write or delete on a locked variable is 409 with the zero body at index 0. A plain write that names the lock's ID is allowed; it resets the lock's `TTL` and `LockDelay` to their defaults (observed by `curl`, not recorded). A plain write whose `Lock` sets `TTL` or `LockDelay` is 400 `RPC Error:: 400,RPC Error:: 400,variable should not contain lock definition` (the lead twice), index 0; one with `Lock: {}` on an unlocked variable acquires a lock with the defaults (observed). A `TTL` or `LockDelay` may be a number of nanoseconds (observed: `10000000000` is `10s`).
  - **Lapse (observed by `curl`):** the leader clears a lock 2 × `TTL` + `LockDelay` after its acquire or last renew (21 s, 25 s, 31 s for 10 s/1 s, 10 s/5 s, 15 s/1 s). The lock delay is part of that wait: an acquire right after the lapse succeeds (recorded). The deadline is the leader's clock, not the state. A clear names the lock ID, so it never clears a newer lock.
  - Lock deadlines are not in the state: a restart of the dev agent restarts every lapse (provisional; the Raft milestone revisits it).
- **Q91 (namespaces and variables, recorded):** deleting a namespace that holds variables is 500, the multierror `namespace "<name>" has variables associated with it in regions: [global]`, checked after the non-terminal jobs (order provisional) and again in the write. Task 65 adds it to `DeleteNamespace`.
- **Q92 (Go duration format, provisional):** `ronin_structs::duration::format_go(Duration) -> String` writes Go's `Duration.String` form (`15s`, `1m30s`, `1.5s`, `0s`, `500ms`), used for `TTL` and `LockDelay`. Parsing reuses `parse_wait` (moved next to it, `parse_go`).

### H14 Interfaces

- **`ronin-state`:** a `variables` table; `State::variable(ns, path) -> Option<Arc<VariableDecrypted>>`, `State::variables(prefix) -> impl Iterator` in `(namespace, path)` order, `State::variables_index() -> u64`.
- **`ronin-structs::duration`** (new): `parse_go(&str) -> Option<Duration>`, `format_go(Duration) -> String`. `ronin_http::blocking::parse_wait` calls `parse_go`.
- **`ronin-server::variables`** (new): `check_path(&str) -> Result<(), String>` (the recorded texts), `VariableLock { id, ttl, lock_delay }`, `LockTimers` (the leader's deadlines: `track`, `due(now) -> Vec<(ns, path, id)>`, `delayed(ns, path, now) -> bool`).
- **`ronin-server::commit`:**
  - `Write::UpsertVariable { var: Box<VariableDecrypted>, cas: Option<u64>, op: VarOp }`, `Write::DeleteVariable { namespace, path, cas: Option<u64> }`;
  - `VarOp::{Set, LockAcquire, LockRenew, LockRelease}`;
  - `CommitError::Conflict(Option<Arc<VariableDecrypted>>)` and `CommitError::Locked` (409 `attempting to modify locked variable`).
- **`ronin-http::variables`** (new): `list`, `read`, `put`, `delete`; routes `/v1/vars`, `/v1/var/{*path}`.

### Task 63: Record variables

**Files:**
- Create `fixtures/api/scenarios/variables.toml`. It is client-free; compat-api replays it in Task 68. Steps:
  - the empty list; read missing; `GET /v1/var/`;
  - create, read, update (`CreateIndex` kept), a body `Path` ignored;
  - body errors: no `Items`, `{}`, a number, not JSON;
  - paths: `.`, `%2E`, `@`, a trailing `/`, `a//b` (307), `nomad/other`, `nomad/jobs/x`;
  - a write into a missing namespace;
  - list, prefix, page, `namespace=*`, `filter` on `Path` and on `Namespace`;
  - cas: match, `cas=0` create, mismatch, on a missing path;
  - delete, delete missing, delete with a cas mismatch;
  - locks: acquire, acquire again, renew right and wrong, plain write and delete while locked, release with `Items`, release, then acquire with `TTL: "10s"` and wait until `/Lock` is null (the TTL expiry), then acquire inside the lock delay and after it;
  - the size limit (a variable over 64 KiB, then the smallest refused size if the text names a limit);
  - deleting a namespace that holds a variable.

  `ID` of a lock is a UUID (`<uuid:N>`); `CreateTime`/`ModifyTime` are time keys.
- Record twice and diff. If the TTL wait makes the recording slower than the recorder's timeout, raise the step's timeout, not the global one.
- Update `docs/protocol/http-api.md` (a Variables section; covered routes) and Q86–Q91 where the recording differs.

- [ ] **Step 1:** write the scenario, record twice, `fixtures diff` → ok. Then the docs and Q updates.
- [ ] **Step 2: commit** `feat(fixtures): variables scenario`.

### Task 64: The variables table, paths and reads

**Files:**
- Modify `crates/ronin-state/src/state.rs` (the table, Q85).
- Create `crates/ronin-structs/src/duration.rs` (Q92); modify `ronin-http/src/blocking.rs` to use it.
- Create `crates/ronin-server/src/variables.rs` (`check_path`).
- Create `crates/ronin-http/src/variables.rs` (`list`, `read`; routes).
- Test `crates/ronin-http/tests/variables.rs`, `crates/ronin-server/tests/variables.rs`, `crates/ronin-structs/tests/duration.rs`.

- [ ] **Step 1: write the tests:**
  - `go_durations_format_as_go` (`15s`, `1m30s`, `1.5s`, `0s`, `500ms`, `2h0m0s`) and `go_durations_round_trip`;
  - `variable_paths_as_recorded` (each recorded valid and invalid path, the `nomad/` rule, the texts);
  - `variable_reads_match_the_recording` (empty list at 1, missing 404, `/v1/var/` 400, list order, prefix, page token, `namespace=*`, the filter texts);
  - `variable_reads_block`;
  - `a_double_slash_redirects`;
  - `variable_debug_hides_values` (SEC-004).

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: variable reads`.

### Task 65: Variable writes, check-and-set and delete

**Files:** Modify `commit.rs`, `ronin-server/src/variables.rs`, `ronin-http/src/variables.rs`, `response.rs` (409 with a body); Test the server and http variable tests.

- [ ] **Step 1: write the tests:**
  - `variable_writes_match_the_recording` (create, update, body `Path` ignored, missing namespace accepted, the body errors);
  - `check_and_set_as_recorded` (match, `cas=0`, mismatch with the current variable, missing with the zero body at index 0);
  - `deletes_answer_204` (existing, missing, cas mismatch);
  - `cas_is_checked_in_the_write` (two writes with the same `cas` queued in one commit: one wins, one is 409);
  - `the_size_limit_is_64_kib` (65536 bytes of keys and values written, 65537 refused);
  - `a_namespace_with_variables_is_not_deleted`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q88, Q89). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: variable writes and check-and-set`.

### Task 66: Locks

**Files:** Modify `commit.rs`, `ronin-server/src/variables.rs`, `ronin-http/src/variables.rs`; Test the server and http variable tests.

- [ ] **Step 1: write the tests:**
  - `locks_match_the_recording` (acquire, second acquire, renew right and wrong without `Items` and index, plain write and delete refused, release with `Items` refused, release);
  - `a_lock_takes_the_default_ttl_and_delay`.

  Run → FAIL.
- [ ] **Step 2: implement** the lock operations in the write (Q90, without expiry). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: variable locks`.

### Task 67: Lock expiry in the dev agent

**Files:** Modify `ronin-server/src/variables.rs` (`LockTimers`), `leader.rs` (`state_committed` tracks locks; a tick releases due ones), `crates/ronin/src/agent.rs` if the tick needs wiring; Test `crates/ronin-server/tests/variables.rs`.

- [ ] **Step 1: write the tests** (with an injected clock, as the drainer tests):
  - `an_expired_lock_is_released`;
  - `a_renew_restarts_the_ttl`;
  - `the_lock_lapses_after_twice_the_ttl_and_the_delay`;
  - `an_acquire_right_after_the_lapse_holds`;
  - `a_renew_after_expiry_is_refused`;
  - `a_released_lock_is_not_tracked`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q90 expiry, as Task 63 recorded it). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: variable locks expire`.

### Task 68: Replay and close

**Files:** Modify `devenv/scripts/compat-api.sh` (`variables` joins the defaults); Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1:** write `variable_routes_over_a_socket`:
  - create, read, cas conflict (409 with the body);
  - delete (204);
  - acquire and renew a lock.

  Run → PASS.
- [ ] **Step 2:** run:
  - `./dev compat-api` (`example-status`, `conventions`, `node_pools`, `namespaces`, `variables`). If the TTL wait makes the replay flaky, the scenario's expiry steps get a replay tolerance; ledger it as a ruling;
  - all gates and the coverage baseline;
  - mutants on the new and changed modules, with their own `CARGO_TARGET_DIR` (never the shared one);
  - task-done with `./dev cargo nextest run`.
- [ ] **Step 3: commit** `test: variable routes against the dev agent`.

### H14 Review Focus

- **Item values leaking (SEC-004):** no `tracing` field, error text or `Debug` print carries an item value, including the 409 path (which does return them to the caller, as recorded) and commit errors.
- **Check-and-set and locks under concurrent writes:** both are decided in the write, against the state the write sees, never in the route against a read taken before it.
- **Percent-encoded and odd paths:** `%2F`, `%2E`, `%00`, a path of only `/`, very long paths and non-ASCII letters (Go's `[a-zA-Z0-9]` is ASCII only) follow Q87, and none reaches the state unchecked.
- **Lock expiry racing a renew or release:** a renew that lands just before the leader's release wins or loses cleanly; the leader's release names the lock ID, so it never clears a newer lock.
- **The empty-table index:** the variables list answers 1 on a fresh agent as recorded, while the jobs table keeps Q61's 0.

## H15: Operator and agent routes

Routes and bodies come from the public API docs (https://developer.hashicorp.com/nomad/api-docs/operator/scheduler, https://developer.hashicorp.com/nomad/api-docs/agent, https://developer.hashicorp.com/nomad/api-docs/regions). Everything else was observed black-box (CR-2) with `curl` against the `nomad-reference` compose service on 2026-12-15. Task 69 turns those observations into recordings. The recording is the reference; where it differs from the list below, the recording wins.

**What ronin has today:**
- `ronin-structs::SchedulerConfiguration` and `PreemptionConfig` (generated); snapshot kind 13 (`SchedulerConfiguration`) is kept opaque.
- `ronin_scheduler::select::nomad_defaults()` and `SchedulerParams::of(&SchedulerConfiguration, pool)`. The worker always passes `nomad_defaults()` (crates/ronin-server/src/scheduler.rs): no scheduler configuration is stored or settable.
- `GET /v1/status/leader` and `/v1/status/peers` (H5, from `api.cluster`). No `/v1/regions`, no `/v1/agent/*`.
- `ronin-http::gojson` (H14) reads bodies as Go's decoder does; its typed-field check (`scalar`) is private to the variable routes.

**Observed:**
- **`GET /v1/operator/scheduler/configuration`:**
  - 200 `{Index, KnownLeader, LastContact, NextToken: "", SchedulerConfig: {CreateIndex, MemoryOversubscriptionEnabled, ModifyIndex, NodeLimitForFeasibilityChecks, PauseEvalBroker, PreemptionConfig: {BatchSchedulerEnabled, ServiceSchedulerEnabled, SysBatchSchedulerEnabled, SystemSchedulerEnabled}, RejectJobRegistration, SchedulerAlgorithm}}` with the read headers, at the configuration's `ModifyIndex`.
  - A fresh agent has one written by the leader: `binpack`, `NodeLimitForFeasibilityChecks: 0`, preemption for system jobs only, everything else false.
- **`PUT` and `POST` (the same):**
  - The body is the whole configuration: a field left out is its zero value (a PUT of only `SchedulerAlgorithm` turns system preemption off). An update keeps `CreateIndex`.
  - 200 `{"Index": N, "Updated": true}` with `X-Nomad-Index` and no leader headers.
  - `SchedulerAlgorithm: ""` is stored as `binpack`; another value than `binpack`, `spread` or `""` is 400 `invalid scheduler algorithm: <value>`, no index.
  - `?cas=N` with another `ModifyIndex` is 200 `{"Index": M, "Updated": false}`: nothing changes, yet the write takes an index (M is new).
  - `?cas=abc`: 400 `Error parsing cas value: strconv.ParseUint: parsing "abc": invalid syntax`.
  - Body errors: 400 `Error parsing scheduler config: <Go decoder text>` (`Request body is empty`, `invalid character 'o' in literal null (expecting 'u')`, `json: cannot unmarshal number -1 into Go struct field .NodeLimitForFeasibilityChecks of type uint`).
  - `DELETE` is the 405 `Invalid method`.
  - `RejectJobRegistration: true` does not refuse a registration while ACLs are disabled (observed).
- **`GET /v1/regions`:** `["global"]`, no index or leader headers.
- **`GET /v1/agent/health`:** `{"client": {"message": "ok", "ok": true}, "server": {"message": "ok", "ok": true}}`; `?type=server` and `?type=client` answer only that part, another type `{}`; no index headers.
- **`GET /v1/agent/servers`:** the servers' RPC addresses (`["10.89.5.2:4647"]`), as `/v1/status/peers`.
- **`GET /v1/agent/members`:** `{Members: [{Addr, DelegateCur: 4, DelegateMax: 5, DelegateMin: 2, Name: "<node>.<region>", Port: 4648, ProtocolCur: 2, ProtocolMax: 5, ProtocolMin: 1, Status: "alive", Tags: {build: "2.0.7", bootstrap: "1", dc, expect: "1", id, port: "4647", raft_vsn: "3", region, revision, role: "nomad", rpc_addr, vsn: "1"}}], ServerDC, ServerName, ServerRegion}`.
- **`GET /v1/agent/self`:** `{config, member, stats}`. `member` is the agent's members entry. `stats` has `nomad` (`server`, `leader`, `leader_addr`, `bootstrap`, `known_regions`, all strings), `raft` (19 string keys, `logstore_backend` among them), `client` and `runtime`. `config` is the whole agent configuration (47 top-level keys).

Not in H15:
- the agent configuration surface of `agent/self` beyond the keys Q98 names (it needs the agent configuration protocol doc, still blocked since H6);
- `/v1/agent/join`, `force-leave`, `monitor`, `pprof`, `host`, `keyring`; `/v1/operator/raft/*`, `autopilot/*`, `snapshot`; `/v1/metrics` (API-009 lists it: a later milestone);
- `RejectJobRegistration` enforcement (it only refuses non-management tokens: the ACL milestone).

### H15 Open Questions

- **Q93 (scheduler configuration state, recorded):**
  - `ronin-state` gets a singleton: `State::scheduler_config() -> Option<&Arc<SchedulerConfiguration>>` and `Txn::set_scheduler_config`, table `Table::SchedulerConfig` (name `scheduler_config`, in `Table::ALL`; snapshot kind 13 becomes a modelled record, so a restored Nomad snapshot carries its configuration).
  - The bootstrap writes it at index 1 with the pools and `default` (Q79): `binpack`, `NodeLimitForFeasibilityChecks: 0`, system preemption only. `nomad_defaults()` changes its node limit to 0 to be that value; `SchedulerParams::of` already reads 0 as 100.
- **Q94 (scheduler configuration reads, recorded):** the envelope `{Index, KnownLeader, LastContact, NextToken: "", SchedulerConfig}` at the configuration's `ModifyIndex`, with the read headers. It does not block (corrected after the H15 review: the reference answers `?index=<current>&wait=3s` at once, and the public docs say "Blocking Queries: NO"). No configuration (a store that never bootstrapped) is 404 `scheduler config not found` (provisional).
- **Q95 (scheduler configuration writes, recorded):**
  - The body is read with `gojson` and checked field by field: booleans, `NodeLimitForFeasibilityChecks` as Go's `uint` (`json: cannot unmarshal number -1 into Go struct field .NodeLimitForFeasibilityChecks of type uint`), `SchedulerAlgorithm` as a string, `PreemptionConfig` as an object of booleans; every error behind the lead `Error parsing scheduler config: `. Unknown fields and `CreateIndex`/`ModifyIndex` are ignored.
  - The algorithm check (`invalid scheduler algorithm: <v>`, 400, no index) runs after the body; `""` stores `binpack`.
  - `cas` is checked in the write. A mismatch writes nothing but answers `Updated: false` at the write's index (recorded: the index advances). A write without `cas`, or with the current `ModifyIndex`, replaces the whole configuration, keeping `CreateIndex`.
  - The answer is `{"Index", "Updated"}` with `X-Nomad-Index` only.
- **Q96 (the scheduler uses the configuration, provisional):**
  - The worker passes `state.scheduler_config()` (or `nomad_defaults()` when none) to `SchedulerParams::of`, so `SchedulerAlgorithm`, `MemoryOversubscriptionEnabled`, `NodeLimitForFeasibilityChecks` and `PreemptionConfig` take effect from the next evaluation.
  - `PauseEvalBroker: true` stops the broker from handing out evaluations (they stay queued, `nomad eval list` still shows them pending); `false` resumes. The leader follows the committed configuration in `state_committed` (Q76). Not recorded: pausing needs a client-free job that would schedule, which never happens without a node.
  - `RejectJobRegistration` is stored and has no effect until the ACL milestone (observed with ACLs disabled).
- **Q97 (regions, health, servers, recorded):**
  - `/v1/regions` answers the agent's region alone.
  - `/v1/agent/health`: the dev agent has no client, so it answers `{"server": {"message": "ok", "ok": true}}`; `?type=server` the same, `?type=client` and other types `{}` (provisional: the reference's dev agent has a client). No index headers.
  - `/v1/agent/servers` answers what `/v1/status/peers` answers.
- **Q98 (agent members and self, partly recorded):**
  - `members`: one entry for the dev agent: `Addr` and `rpc_addr` the advertised address, `Name` `<node name>.<region>` (node name: the host name), `Port` 4648, the delegate and protocol numbers as recorded, `Status: "alive"`, `Tags` as recorded with `build: "2.0.7"` (OQ-03's proposed default), `revision` ronin's git revision, `id` the agent's ID, `expect: "1"`, `bootstrap: "1"`; plus `ServerDC`, `ServerName`, `ServerRegion`.
  - `self`: `member` as above; `stats.nomad` with the five recorded keys; `stats.raft` with `logstore_backend: "ronin-memory"` (dev, in memory; RFT-006 names `ronin-redb` for the persistent store), `applied_index`/`commit_index`/`last_log_index` the state index, `state: "Leader"`, `num_peers: "0"`, `protocol_version: "3"`, the rest of the recorded keys with ronin's values or `"0"`; `stats.runtime` with `kernel.name`, `arch`, `version: "ronin <crate version>"`, `cpu_count`, `max_procs`; no `stats.client` (no client). `config` holds only `Region`, `Datacenter`, `NodeName`, `DevMode`, `Version: {Version: "2.0.7", VersionPrerelease: "", VersionMetadata: "", Revision, BuildDate}`, `ACL: {Enabled: false}`, `Server: {Enabled: true}`, `Client: {Enabled: false}`, and `RoninVersion` (OQ-03: a separate ronin version field).
  - The recording `agent.toml` pins the shape; replays compare keys and the values named here, not whole bodies (host names, addresses and the agent configuration differ by design).

### H15 Interfaces

- **`ronin-state`:** `Table::SchedulerConfig`; `State::scheduler_config() -> Option<&Arc<SchedulerConfiguration>>`; `Txn::set_scheduler_config(impl Into<Arc<SchedulerConfiguration>>)`; snapshot `Record::SchedulerConfig`.
- **`ronin-scheduler::select::nomad_defaults()`:** node limit 0 (Q93).
- **`ronin-server::commit`:** `Write::SchedulerConfig { config: Box<SchedulerConfiguration>, cas: Option<u64> }`; `Applied.updated: Option<bool>` (`Some(false)` on a cas mismatch).
- **`ronin-server::Leader`:** `state_committed` also applies `PauseEvalBroker` to the broker (`Broker::set_paused(bool)`; `dequeue` answers `None` while paused).
- **`ronin-http::gojson`:** `pub fn check_scalar(node: &Node, field: &str, go_type: &str) -> Result<(), String>` (moved from `variables::scalar`; `go_type` adds `uint` and `bool`).
- **`ronin-http::operator`** (new): `scheduler_config`, `set_scheduler_config`.
- **`ronin-http::agent`** (new): `regions`, `health`, `servers`, `members`, `agent_self`; `Api` gains `agent: Arc<AgentInfo>` (`node_name`, `datacenter`, `advertise_rpc`, `agent_id`, `revision`, `dev`), set by the dev agent and by the tests' `api()`.

### Task 69: Record operator and agent routes

**Files:**
- Create `fixtures/api/scenarios/operator.toml` (client-free; compat-api replays it in Task 74): the fresh configuration; PUT, read, POST; `cas` mismatch and match; `cas=abc`; the bad algorithm; `""`; body errors (empty, not JSON, `-1`); `DELETE`; `/v1/regions`; a blocking read with `index`.
- Create `fixtures/api/scenarios/agent.toml` (record only, not replayed): `agent/health` (+ each `type`), `agent/servers`, `agent/members`, `agent/self`. Its hosts, addresses, IDs, revisions and the whole `config` are volatile keys.
- Record both twice and diff. Update `docs/protocol/http-api.md` (an Operator and agent section; covered routes) and Q93–Q98 where the recording differs.

- [ ] **Step 1:** write the scenarios, record twice, `fixtures diff` → ok. Then the docs and Q updates.
- [ ] **Step 2: commit** `feat(fixtures): operator and agent scenarios`.

### Task 70: The scheduler configuration in the state, and its read

**Files:**
- Modify `crates/ronin-state/src/{state.rs,store.rs,table.rs,snapshot.rs}` (Q93), `crates/ronin-server/src/node_pools.rs` (bootstrap), `crates/ronin-scheduler/src/select.rs` (`nomad_defaults`).
- Create `crates/ronin-http/src/operator.rs` (`scheduler_config`; route).
- Test `crates/ronin-state/tests/{store.rs,snapshot.rs}`, `crates/ronin-http/tests/operator.rs`, `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write the tests:**
  - `the_scheduler_config_is_a_singleton` (set, replace, table index);
  - `a_snapshot_keeps_the_scheduler_config` (kind 13 round trip; the recorded corpus snapshot restores it);
  - `the_fresh_scheduler_config_as_recorded` (bootstrap at index 1, the recorded body);
  - `scheduler_config_reads_block`;
  - in the agent tests, a fresh agent answers the configuration at index 1.

  Run → FAIL.
- [ ] **Step 2: implement.** Run → PASS, gates.
- [ ] **Step 3: commit** `feat: the scheduler configuration and its read`.

### Task 71: Scheduler configuration writes

**Files:** Modify `crates/ronin-http/src/{gojson.rs,variables.rs,operator.rs,lib.rs}`, `crates/ronin-server/src/commit.rs`; Test `crates/ronin-http/tests/operator.rs`, `crates/ronin-server/tests/commit.rs`.

- [ ] **Step 1: write the tests:**
  - `scheduler_config_writes_match_the_recording` (a replay of the scenario's steps, as H14's `replay`);
  - `a_cas_mismatch_takes_an_index_and_changes_nothing`;
  - `a_put_replaces_the_whole_config` (system preemption off after a PUT without it; `CreateIndex` kept);
  - `scheduler_config_body_errors_in_go_words` (`true` for the uint, a string for a bool, `PreemptionConfig: 1`, the empty body).

  Run → FAIL.
- [ ] **Step 2: implement** (Q95). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: scheduler configuration writes`.

### Task 72: The scheduler follows its configuration

**Files:** Modify `crates/ronin-server/src/{scheduler.rs,leader.rs,broker.rs}`; Test `crates/ronin-server/tests/{scheduler.rs,broker.rs,leader.rs}`.

- [ ] **Step 1: write the tests:**
  - `the_worker_uses_the_stored_algorithm` (`spread` stored: the placement the spread scorer picks; the pool's own algorithm still wins);
  - `the_worker_uses_the_stored_preemption` (service preemption on: a service job preempts as the existing preemption tests do);
  - `a_paused_broker_hands_out_nothing` and `unpausing_resumes_in_order`;
  - `the_leader_follows_pause_eval_broker` (a committed configuration pauses and resumes the broker).

  Run → FAIL.
- [ ] **Step 2: implement** (Q96). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: the scheduler and the broker follow the scheduler configuration`.

### Task 73: Regions and agent routes

**Files:**
- Create `crates/ronin-http/src/agent.rs`; modify `crates/ronin-http/src/lib.rs` (`AgentInfo`, routes), `crates/ronin/src/agent.rs` (fill `AgentInfo`), `crates/ronin-http/tests/common/mod.rs`.
- Test `crates/ronin-http/tests/agent_routes.rs`.

- [ ] **Step 1: write the tests:**
  - `regions_as_recorded`;
  - `health_without_a_client` (no type, `server`, `client`, `x`);
  - `servers_as_peers`;
  - `members_have_the_recorded_shape` (the recorded keys and the Q98 values);
  - `agent_self_has_the_recorded_shape` (`member`, `stats.nomad`, `stats.raft`, `stats.runtime` keys ⊆ the recording's; `config` keys as Q98; `Version.Version` "2.0.7"; `RoninVersion` the crate version).

  Run → FAIL.
- [ ] **Step 2: implement** (Q97, Q98). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: regions and agent routes`.

### Task 74: Replay and close

**Files:** Modify `devenv/scripts/compat-api.sh` (`operator` joins the defaults); Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1:** write `operator_routes_over_a_socket`:
  - the fresh configuration, a PUT and its read;
  - `/v1/regions`, `/v1/agent/health`, `/v1/agent/self` (`stats.nomad.leader` is `"true"`).

  Run → PASS.
- [ ] **Step 2:** run:
  - `./dev compat-api` (`example-status`, `conventions`, `node_pools`, `namespaces`, `variables`, `operator`);
  - all gates and the coverage baseline;
  - mutants on the new and changed modules with `CARGO_TARGET_DIR` unset (never a shared target);
  - task-done with `./dev cargo nextest run`.
- [ ] **Step 3: commit** `test: operator routes against the dev agent`.

### H15 Review Focus

- **A configuration written while evaluations are in flight:** a worker that took its snapshot before the write schedules with the old values; the next evaluation sees the new ones. No evaluation is lost when `PauseEvalBroker` flips while one is delivered (its ack and nack still work).
- **Restoring a Nomad snapshot:** kind 13 now restores into the state (Q93); a snapshot without it keeps the bootstrap's configuration, and a ronin snapshot written afterwards carries it back.
- **The empty-table index:** a store without a configuration answers the provisional 404, not a panic; every existing test that builds a store without the bootstrap still schedules with `nomad_defaults()`.
- **Body corners:** fields of the wrong case (`scheduleralgorithm`), `null` for a boolean or the whole `PreemptionConfig`, a node limit above `u32` (Go's `uint` is 64-bit on the reference's platform), and duplicate keys follow the Go decoder as H14's variables do.
- **Agent routes on a non-dev agent later:** nothing in `AgentInfo` assumes the dev agent's single server, so peers, members and `known_regions` come from one place when Raft arrives.

## H16: Snapshot, Raft and autopilot routes

Routes come from the public API docs (https://developer.hashicorp.com/nomad/api-docs/operator/snapshot, https://developer.hashicorp.com/nomad/api-docs/operator/raft, https://developer.hashicorp.com/nomad/api-docs/operator/autopilot). Everything else was observed black-box (CR-2) with `curl` on 2026-12-16 against two 2.0.7 agents: the `nomad-reference` compose service (`-dev`) and a server started without `-dev` (`agent -server -bootstrap-expect=1`). Task 75 turns those observations into recordings. The recording is the reference: where it differs from the list below, the recording wins.

**What ronin has today:**
- `ronin-fsm::archive::{read_archive, write_archive, SnapshotMeta, Configuration, Server}`: the snapshot archive, byte-compatible with the 2.0.7 capture (SNAP-001 corpus test). `ronin-state::State::write_snapshot` and `StateStore::restore(index, state_bin)`: opaque record kinds (ACL, encrypted variables, keyring, submissions, cluster metadata) survive a round trip.
- The dev agent's `LocalLog` owns the `StateStore`. `Leader::establish(&State)` starts over from a state; it re-reads the scheduler configuration (H15).
- `ClusterStatus` (`leader`, `peers`) behind `api.cluster`; `AgentInfo` (`node_name`, `advertise_addr`, `agent_id`, …). There is no autopilot configuration, no term and no server ID.
- The H15 rulings left for this milestone: write `nomad_defaults()` when a restored state has no scheduler configuration, and keep the cluster view behind one trait.

**Observed:**
- **The dev agent cannot snapshot.** `GET /v1/operator/snapshot` on the `-dev` reference is 500 `failed to open snapshot: open is not supported:`, and `PUT` with a valid archive makes the agent panic (`failed to restore snapshot: failed to open snapshot discard`). Everything below about snapshots comes from the server without `-dev`.
- **`GET /v1/operator/snapshot` (and `?stale`):**
  - 200 with the archive (`meta.json`, `state.bin`, `SHA256SUMS`, as `docs/protocol/snapshot.md`). `Content-Type: application/x-gzip`, `Digest: sha-256=<base64 of the archive's SHA-256>`, chunked, no index or leader headers.
  - With `Accept-Encoding: gzip` the archive is gzipped again (`Content-Encoding: gzip`), `Content-Type` is gone, and `Digest` is still the inner archive's digest.
  - `DELETE` is 405 `Invalid method`.
- **`PUT` and `POST /v1/operator/snapshot` (restore):**
  - A valid archive: 200, empty body, `Content-Length: 0`, no `Content-Type`, no index headers.
  - Errors, all 500, under the lead `failed to restore from snapshot: `:
    - empty body: `failed to decompress snapshot: EOF`;
    - a longer text that is not gzip: `failed to decompress snapshot: gzip: invalid header` (Task 75);
    - `garbage` (7 bytes): `failed to decompress snapshot: unexpected EOF`;
    - gzip of a text that is not a tar: `failed to read snapshot file: failed reading snapshot: unexpected EOF`;
    - `state.bin` changed after the sums: `failed to read snapshot file: failed checking integrity of snapshot: hash check failed for "state.bin"`;
    - no `SHA256SUMS`: `failed to read snapshot file: failed checking integrity of snapshot: file missing for "meta.json"`.
  - The Raft index keeps growing; the tables take the snapshot's indexes. After restoring a snapshot taken at index 7, `/v1/jobs` answers `X-Nomad-Index: 0` (Q61) while the next write lands at 53. After restoring the capture snapshot (index 46), its jobs, nodes, pools and variables are served, and the next write lands at 49.
  - The Raft configuration is not restored: it still names the running server.
  - The autopilot configuration is not in the snapshot. After every restore it is the default again, with a new `CreateIndex` (49 and 53 above).
- **`GET /v1/operator/raft/configuration`:** `{"Index": 0, "Servers": [{"Address", "ID", "Leader": true, "Node": "<node>.<region>", "RaftProtocol": "3", "Voter": true}]}`, no index or leader headers, does not block. `PUT` is 405 with an empty body.
- **`DELETE /v1/operator/raft/peer`:**
  - neither `id` nor `address`: 400 `Must specify the peer's ID to remove`;
  - any `address` (with or without `id`): 400 `Removing a peer by address is not supported in the current raft protocol version`;
  - an unknown `id`: 500 `id "nope" was not found in the Raft configuration`;
  - the only server's own `id`: 500 `need at least one voter in configuration: {[]}`, nothing changes;
  - `GET` and `POST` are 404 `Invalid method`.
- **`PUT`/`POST /v1/operator/raft/transfer-leadership`:**
  - neither: 400 `must specify id or address`; both: 400 `must specify either id or address`;
  - `id=nope`: 400 `id must be a uuid: uuid string is wrong length`; an unknown UUID (upper case counts as unknown): 400 `id "<id>" was not found in the Raft configuration`; an unknown `address`: 400 `address "<a>" was not found in the Raft configuration`;
  - its own `id` or `address`: 200 `{"Err": null, "From": {"Address", "ID"}, "Noop": true, "To": {"Address", "ID"}}`;
  - `GET` is 405 `Invalid method`.
- **`GET /v1/operator/autopilot/configuration`:** `{"LastContactThreshold": "200ms", "ServerStabilizationTime": "10s", "CleanupDeadServers": true, "MaxTrailingLogs": 250, "MinQuorum": 0, "EnableRedundancyZones": false, "DisableUpgradeMigration": false, "EnableCustomUpgrades": false, "CreateIndex": 4, "ModifyIndex": 4}` on a fresh dev agent. Durations are Go strings (`1h30m0s`). No index or leader headers; `?index=…&wait=2s` answers at once.
- **`PUT /v1/operator/autopilot/configuration`:**
  - The body is the whole configuration: a missing field, or `null`, is its zero value. `CreateIndex`, `ModifyIndex` and unknown fields are ignored; field names match case-insensitively, as Go's decoder does. A negative duration (`-5s`) is stored.
  - 200 with the bare JSON `true`, or `false` on a `cas` mismatch. No index header. A mismatch still takes an index.
  - `cas=abc`: 400 `Error parsing cas value: strconv.ParseUint: parsing "abc": invalid syntax`.
  - Body errors, 400, under the lead `Error parsing autopilot config: `:
    - `Request body is empty`; `invalid character 'o' in literal null (expecting 'u')`;
    - `json: cannot unmarshal number into Go struct field .LastContactThreshold of type string`;
    - `json: cannot unmarshal number -1 into Go struct field .MaxTrailingLogs of type uint64`; `json: cannot unmarshal number 1.5 into Go struct field .MinQuorum of type uint`;
    - `json: cannot unmarshal string into Go struct field .CleanupDeadServers of type bool`;
    - `json: cannot unmarshal array into Go value of type struct { LastContactThreshold string; ServerStabilizationTime string; *api.Alias }`;
    - `time: invalid duration "x"`.
  - `POST` and `DELETE` are 404 `Invalid method`.
- **`GET /v1/operator/autopilot/health`:** `{"FailureTolerance": 0, "Healthy": true, "Leader": "<id>", "Servers": [{"LastContact": "0s", "ID", "Name": "<node>.<region>", "Address", "SerfStatus": "alive", "Version": "2.0.7", "Leader": true, "LastTerm": 2, "LastIndex": <the Raft index>, "Healthy": true, "Voter": true, "StableSince": "<RFC 3339, seconds>"}], "Voters": ["<id>"]}`, no index headers. `/v1/operator/autopilot/state` is 404 with an empty body.

Not in H16:
- `ronin operator snapshot save|restore|inspect|state` and `operator raft list-peers` (the CLI milestone; SNAP-003 is CLI output);
- encrypted variables after a restore (kind 22 stays opaque until the keyring milestone, Q106);
- several servers, peer removal that changes something, and a leadership transfer that moves (the Raft milestone);
- the Raft log (`/v1/operator/raft` beyond the configuration), `autopilot/state` (404 in 2.0.7) and the Enterprise autopilot fields.

### H16 Open Questions

- **Q99 (the dev agent snapshots, a deviation):** ronin's dev agent saves and restores snapshots like the 2.0.7 server without `-dev`, not like the 2.0.7 dev agent (a 500 and a panic). Reason: SNAP-001 and SNAP-002 are the migration and rollback paths, and the dev agent is the only agent ronin has. `snapshot.toml` is recorded against the server without `-dev` and replayed against ronin's dev agent. `docs/protocol/http-api.md` records the dev agent's behaviour.
- **Q100 (snapshot save, recorded):**
  - The answer is `ronin_server::snapshot::save` of the committed state: `Content-Type: application/x-gzip` and `Digest: sha-256=<standard base64>`, without index headers. `stale` and the blocking parameters are accepted and ignored.
  - `meta.json`: `Term` 1 (the dev agent's one term), `Index` the state's index, `ID` `<term>-<index>-<unix millis now>`, `Configuration` the cluster's servers (Suffrage 0), `ConfigurationIndex` 1, tar entry time now.
  - A gzipped answer keeps the `Digest` of the inner archive and has no `Content-Type` (recorded).
- **Q101 (snapshot restore, recorded):**
  - The body is read whole; there is no size limit (provisional: the reference sets none).
  - The state is replaced at the index above both the log's and the snapshot's (corrected by Task 75: the reference's next write lands above both); the tables keep the snapshot's table indexes. The leader starts over on the restored state (`Leader::establish`). Then the log writes what the snapshot lacked: `nomad_defaults()` as the scheduler configuration when there is none (H15 ruling), and the default autopilot configuration (always, as it is never in a snapshot). Waiting blocking queries wake.
  - The Raft configuration is not restored.
  - Error texts: the recorded five, each with its lead; ronin's other archive errors (a duplicate or extra file, `meta.json` that does not parse, a size mismatch, a `state.bin` that does not decode) are 500 `failed to restore from snapshot: <ronin's error>` (provisional). A failed restore changes nothing.
- **Q102 (the cluster view, provisional where not recorded):** `ClusterStatus` gains `servers() -> Vec<RaftServer>`, the one place routes learn the servers (H15 ruling). The dev agent has one server: `ID` the agent ID, `Name` `<node name>.<region>`, `Address` the advertised RPC address, leader, voter, term 1, stable since the agent started. `leader()` and `peers()` stay as they are.
- **Q103 (Raft routes, recorded):** the configuration, peer removal and leadership transfer answer as observed. Removing the dev agent's own ID is the recorded 500 and changes nothing. A transfer to itself is the recorded `Noop`. The ID check is Go's UUID parse: 36 characters, else `uuid string is wrong length`. A 36-character value that is not a UUID is 400 `id must be a uuid: encoding/hex: invalid byte: U+007A 'z'` (recorded: Go's hex error for the first bad character, `U+%04X '%c'`).
- **Q104 (autopilot configuration, recorded):**
  - Stored as a singleton beside the scheduler configuration, without a table index and not in snapshots. The bootstrap writes the default at index 1, with the pools.
  - Reads answer the bare configuration without index headers and do not block.
  - Writes as observed (Task 75 adds: a `null` body writes all zeros, `1.5h` is kept, `300` is `time: missing unit in duration "300"`, a `MinQuorum` of 2^64 is `cannot unmarshal number 18446744073709551616 … of type uint`): `gojson` with the lead `Error parsing autopilot config: `, Go durations through `duration::parse_go` (`time: invalid duration "x"` uses `go::quote`), `cas` as in Q95, and the bare `true`/`false` answer.
  - Nothing reads it yet. Autopilot itself is the Raft milestone.
- **Q105 (autopilot health, partly recorded):** one entry for the dev agent: `LastContact` `"0s"`, `SerfStatus` `"alive"`, `Version` `"2.0.7"` (OQ-03), `LastTerm` 1, `LastIndex` the state's index, `StableSince` the agent's start, to the second. `FailureTolerance` 0, `Healthy` true.
- **Q106 (variables and snapshots, a known gap):**
  - A restore keeps the snapshot's encrypted variables (kind 22) and their quotas (kind 23) opaque. It writes them back on save but does not serve them: `/v1/vars` lists nothing after a restore until the keyring milestone.
  - The dev agent's own variables live decrypted outside the snapshot (Q85). A save leaves them out, and a restore drops them.
  - Both are documented in `docs/protocol/http-api.md`, and `snapshot.toml` does not read variables.

### H16 Interfaces

- **`ronin-structs::autopilot`** (new, hand-written: not in the schema): `AutopilotConfig { last_contact_threshold: i64, server_stabilization_time: i64, cleanup_dead_servers: bool, max_trailing_logs: u64, min_quorum: u64, enable_redundancy_zones: bool, disable_upgrade_migration: bool, enable_custom_upgrades: bool, create_index: u64, modify_index: u64 }` (durations in nanoseconds). Its JSON uses the observed names and Go duration strings. `Default` is the recorded fresh configuration with indexes 0.
- **`ronin-state`:** `State::autopilot_config() -> Option<&Arc<AutopilotConfig>>`, `Txn::set_autopilot_config(impl Into<Arc<AutopilotConfig>>)`; no `Table`, no snapshot record.
- **`ronin-fsm::archive::ArchiveError`:** gains `Gzip(std::io::Error)` and `Tar(std::io::Error)` in place of `Io`, for the separate decompression and tar texts (Q101).
- **`ronin-server`:**
  - `commit::Write::AutopilotConfig { config: Box<AutopilotConfig>, cas: Option<u64> }` → `Applied.updated`.
  - `node_pools::bootstrap` also writes the autopilot default.
  - `snapshot::save(state: &State, meta: &SnapshotMeta, mtime: u64) -> Result<Vec<u8>, ArchiveStateError>`.
  - `Log::restore(&self, archive: Vec<u8>) -> BoxFuture<'_, Result<u64, RestoreError>>`, where `RestoreError` is `Archive(ArchiveStateError)` or `Log(LogError)` and the `u64` is the restore's index. `LocalLog` does this under its store lock: read, `StateStore::restore` at the next index, `Leader::establish`, then the missing singletons as writes.
- **`ronin-http`:**
  - `RaftServer { id, name, address: String, leader: bool, voter: bool, term: u64, stable_since: jiff::Timestamp }`; `ClusterStatus::servers(&self) -> Vec<RaftServer>`; `StaticCluster.servers`.
  - New modules `raft` (`configuration`, `remove_peer`, `transfer_leadership`), `autopilot` (`configuration`, `set_configuration`, `health`) and `snapshot` (`save`, `restore`).
- **`xtask fixtures`:**
  - `Scenario.profile: Option<String>`: the compose profile `record.sh` records against, default `reference`.
  - `Step.body_file: Option<String>`: a repository path sent as the raw body.
  - `Step.archive: bool`: the body is recorded as `{"archive": {"files": [...], "meta_keys": [...], "version": N, "sums_ok": bool, "digest_ok": bool}}`.

### Task 75: Record snapshot, Raft and autopilot routes

**Files:**
- Modify `devenv/compose.yaml`: service `nomad-reference-server`, profile `reference-server`, the same pinned image, `hostname: nomad-reference-server`, `nomad agent -server -bootstrap-expect=1 -data-dir=/tmp/nomad -bind=0.0.0.0`, port 4646.
- Modify `fixtures/api/record.sh`: a scenario's `profile` picks the compose profile; `reference-server` is ready when `/v1/status/leader` names a leader.
- Modify `xtask/src/fixtures.rs` (`profile`, `body_file`, `archive`).
- Create `fixtures/api/files/make.sh` and its outputs `not-tar.gz`, `bad-sum.snap`, `no-sums.snap`. They are built from `fixtures/wire/rpc/nomad-2.0.7/snapshot.snap` with `gzip -n` and a fixed tar mtime, so they are reproducible.
- Create `fixtures/api/scenarios/raft.toml` (`-dev` reference, client-free, replayed). It covers:
  - the Raft configuration, capturing the server's `ID` and `Address`;
  - every peer and transfer case, including a 36-character id that is not a UUID and the own `ID` (path templates);
  - the autopilot configuration: fresh, PUT, read, `cas` mismatch and match, every body error, `null`s, `-5s`, `1.5h`, `300`, a `MinQuorum` above 2^64;
  - the refused methods; autopilot health.
  - IDs, addresses, node names, `LastTerm`, `LastIndex` and `StableSince` are normalized or volatile.
- Create `fixtures/api/scenarios/snapshot.toml` (`profile = "reference-server"`). It covers:
  - save (`archive`), save with `Accept-Encoding: gzip`, `DELETE`;
  - the restore errors (empty, `garbage`, a long text, the three files);
  - restoring `fixtures/wire/rpc/nomad-2.0.7/snapshot.snap` by PUT and by POST;
  - then `/v1/jobs`, `/v1/job/capture`, `/versions`, `/summary`, `/v1/nodes`, `/v1/node/pools`, `/v1/namespaces`, `/v1/evaluations`, `/v1/allocations`, `/v1/deployments`, the scheduler and autopilot configurations, and the Raft configuration.
- Test `xtask/src/fixtures.rs` (unit tests).

- [ ] **Step 1: write the xtask tests:**
  - `a_body_file_is_sent_as_bytes` (`request_body(&step, root) -> Vec<u8>` reads the file; `body` and `body_file` together are an error);
  - `archives_are_summarised` (`summarise_archive(bytes, digest_header) -> Value` on the capture snapshot: the three files in order, `version` 1, `sums_ok` true, `digest_ok` true when the header matches, false when it does not);
  - `the_profile_is_read` (a scenario with and without `profile`).

  Run `./dev cargo nextest run -p xtask` → FAIL.
- [ ] **Step 2: implement.** Run → PASS. Write `make.sh` and both scenarios. Record each twice and compare: `fixtures/api/record.sh OUT fixtures/api/scenarios/{raft,snapshot}.toml`, then `./dev cargo xtask fixtures diff` → ok. Compare the recordings with the Observed list and correct Q99–Q106 where they differ.
- [ ] **Step 3:** in `docs/protocol/http-api.md`, add the section "Snapshot, Raft and autopilot", including the dev agent's 500 and panic and Q106, and update the covered routes.
- [ ] **Step 4: commit** `feat(fixtures): snapshot, raft and autopilot scenarios`.

### Task 76: The autopilot configuration

**Files:**
- Create `crates/ronin-structs/src/autopilot.rs`, `crates/ronin-http/src/autopilot.rs` (`configuration`, `set_configuration`).
- Modify `crates/ronin-state/src/{state.rs,store.rs}`, `crates/ronin-server/src/{commit.rs,node_pools.rs}`, `crates/ronin-http/src/lib.rs`.
- Test `crates/ronin-structs/tests/autopilot.rs`, `crates/ronin-state/tests/store.rs`, `crates/ronin-server/tests/commit.rs`, `crates/ronin-http/tests/autopilot.rs`.

- [ ] **Step 1: write the tests:**
  - `autopilot_json_as_recorded` (the default serializes to the recorded body with indexes 4; `90m` reads back as `1h30m0s`; `-5s` round-trips);
  - `the_autopilot_config_is_a_singleton` (set and replace; no table index; not in `write_snapshot`'s output);
  - `the_fresh_autopilot_config_as_recorded` (bootstrap at index 1);
  - `an_autopilot_cas_mismatch_takes_an_index_and_changes_nothing`;
  - `autopilot_writes_match_the_recording`: a replay of `raft.toml`'s autopilot steps, as H14's `replay`. It checks bodies, statuses and the headers the scenario keeps, including the bare `true`/`false` and no index header;
  - `autopilot_body_errors_in_go_words`: `true` for the `uint64`, an object for a duration, a field name in another case, and `{"MinQuorum": 18446744073709551616}`, answered with the text Task 75 records;
  - `autopilot_reads_do_not_block`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q104). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: the autopilot configuration`.

### Task 77: The cluster view, the Raft routes and autopilot health

**Files:**
- Create `crates/ronin-http/src/raft.rs`.
- Modify `crates/ronin-http/src/{lib.rs,autopilot.rs}` (`RaftServer`, `ClusterStatus::servers`, `health`), `crates/ronin/src/agent.rs` (the dev agent's one server, its start time), `crates/ronin-http/tests/common/mod.rs`.
- Test `crates/ronin-http/tests/raft.rs`, `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write the tests:**
  - `raft_configuration_as_recorded`;
  - `peer_removal_as_recorded`: every recorded case, including the own ID, after which the configuration is unchanged;
  - `leadership_transfer_as_recorded`: every recorded case, including `Noop` by ID and by address, and the upper-case ID;
  - `autopilot_health_as_recorded` (the recorded keys; Q105's values);
  - `the_refused_raft_methods_as_recorded`;
  - in the agent tests, `the_dev_agent_is_its_one_raft_server` (ID equals `agent/members`' `Tags.id`).

  Run → FAIL.
- [ ] **Step 2: implement** (Q102, Q103, Q105). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: raft routes and autopilot health`.

### Task 78: Snapshot save

**Files:**
- Create `crates/ronin-server/src/snapshot.rs` (`save`), `crates/ronin-http/src/snapshot.rs` (`save` route).
- Modify `crates/ronin-server/Cargo.toml` (`ronin-fsm`), `crates/ronin-fsm/src/archive.rs` (`Gzip`/`Tar`), `crates/ronin-http/src/lib.rs`.
- Test `crates/ronin-server/tests/snapshot.rs`, `crates/ronin-http/tests/snapshot.rs`, `crates/ronin-fsm/tests/archive.rs`.

- [ ] **Step 1: write the tests:**
  - `a_saved_snapshot_reads_back` (`read_archive` of `save`: meta as Q100, `state.bin` restores to the same jobs, nodes and scheduler configuration);
  - `save_keeps_opaque_records` (restore the capture snapshot, save, and `state.bin`'s opaque records are byte-identical);
  - `the_save_route_as_recorded` (`Content-Type`, `Digest` matches the body, no index headers, `archive` summary equals the recording's);
  - `a_gzipped_save_keeps_the_inner_digest`;
  - `archive_errors_tell_gzip_from_tar` (empty input, short garbage, gzip of text).

  Run → FAIL.
- [ ] **Step 2: implement** (Q100). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: snapshot save`.

### Task 79: Snapshot restore

**Files:**
- Modify `crates/ronin-server/src/{log.rs,snapshot.rs}` (`Log::restore`, `RestoreError`), `crates/ronin-http/src/snapshot.rs` (`restore` route), `crates/ronin-http/tests/common/mod.rs` (test log).
- Test `crates/ronin-server/tests/log.rs`, `crates/ronin-http/tests/snapshot.rs`, `crates/ronin/tests/agent.rs`.

- [ ] **Step 1: write the tests:**
  - `a_restore_takes_the_next_index` (after a restore of a snapshot at a lower index, the state's index is above the old one and the tables keep the snapshot's indexes);
  - `a_restore_writes_the_missing_configurations`: a snapshot without a scheduler configuration gets `nomad_defaults()`, the autopilot default is always rewritten, and both have indexes after the restore's;
  - `the_leader_starts_over_after_a_restore`: a pending evaluation in the snapshot is in the broker, and an evaluation acked before the restore cannot be acked again;
  - `a_failed_restore_changes_nothing`;
  - `restore_errors_as_recorded` (the five texts and the 500s);
  - `the_capture_snapshot_restores_as_recorded`: an in-process replay of `snapshot.toml`'s restore and reads against the recording;
  - in the agent tests, `restore_wakes_blocking_queries` (a `?index=` read waiting on `/v1/jobs` answers after a restore).

  Run → FAIL.
- [ ] **Step 2: implement** (Q101, Q106). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: snapshot restore`.

### Task 80: Replay and close

**Files:**
- Modify `devenv/scripts/compat-api.sh`: `raft` and `snapshot` join the defaults. compat-api keeps one dev agent per scenario, and the snapshot scenario's `profile` does not matter there.
- Create `devenv/scripts/snapshot-roundtrip.sh` (SNAP-002 and SNAP-004 by hand). It:
  - restores the capture snapshot into a ronin dev agent and saves it;
  - restores that save into `nomad-reference-server`;
  - compares `/v1/jobs`, `/v1/nodes`, `/v1/node/pools`, `/v1/namespaces` and `/v1/operator/scheduler/configuration` between the two after normalization.
- Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1:** write `snapshot_routes_over_a_socket` (save, restore the save, the jobs list is unchanged; `/v1/operator/raft/configuration` names the agent). Run → PASS.
- [ ] **Step 2:** run:
  - `./dev compat-api`: `example-status`, `conventions`, `node_pools`, `namespaces`, `variables`, `operator`, `raft`, `snapshot`;
  - `devenv/scripts/snapshot-roundtrip.sh` once, with `./dev compose --profile reference-server up -d` and then `down`;
  - all gates and the coverage baseline;
  - mutants on the new and changed modules, with `CARGO_TARGET_DIR` unset;
  - task-done with `./dev cargo nextest run`.
- [ ] **Step 3: commit** `test: snapshot and raft routes against the dev agent`.

### H16 Review Focus

- **A restore while evaluations are in flight:** a worker that dequeued before the restore gets a refused ack or nack, not a panic. No evaluation from the snapshot is lost or queued twice. Plans submitted against the old state are refused, since their indexes no longer match.
- **Restoring an older snapshot:** the index never goes back, so a blocking query with an `index` above the restored table index still answers once the restore commits. `X-Nomad-Index` on tables the snapshot left empty is 0 (Q61).
- **Snapshots with what ronin does not model:** ACL tokens, keyring metadata, submissions and encrypted variables restore opaque and come back byte-identical in a save (Q106). A record kind ronin has never seen does not fail the restore.
- **Big and hostile bodies:** a multi-megabyte snapshot restores; a body that is gzip of gigabytes is bounded only by memory (Q101); a tar with path tricks (`../meta.json`, links) is refused as an unexpected file.
- **Autopilot body corners:** null for the whole body (`null`), duplicate keys, and durations like `1.5h` or `300` without a unit answer what Task 75 records; `duration::parse_go` (H14) is checked against those texts.

## H17: Metrics

Route from the public API docs (https://developer.hashicorp.com/nomad/api-docs/metrics) and the metric names from the public telemetry reference (https://developer.hashicorp.com/nomad/docs/reference/metrics). Everything else was observed black-box (CR-2) with `curl` against the `nomad-reference` compose service (`-dev`) on 2026-12-16; Task 81 turns that into a recording, and the recording wins where it differs.

**What ronin has today:**
- `ronin-telemetry` is an empty skeleton (layer 1). Spec 10 §2 asks for Nomad-compatible names with the `nomad.` prefix and `/v1/metrics`; spec 09 allows the `metrics` crates but does not require them.
- The sources of the server gauges exist: `Broker::stats()` (`total_ready`, `total_unacked`, `total_pending`, `total_waiting`), `BlockedEvals::stats()` (`total_blocked`, `total_escaped`), `PlanQueue::len()`, `summary::job_status`, `ClusterStatus::servers()` and the autopilot health computation (H16).

**Observed:**
- `GET /v1/metrics`: 200 `application/json`, no index or leader headers, does not block (`?index=1000&wait=2s` answers at once). The body is go-metrics' display form with the top-level keys `Counters`, `Gauges`, `Points`, `PrecisionGauges`, `Samples` and `Timestamp`, in that order.
  - `Timestamp` is the start of the current 10-second interval in Go's `time.String` form: `2026-12-16 09:36:30 +0000 UTC`.
  - `Gauges`: `{Labels, Name, Value}` sorted by `Name`; `Value` is a float. Server gauges carry `Labels: {"host": <node name>}`; the client gauges add node labels.
  - `Counters` and `Samples`: `{Count, Labels, Max, Mean, Min, Name, Rate, Stddev, Sum}`; `Rate` is `Sum` per second of the 10-second interval (`Sum 0.79`, `Rate 0.079`).
  - `Points` and `PrecisionGauges` are `[]`.
  - The server gauges of a fresh dev agent:
    - `nomad.nomad.broker.total_{ready,unacked,pending,waiting,cancelable}`, `nomad.nomad.blocked_evals.total_{blocked,escaped,quota_limit}`, `nomad.nomad.job_status.{pending,running,dead}`, `nomad.nomad.plan.queue_depth`, all `0`;
    - `nomad.raft.peers` `1`, `nomad.nomad.autopilot.healthy` `1`, `nomad.nomad.autopilot.failure_tolerance` `0`;
    - besides these, `nomad.nomad.agent.http.connections`, `nomad.runtime.*` (Go runtime), `nomad.raft.*` internals, `nomad.memberlist.*`, `nomad.serf.*`, RPC counters, FSM and leader samples, and the client's `nomad.client.*`.
- `?format=prometheus` (lower case only: `PROMETHEUS` and `format=` answer JSON):
  - 200 `Content-Type: text/plain; version=0.0.4; charset=utf-8; escaping=underscores`.
  - Each family is `# HELP <name> <name>`, `# TYPE <name> gauge|counter|summary`, then `<name>{host="nomad-reference"} <value>`; names have `_` for `.`.
  - Families are sorted by name. Besides `nomad_*`, the Go client's `go_*` and `process_*` families are present.
  - `nomad_raft_peers` did not show up in one `curl` of the text form; the recordings of Task 81 (two fresh agents) have it, so ronin writes all fifteen gauges in both forms.
- `PUT` and `POST` are 405 `Invalid method`. `pretty` indents the JSON.

Not in H17:
- statsd/dogstatsd sinks, the `telemetry {}` agent block (`prometheus_metrics`, prefixes, retention) and `disable_hostname`: they need the agent configuration protocol doc;
- counters and samples: ronin measures no RPC, FSM or leader timings yet;
- the client gauges (Phase 2), `nomad.runtime.*` and the Go client's `go_*` families (Go runtime specific), and `nomad.nomad.agent.http.connections`;
- OpenTelemetry tracing.

### H17 Open Questions

- **Q107 (the gauges ronin reports, provisional):**
  - The dev agent reports the server gauges listed under Observed, from its leader and state at the time of the request. The reference emits them periodically; a read sees the last emission.
  - `broker.total_cancelable` is the evaluations the blocked tracker holds as duplicates to cancel. `blocked_evals.total_quota_limit` is always 0 (quotas are Enterprise). `job_status.*` counts the jobs across all namespaces by their stored `Status`, which `summary::refresh` keeps current on every commit (so the scrape does no per-job allocation or evaluation lookups; H17 review).
  - `raft.peers` is the cluster's voter count. The `autopilot.*` gauges are the H16 health's values (healthy `1`/`0`).
  - Every gauge has `Labels: {"host": <node name>}`.
- **Q108 (the JSON form, recorded):**
  - The top-level keys are in the recorded order. `Counters`, `Samples`, `Points` and `PrecisionGauges` are `[]` (provisional for the first two). `Gauges` are sorted by name and `Value` is a JSON float (`0.0`).
  - `Timestamp` is the request time truncated to 10 seconds, in Go's `time.String` form in UTC.
- **Q109 (the Prometheus form, recorded):**
  - The recorded content type. One family per gauge, as `# HELP n n` / `# TYPE n gauge` / `n{host="<node>"} <value>`, sorted by name. Values are integers when whole, else the shortest round-trip decimal; label values are escaped as the exposition format says (`\\`, `\"`, `\n`).
  - The families are the gauges of Q107 that the recording shows in the text form, and no `go_*` or `process_*` families.
- **Q110 (the route, recorded):**
  - `format=prometheus` (exact) answers text, anything else JSON. Of a repeated `format` the first value decides (`format=prometheus&format=xml` is text, `format=xml&format=prometheus` JSON; recorded after the H17 review, which found a repeated `format` answered 400).
  - No index or leader headers, no blocking. `PUT`/`POST` are the 405. `pretty` applies to the JSON form only.

### H17 Interfaces

- **`ronin-telemetry::metrics`** (new): `Gauge { name: String, labels: BTreeMap<String, String>, value: f64 }`; `Summary { timestamp: jiff::Timestamp, gauges: Vec<Gauge> }`; `Summary::to_json(&self) -> serde_json::Value`; `Summary::to_prometheus(&self) -> String`; `pub const PROMETHEUS_CONTENT_TYPE: &str`; `pub fn interval_start(now: jiff::Timestamp) -> jiff::Timestamp` (10 s); `pub fn go_time_string(t: jiff::Timestamp) -> String`.
- **`ronin-server::metrics`** (new): `pub fn leader_gauges(leader: &Leader) -> Vec<(&'static str, f64)>` (the broker, blocked and plan queue gauges; read under the leader lock, no state walk) and `pub fn job_status_gauges(state: &State) -> Vec<(&'static str, f64)>` (one pass over the jobs, outside any lock). The route adds `raft.peers` and the `autopilot.*` gauges from `ClusterStatus::servers()`.
- **`ronin-http::metrics`** (new): `metrics` (GET); `MetricsQuery { format: Option<String> }`. The autopilot health computation moves into a shared `autopilot::health_of(servers: &[RaftServer]) -> (bool, usize)` (healthy, failure tolerance).
- **`xtask fixtures`:** `Step.metrics: Vec<String>` (name prefixes). For such a step, the body is recorded as `{"metrics": {...}}`:
  - for JSON, the top-level keys in order, whether `Timestamp` has the recorded form, and for each gauge whose name starts with a prefix, its label keys and value (`host` values volatile);
  - for the Prometheus text, each matching family's `TYPE`, its sample's label keys and value.

### Task 81: Record metrics

**Files:**
- Modify `xtask/src/fixtures.rs` (`metrics` summary).
- Create `fixtures/api/scenarios/metrics.toml` (dev reference, client-free answers only, replayed): JSON, `pretty`, `format=prometheus`, `PROMETHEUS`, `format=`, `index`/`wait`, `PUT`, `POST`. The prefixes are those of Q107.
- Test `xtask/src/fixtures.rs`.

- [ ] **Step 1: write the xtask test** `metrics_are_summarised`, with a JSON body and a Prometheus text body as recorded above. Assert:
  - the keys and their order;
  - `timestamp_ok` true for `2026-12-16 09:36:30 +0000 UTC` and false for an RFC 3339 time;
  - only the prefixed gauges, with `host` as a label key and their values;
  - the Prometheus families with type, label keys and value;
  - a body that is neither JSON nor exposition text is `{"metrics": {"error": true}}`.

  Run `./dev cargo nextest run -p xtask` → FAIL.
- [ ] **Step 2: implement.** Run → PASS. Write the scenario, record it twice and diff, then compare the recording with Observed and correct Q107–Q110 where it differs (including `nomad_raft_peers`).
- [ ] **Step 3:** add a "Metrics" section to `docs/protocol/http-api.md` and a row to the covered routes.
- [ ] **Step 4: commit** `feat(fixtures): metrics scenario`.

### Task 82: The metrics model and its two forms

**Files:** Create `crates/ronin-telemetry/src/metrics.rs`; modify `crates/ronin-telemetry/{Cargo.toml,src/lib.rs}`. Test `crates/ronin-telemetry/tests/metrics.rs`.

- [ ] **Step 1: write the tests:**
  - `json_as_recorded`: the key order; gauges sorted and with float values (`0.0` serializes as `0.0`); empty lists.
  - `go_time_string_and_interval`: `2026-12-16T09:36:37Z` gives `2026-12-16 09:36:30 +0000 UTC`.
  - `prometheus_as_recorded`: the content type, `# HELP`/`# TYPE` lines, families sorted by name, `0` and `1` as integers, `0.5` and `1e21` as the shortest decimal, label escaping of `"`, `\` and a newline.

  Run → FAIL.
- [ ] **Step 2: implement** (Q108, Q109) without new dependencies beyond `serde_json` and `jiff`. Run → PASS, gates.
- [ ] **Step 3: commit** `feat: the metrics model and its JSON and Prometheus forms`.

### Task 83: Server gauges and the route

**Files:**
- Create `crates/ronin-server/src/metrics.rs` and `crates/ronin-http/src/metrics.rs`.
- Modify `crates/ronin-http/src/{lib.rs,autopilot.rs}` (`health_of`) and `crates/ronin-http/Cargo.toml` (`ronin-telemetry`).
- Test `crates/ronin-server/tests/metrics.rs`, `crates/ronin-http/tests/metrics.rs`.

- [ ] **Step 1: write the tests:**
  - `leader_gauges_follow_the_leader`: a ready and an unacked evaluation, a blocked one and a duplicate, and a queued plan give those counts.
  - `job_status_gauges_count_every_namespace`: jobs that are pending, running and dead, in two namespaces, give those counts.
  - `metrics_match_the_recording`: replay `metrics.toml` against a writable API with one server and node name `nomad-reference`, summarised as the recorder does. This is a port of the summary in the test helpers, like `recorder_normalize`.
  - `metrics_do_not_block` and `the_refused_metrics_methods`.
  - `a_leaderless_api_reports_no_leader_gauges`: an `Api` without a leader omits the broker, blocked and plan gauges (provisional) and keeps `job_status` and `raft.peers`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q107, Q110). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: /v1/metrics`.

### Task 84: Replay and close

**Files:** Modify `devenv/scripts/compat-api.sh` (`metrics` joins the defaults). Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1:** write `metrics_over_a_socket`: register a job through the API; `job_status.pending` or `running` counts it, `broker.total_*` reflect its evaluation, and the Prometheus form has the same values. Run → PASS.
- [ ] **Step 2:** run:
  - `./dev compat-api` (9 scenarios);
  - all gates and the coverage baseline;
  - mutants on the new modules with `CARGO_TARGET_DIR` unset;
  - task-done with `./dev cargo nextest run`.
- [ ] **Step 3: commit** `test: metrics against the dev agent`.

### H17 Review Focus

- **Label values from the node name:** a host name with `"`, `\` or a newline must not break the Prometheus text (escaped as the exposition format requires) or the JSON.
- **Metrics while the leader is busy:** the route takes the leader lock briefly for the stats. A metrics scrape every few seconds must not stall plan application or the broker (no state walk under the leader lock).
- **Large clusters:** `job_status` counts walk all jobs once per scrape, not once per gauge, and never under the leader lock.
- **Clock edges:** a request at `…:59.999` truncates into its own interval; the `Timestamp` is UTC whatever the host's zone.
- **Unknown query parameters** (`format=Prometheus`, `format=text`) answer JSON as recorded, never a 400; of a repeated `format` the first decides (Q110, recorded).

## H18: Event stream

The route and its parameters come from the public API docs (https://developer.hashicorp.com/nomad/api-docs/events): the topics, the flat list of event types, `index`, `namespace` and `topic`. `event_buffer_size` (default 100) and `enable_event_broker` come from the server configuration docs (https://developer.hashicorp.com/nomad/docs/configuration/server). Everything else was observed black-box (CR-2) against the `nomad-reference` compose service (`-dev`) on 2026-12-16 with `curl` and a socket reader that timed every line. Task 85 turns this into a recording, and the recording wins where it differs.

The roadmap (spec 11) puts the event stream in Phase 3; the user chose it as H18 on 2026-12-16. API-007 is the requirement.

**What ronin has today:**
- Every write goes through `LocalLog::commit_locked`: `commit::apply` on a `Txn`, then `txn.commit()`, then the leader is told. That is the one place events can come from.
- `summary::refresh` writes a job only when its status changes, as the reference emits a `Job` event only then.
- `Txn` tracks the touched tables and watch keys (`touched`), but not the objects written.
- The `pretty` and `compress` middlewares (H10) buffer the whole body, so they would never answer a stream.

**Observed:**
- **The answer:**
  - `GET /v1/event/stream` answers 200 with `Content-Type: application/json`, `Cache-Control: no-cache`, `Vary: Accept-Encoding` and `Connection: close`. There is no `Content-Length`, no chunking (the body runs until the connection closes) and no index or leader headers.
  - The body is newline-delimited JSON. The first line is `{}`. After that a `{}` heartbeat is sent every 30 s from when the connection opened (at 30.01 s and 60.01 s), whether or not frames came in between.
  - `Accept-Encoding: gzip` does not compress the stream, and `pretty` does not indent it.
  - `PUT`, `POST` and `DELETE` are the 405 `Invalid method`. `HEAD` too, with `Content-Length: 14` (Task 88; Q115).
- **A frame:** a line `{"Events":[…],"Index":n}`. An event is `{"FilterKeys","Index","Key","Namespace","Payload","Topic","Type"}`, with keys in that order.
  - Every event of a frame has the frame's `Index`.
  - Mostly one frame per Raft index. A job registration or deregistration gives two frames at the same index: the `Job` event's frame, then the `Evaluation` event's frame.
  - The order of events within a frame differs between runs (index 13: Evaluation, Deployment, Allocation, Job; index 33: Evaluation, Allocation, Deployment, Allocation).
- **Payloads:** one key named after the object, holding the object as its API read serializes it (same keys, same order):
  - `{"Job"}`, `{"Evaluation"}`, `{"Deployment"}`, `{"Node"}`, `{"NodePool"}`;
  - `{"Allocation"}` without its `Job` key (the docs: "no job information");
  - a purged job is `{"Deleted": true, "Job": <the job before the purge>}`;
  - a variable is `{"Deleted": bool, "Metadata": {CreateIndex, CreateTime, ModifyIndex, ModifyTime, Namespace, Path}}`, and a deletion carries the deleted variable's metadata.
- **`Key`, `Namespace` and `FilterKeys`:**
  - `Key` is the object's ID. It is the name for a job, a pool or a variable's path.
  - `Namespace` is the object's namespace, `""` for nodes and pools.
  - `FilterKeys` are `[JobID, DeploymentID]` for an evaluation or an allocation (`""` when there is no deployment), `[JobID]` for a deployment, and `null` otherwise.
- **The types, per write** (the `Type` names a write; a frame's events can have different topics):

  | Write | `Type` | Events |
  |---|---|---|
  | job register, revert, dispatch (the child), periodic force (the child) | `JobRegistered` | the job's frame, then the evaluation's; a periodic or parameterized parent gives the job's frame only |
  | job stop, purge | `JobDeregistered` | as for a registration; a purge's job carries `Deleted: true` |
  | plan applied | `PlanResult` | evaluation, deployments, allocations, the job when its status changed |
  | scheduler evaluation writes (blocked evaluation created, evaluation completed), blocked evaluations cancelled, follow-up evaluations of a node write | `EvaluationUpdated` | evaluations, and the job when its status changed |
  | job evaluate (`/evaluate`), allocation stop | `AllocationUpdateDesiredStatus` | the evaluation (and the stopped allocation) |
  | deployment pause and resume | `DeploymentStatusUpdate` | the deployment, and the evaluation of a resume |
  | node eligibility | `NodeEligibility` | the node |
  | node drain set, drain complete | `NodeDrain` | the node; the drainer's migrations are `AllocationUpdateDesiredStatus` |
  | node registered | `NodeRegistration` | the node |
  | pool upsert, delete | `NodePoolUpserted`, `NodePoolDeleted` | the pool |
  | variable write, delete | `VariableUpdated` | the variable |
  | namespace upsert or delete, scheduler and autopilot configuration, version stability, the scale write's scaling event | — | none |

  - A scale gave `JobRegistered` for the job at one index and `EvaluationUpdated` for its evaluation at the next.
  - Client updates give `AllocationUpdated` (allocations, their deployment and the node). ronin's dev agent has no client, so it emits none.
- **`index`:**
  - The stream starts at the newest buffered frame whose `Index` is at or below `index`, or at the oldest buffered frame when there is none. Filters apply after that point. Examples:
    - `index=11` with frames at 10 and 12 starts at 10.
    - `index=100` (past the newest frame, 19) replays frame 19.
    - `index=0` and no `index` both start at the oldest frame.
    - `topic=Variable&index=70`, where the newest Variable frame is 64, gives no frame.
  - `index=abc` is 400 `Unable to parse index: strconv.Atoi: parsing "abc": invalid syntax`.
  - `index=-1` answers a 400 status line followed by a second, 200 status line in the body: a broken answer.
  - The buffer held 101 frames (136 events) after about 160 writes.
- **`topic`:**
  - The value is `Topic` or `Topic:Key`. `*` as the topic or as the key matches all. Repeated `topic` parameters add up, and no `topic` means all topics.
  - The key matches an event's `Key` or one of its `FilterKeys` (so `Allocation:<job ID>` and `Allocation:<deployment ID>` both match the job's allocations).
  - Topics are case-sensitive: `job` and `Bogus` match nothing, with no error.
  - A value with two colons is 400 `Invalid topic query: error parsing topics: Invalid key value pair for topic, topic: Job:ev:x`.
- **`namespace`:** the default is `default`, and `*` means all. Events whose `Namespace` is `""` (nodes, pools) pass whatever the namespace, and a namespace that does not exist is no error.
- **A subscriber that falls behind:** not observed.

Not in H18:
- ACL token checks, and the management token the docs require for `*` (Phase 3);
- the ACL, CSI, host volume, service and Enterprise topics;
- the `event_buffer_size` and `enable_event_broker` agent settings (they wait for the agent configuration protocol doc);
- `AllocationUpdated` and `NodeEvent` (they need a client), and events of the garbage collector and of lost nodes, until a recording shows them.

### H18 Open Questions

- **Q111 (the route, recorded):**
  - The status, headers and body form as observed.
  - ronin's HTTP server may chunk the body where the reference closes the connection; clients that read lines see no difference (a deviation in `fixtures/api/deviations.toml`).
  - The route sits outside the `pretty` and `compress` layers and sets `Vary: Accept-Encoding` itself.
  - The heartbeat is `{}\n` at once and then every 30 s, on tokio's clock.
- **Q112 (frames and payloads, recorded):**
  - The frame and event forms are as observed, payloads serialized as the API reads serialize them, and an allocation without `Job`.
  - Within a frame ronin orders events by the first write of each object in the transaction. Recordings compare a frame's events sorted by `(Topic, Type, Key)`.
  - Each object appears at most once per frame, with its last value in the transaction.
- **Q113 (which writes emit which events; recorded where the table says so, provisional otherwise):**
  - The table above, with the job/evaluation split for the writes it names.
  - A scale is three writes (H21 Task 106, Q134): the job, which emits `JobRegistered` with the split; its evaluation, which emits `EvaluationUpdated` (provisional: no recording streams a scale); then the scaling event, an index-only write that stores nothing and emits no event.
  - Provisional:
    - expired evaluations written as failed are `EvaluationUpdated`;
    - a node purge is `NodeDeregistration` (from the docs' type list);
    - every deployment watcher write (status changes, promotions, allocation health) is `DeploymentStatusUpdate`: ronin has no separate write for promotions or health, so the docs' `DeploymentPromotion` and `DeploymentAllocHealth` are not emitted (ruling in Task 86);
    - every event of a write has the write's type, except a drain's node (`NodeDrain`): the allocations and evaluations a node expiry writes are `NodeRegistration`, those of a node purge `NodeDeregistration`, and a pool created for a registering node `NodeRegistration`;
    - a purged node's payload is `{"Node"}` without `Deleted` (only jobs and variables carry it);
    - a periodic launch or dispatch splits as a registration: the child job's frame, then its evaluation's;
    - lapsed variable locks are `VariableUpdated`;
    - nodes the timers mark down or disconnected are `NodeRegistration`;
    - garbage collection and snapshot restores emit nothing.
  - Only the topics `Job`, `Evaluation`, `Allocation`, `Deployment`, `Node`, `NodePool` and `Variable` exist in ronin. Namespaces, configurations, job versions and summaries emit nothing.
  - (Task 89, the `events` replay against the dev agent) The types ronin gives each write agree with the recording. The frames differed because the dev agent's scheduler wrote a different sequence for a job it cannot place, so `events` stayed out of the compat-api defaults until H19 (the recording is `fixtures/api/recorded/events.json`). Fixed in H19, item by item:
    - the blocked evaluation on its own (`EvaluationUpdated`) before the plan, the plan carrying the evaluation (`PlanResult`, still `pending`), the completion in a third write: Task 91 (Q117);
    - no watcher evaluation for the new deployment: Task 93 (Q118); the duplicate blocked evaluation's cancel now says `existing blocked evaluation exists for job "cf"`, and the stop cancels the job's blocked evaluation in its completion's write: Task 96 (Q117);
    - the job `running` once its evaluation completes with a blocked evaluation and a running deployment, and still `running` in its stop's `JobDeregistered` frame: Task 94 (Q119);
    - the `FailedTGAllocs` metric with `NodePool`, `NodesAvailable: {}` and `ScoreMetaData: null`: Task 92;
    - watcher evaluations with times and no `JobModifyIndex`: Task 93 (Q118);
    - `Periodic.TimeZone: "UTC"`, `ParameterizedJob.Payload: "optional"`, and a dispatched child keeping its parent's `ParameterizedJob`: Task 95 (Q120); the child's `Payload` `"AA=="` without a payload: Task 96 (Q120);
    - `Vary: Origin` on variable writes, and periodic force, dispatch and stable answering only the recorded keys: Task 95 (Q121);
    - `evaluate`'s `JobModifyIndex`, the job's `ModifyIndex` (found by the Task 96 replay once the job turned `running`): Task 96 (Q121);
    - a new pool's `Hash` differs (not ronin's fault); `events.toml` lists it in `volatile_keys`, as `node_pools.toml` does.
  - Since Task 96, `./dev compat-api events` replays with 0 violations, and `events` is among the compat-api defaults (10 scenarios).
  - Fixed in Task 89: a pending evaluation leaves out its zero `SnapshotIndex` (a blocked one carries it), and pending and blocked evaluations leave out unset `PlanAnnotations` and `QueuedAllocations` (schema overlay), and a deployment cancelled because its job is stopped (or gone, provisional) says `Cancelled because job is stopped` (`DESC_DEPLOYMENT_JOB_STOPPED`, recorded here and in `snapshot.toml`).
- **Q114 (the buffer, provisional):**
  - The dev agent keeps the last 100 frames (the docs' `event_buffer_size` default, counted in frames as the observed 101 suggests).
  - A subscriber that falls more than the buffer behind skips to the oldest buffered frame and goes on from there, without an error.
  - Snapshot restores keep the buffer.
  - Stopping the dev agent, also after its log halts, closes the broker: every open stream ends at once, without its unread frames, so the server's graceful shutdown does not wait for it forever (ronin's choice; fix wave after the H18 review).
- **Q115 (filters, recorded; Task 88 observed the edge cases with `curl` against the 2.0.7 reference on 2026-12-16):**
  - `index`, `topic` and `namespace` behave as observed.
  - `index` parses as Go's `strconv.Atoi` does: an optional sign, then decimal digits. The error text is `Unable to parse index: strconv.Atoi: parsing "<value>": invalid syntax`, or `…: value out of range` past `i64`.
    - The digits are read as a `u64` first: `9999999999999999999x` and `9223372036854775808x` are invalid syntax, but digits past `u64` are out of range even with a bad character after them (`99999999999999999999x`). `±99999999999999999999` and `9223372036854775808` are out of range.
    - The query is form-decoded, so a literal `+` is a space: `index=+1` is 400 `…parsing " 1": invalid syntax`.
  - The reference answers `index=-1`, `index=-0` and `index=%2B1` with a broken answer (a 400 status line without `X-Nomad-Protocol`, then the stream). ronin (provisional):
    - a negative `index` is 400 `Unable to parse index: must not be negative`;
    - `-0` and `%2B1` are read as Atoi reads them, 0 and 1, and answered 200.
  - Empty and repeated values:
    - `index=` is 0 and `namespace=` is `default`;
    - of a repeated `index` or `namespace`, the first decides (`index=1&index=abc` is 200, `index=abc&index=1` is 400);
    - `topic=` and `topic=Job:` match nothing, and `topic=*:` matches the evaluations without a deployment (their `FilterKeys` hold `""`). These follow from the plain rule.
  - Checks run in this order: the method, then `index`, then the topics, then the broker (provisional, ronin's choice; Q116).
  - Error answers follow the shared conventions: every 400 and 405 has `X-Nomad-Protocol` and `Vary`, and a 400 is compressed under `Accept-Encoding: gzip`. The 200 stream has neither (Q111).
  - `HEAD` and `OPTIONS` are the 405 `Invalid method`, like `PUT`, `POST` and `DELETE`.
- **Q116 (without a broker, provisional):** an `Api` whose log has no event broker answers 500 `event broker is not enabled`.

### H18 Interfaces

- **`ronin-state`:**
  - `pub enum Object { Job(Arc<Job>), Eval(Arc<Evaluation>), Alloc(Arc<Allocation>), Deployment(Arc<Deployment>), Node(Arc<Node>), NodePool(Arc<NodePool>), Variable(Arc<Variable>) }`
  - `pub struct Change { pub object: Object, pub deleted: bool }`
  - `Txn::changes(&self) -> Vec<Change>`: the objects of those seven tables that the transaction upserted or deleted. There is one entry per object, with its last value, in the order of its first write. A deletion carries the deleted object. Restores (`apply` of records) are not journaled.
- **`ronin-server::events`** (new):
  - `pub struct Event { pub topic: &'static str, pub kind: &'static str, pub key: String, pub namespace: String, pub filter_keys: Option<Vec<String>>, pub index: u64, pub payload: Change }` serializes as the observed event (`kind` → `Type`).
  - `pub struct Frame { pub index: u64, pub events: Vec<Event> }` serializes as `{"Events","Index"}`.
  - `pub struct Tag` is what a write emits (a type per topic, and whether the job and evaluation split). It is built by `pub fn tag(write: &Write) -> Tag`, which encodes Q113.
  - `pub fn frames(tag: &Tag, index: u64, changes: &[Change]) -> Vec<Frame>`
  - `pub const BUFFER_FRAMES: usize = 100`
  - `pub struct EventBroker`: `new(capacity: usize)`, `publish(&self, frames: Vec<Frame>)`, `subscribe(&self, index: u64) -> Subscription` and `close(&self)` (Q114: the dev agent's stop). `Subscription::next(&mut self) -> Option<Arc<Frame>>` is async and returns `None` only when the broker is closed or dropped. A broker is shared as `Arc<EventBroker>`.
- **`ronin-server::log`:**
  - `Log::events(&self) -> Option<Arc<EventBroker>>` defaults to `None`.
  - `LocalLog` owns a broker of `BUFFER_FRAMES`. `commit_locked` takes `tag(&write)` before `apply`, then `txn.changes()` before `commit`, and publishes the frames after the commit, under the store's lock.
- **`ronin-http::events`** (new):
  - `stream` (GET), registered beside the bare redirects, outside the `pretty` and `compress` layers.
  - `pub struct EventFilter`, with `EventFilter::parse(params: &[(String, String)]) -> Result<(u64, EventFilter), ApiError>` (index, topics, namespace) and `EventFilter::select(&self, frame: &Frame) -> Option<Frame>` (the matching events, `None` when none).
  - The constants `HEARTBEAT: Duration = 30 s`, `ERR_TOPIC`, `ERR_INDEX_NEGATIVE` and `ERR_NO_BROKER`.
- **`xtask fixtures`:**
  - `Step.stream: Option<StreamRead>`, with `StreamRead { frames: Option<usize>, timeout_ms: u64 }`.
  - `Transport::stream(&self, url, headers, read: &StreamRead) -> Result<Exchange>` reads lines until `frames` non-heartbeat frames have come or the timeout ends the read. The timeout is not an error.
  - The body is recorded as `{"stream": [<line>, …]}`, each frame with its events sorted by `(Topic, Type, Key)`. The usual normalisation then applies, with `Index` among the scenario's index keys.

### Task 85: Record the event stream

**Files:**
- Modify `xtask/src/fixtures.rs` (`stream` steps, `HttpTransport::stream`).
- Create `fixtures/api/scenarios/events.toml` (the dev reference, client-free, replayed).
- Update `docs/protocol/schema/samples.toml` (the new samples, `"-"` for the stream bodies), `docs/protocol/http-api.md` (an "Event stream" section and the covered-routes row) and `fixtures/api/deviations.toml` (Q111 framing).
- Test `xtask/src/fixtures.rs`.

- [ ] **Step 1: write the xtask tests:**
  - `streams_are_read_to_a_frame_count`: a fake server writes `{}`, three frames and then stays open. With `frames = 2` the step records `{}` and the first two frames and returns well before the timeout.
  - `streams_end_at_the_timeout`: a fake server writes `{}` and stays open. The step records `["{}" as {}]` after about `timeout_ms`, with no error.
  - `frame_events_are_sorted`: a frame with events in the order Job, Evaluation, Deployment is recorded in the order Deployment, Evaluation, Job.
  - `a_stream_error_is_recorded_whole`: a 400 with a text body is recorded as for any step.

  Run `./dev cargo nextest run -p xtask` → FAIL.
- [ ] **Step 2: implement.** Run → PASS.
- [ ] **Step 3: write the scenario.** It is client-free and every write targets the pool `empty`, which has no nodes. Every stream read lists the topics `Job`, `Evaluation`, `Deployment`, `Variable` and `NodePool` (never `Node`, `Allocation` or a missing `topic`), uses `path_template = true`, and starts at a captured index. The steps:
  - create the pool, register `cf` (capture `reg`), and wait for its `Status` to be `running`;
  - put and delete the variable `x`;
  - read from `reg`;
  - read `topic=Job:cf`, `topic=Evaluation:cf`, `topic=Job:*`, `topic=*:cf` and `topic=Job:nope` (heartbeat only);
  - read `topic=job` (nothing), `namespace=other` with `Job` and `NodePool`, `namespace=*`, and `index=99999999` (the newest frame);
  - `/evaluate` with `{"JobID":"cf"}`, then read from its index;
  - register a periodic parent and force it, and register a parameterized parent and dispatch it; read from the first of these;
  - pause and resume the deployment of `cf`, mark version 0 stable, create a namespace, write the scheduler configuration; read from the first of these;
  - stop `cf`, then purge it; read from the stop's index;
  - the errors: `topic=Job:cf:x`, `index=abc`, and `PUT`, `POST` and `DELETE`.
- [ ] **Step 4:** record twice with `fixtures/api/record.sh` and diff the two recordings. Compare the recording with Observed and correct Q111–Q115 where it differs.
- [ ] **Step 5:** map the samples, then run `./dev cargo xtask schema-check`. Write the docs and the deviation.
- [ ] **Step 6: commit** `feat(fixtures): event stream scenario`.

### Task 86: Change journal and frames

**Files:**
- Modify `crates/ronin-state/src/store.rs` (the journal).
- Create `crates/ronin-server/src/events.rs` (`Event`, `Frame`, `Tag`, `tag`, `frames`).
- Test `crates/ronin-state/tests/changes.rs` and `crates/ronin-server/tests/events.rs`.

- [ ] **Step 1: write the tests:**
  - `changes_keep_the_last_value_in_first_write_order`: upsert eval A, then job J, then A again, then delete alloc X (present). The changes are `[A (second value), J, X deleted]`.
  - `changes_skip_other_tables`: summaries, versions, namespaces and the scheduler configuration journal nothing, and a delete of a missing object journals nothing.
  - `register_splits_job_and_evaluation`: `tag(&Write::Register{..})` over a job and an evaluation gives two frames at the index, `[Job JobRegistered]` then `[Evaluation JobRegistered]`.
  - `a_purge_marks_the_job_deleted`: the job event's payload serializes as `{"Deleted":true,"Job":{…}}`.
  - `plan_result_in_one_frame`: a plan's evaluation, deployment, allocation and job are one frame of `PlanResult` events.
  - `allocation_payload_has_no_job`: the serialized payload has no `Job` key, and every other key of the allocation's API form.
  - `variable_payload_is_metadata`: an upsert gives `{"Deleted":false,"Metadata":{…6 keys…}}`, and a deletion gives the deleted variable's metadata with `Deleted: true`.
  - `filter_keys_per_topic`: an evaluation without a deployment gives `["j",""]`, a deployment gives `["j"]`, and a job, node, pool or variable gives `null`.
  - `writes_without_events`: `Stability`, `UpsertNamespace`, `SchedulerConfig`, `AutopilotConfig` and `Gc` give no frame.
  - `event_json_key_order`: the frame and event keys are in the recorded order.
  - `every_write_has_a_tag`: one case per `Write` variant, asserting its Q113 type. An exhaustive `match` in the test makes a new variant fail to compile.

  Run → FAIL.
- [ ] **Step 2: implement** (Q112, Q113). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: events from committed writes`.

### Task 87: The broker and the log

**Files:**
- Modify `crates/ronin-server/src/{events.rs,log.rs}`.
- Test `crates/ronin-server/tests/events.rs` and `crates/ronin-server/tests/log.rs`.

- [ ] **Step 1: write the tests:**
  - `subscribe_starts_at_the_newest_frame_at_or_below`: with frames at 10, 12 and 12, `subscribe(11)` yields 10, 12, 12; `subscribe(12)` yields 12, 12; `subscribe(100)` yields the last 12; `subscribe(0)` yields 10.
  - `old_frames_leave_the_buffer`: with capacity 3, after five frames `subscribe(0)` starts at the third.
  - `a_slow_subscriber_skips_to_the_oldest`: subscribe, publish capacity + 2 frames, and the next `next()` is the oldest buffered frame.
  - `next_waits_for_a_publish`: under paused tokio time, `next()` is pending until `publish`.
  - `the_log_publishes_after_commit`: through `LocalLog::write(Register)`, a subscriber gets the two frames, and the state read on receipt already has the job.
  - `a_failed_write_publishes_nothing`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q114). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: the event broker`.

### Task 88: The route

**Files:**
- Create `crates/ronin-http/src/events.rs`.
- Modify `crates/ronin-http/src/lib.rs` (routing outside the layers).
- Test `crates/ronin-http/tests/events.rs`.

- [ ] **Step 1: write the tests** (`// req: API-007 (...)`):
  - `the_stream_answer`: the status and headers of Q111. The first line is `{}`. A registration gives its two frames as lines.
  - `heartbeats_every_thirty_seconds`: under paused time, `{}` at 0, then none at 29 s and one at 30 s, with no frames in between, and again at 60 s.
  - `stream_is_neither_compressed_nor_pretty`: `Accept-Encoding: gzip` and `?pretty` give the plain lines.
  - `topic_filters`:
    - `Job:cf` keeps the job's events;
    - `Evaluation:cf` keeps them through `FilterKeys`;
    - `*:*`, `Job:*` and none keep all;
    - `job` keeps nothing;
    - two `topic` parameters add up.
  - `namespace_filters`: `default`, `other` (no job events, pool events kept) and `*`.
  - `filter_errors`: `Job:a:b` is the recorded 400 text; `index=abc`, `index=+1`, `index=99999999999999999999` and `index=-1` give the texts of Q115.
  - `a_dropped_stream_unsubscribes`: drop the response body, and the broker's subscriber count is back to 0 (`EventBroker::subscribers(&self) -> usize`, added for this test).
  - `the_refused_stream_methods`: `PUT`, `POST` and `DELETE` are the 405.
  - `no_broker_is_a_500` (Q116).

  Run → FAIL.
- [ ] **Step 2: implement** (Q111, Q115, Q116). Run → PASS, gates.
- [ ] **Step 3: commit** `feat: /v1/event/stream`.

### Task 89: Replay and close

**Files:**
- Modify `devenv/scripts/compat-api.sh` (`events` joins the defaults).
- Test `crates/ronin/tests/agent.rs`.

- [ ] **Step 1:** write `events_over_a_socket`. Open `/v1/event/stream?topic=Job` on the dev agent, register a job, and read lines until the `JobRegistered` frame arrives (within 5 s). Close the connection, and register a second job: the agent still answers.
- [ ] **Step 2:** run:
  - `./dev compat-api` (10 scenarios). For each difference, decide whether ronin or a Q113 entry is wrong, fix it, and note the decision in the Q;
  - all gates, schema-check and the coverage baseline;
  - mutants on the new modules with `CARGO_TARGET_DIR` unset;
  - task-done with `./dev cargo nextest run`.
- [ ] **Step 3: commit** `test: the event stream against the dev agent`.

### H18 Review Focus

- **A client that hangs up:** its subscription ends and nothing keeps a reference to it. A thousand short-lived streams leave the broker's subscriber count at 0 (Task 88, `a_dropped_stream_unsubscribes`).
- **A slow reader** (a stalled TCP window): the log's commit never waits for a subscriber. `publish` only appends under a short lock, and a lagging subscriber skips ahead (Task 87, `a_slow_subscriber_skips_to_the_oldest`).
- **Events and state agree:** a frame is published only after its commit, so a client that reads the object on receipt sees at least that index (Task 87, `the_log_publishes_after_commit`).
- **Large payloads under the store's lock:** frames hold `Arc`s of the written objects. JSON encoding happens in the route, per subscriber, outside every lock.
- **Writes with no events or new writes:** every `Write` variant is covered by `tag`. A new variant must not silently emit nothing (Task 86, `every_write_has_a_tag`, exhaustive).

## H19: Scheduler parity

The `events` scenario (H18, Task 85) recorded what Nomad 2.0.7's dev agent writes, index by index, for a job it cannot place (pool `empty`). The Task 89 replay found the dev agent writing a different sequence, so `events` stayed out of the compat-api defaults (Q113, "Task 89"). H19 makes the dev agent write the recorded sequence. The user chose it as H19 on 2026-12-17.

The evidence is `fixtures/api/recorded/events.json`, which records every write as a frame with its payloads. No new recording is needed to start. The reference was down when this was planned, and the probes Q119 lists wait for it.

**What ronin has today:**
- `SchedulerProcessor::run` (`crates/ronin-server/src/scheduler.rs`) submits the plan, then makes one `write_evals` call. That call carries the completed evaluation and the blocked evaluation together (`eval_writes`, `crates/ronin-server/src/eval_writes.rs`).
- `PlanResult` writes the plan's allocations and deployment, not its evaluation.
- The deployment watcher (`crates/ronin-server/src/deployments.rs`) writes a `deployment-watcher` evaluation for a deployment it has not seen yet (`follow_health`: `seen.is_none_or(..)`). Its evaluations carry zero times and the job's `JobModifyIndex`.
- `summary::job_status` (Q30) keeps a job `pending` while an evaluation is pending or blocked, and makes a stopped job `dead` at once.

**Observed** (`events.json`; `<index:n>` as recorded):
- **Register of `cf`** (service, `Count` 1, pool `empty`):
  - At 2, the job and its `job-register` evaluation.
  - At 3, the blocked evaluation on its own (`EvaluationUpdated`). It has status `blocked`, `TriggeredBy: queued-allocs`, `PreviousEval`, `SnapshotIndex` 2 and the same `FailedTGAllocs` as the completion.
  - At 4, `PlanResult` with the new deployment (`running`) and the evaluation. The evaluation is still `pending`, and only its `ModifyIndex` changed.
  - At 5, `EvaluationUpdated` with:
    - the evaluation `complete`, with `BlockedEval`, `DeploymentID` (the plan's deployment), `PlanAnnotations.DesiredTGUpdates` (`g`: `Place` 1, all others 0, `PreemptedAllocs` null), `QueuedAllocations {"g":1}` and `SnapshotIndex` 2;
    - the job, now `running`.
- **`FailedTGAllocs.g`:** `NodePool` is the job's pool (`"empty"`), `NodesAvailable: {}`, `ScoreMetaData: null`, `Scores: null`, and the count fields are 0.
- **Evaluate** (`cf` again, with the deployment already running):
  - at 8, the new evaluation (`AllocationUpdateDesiredStatus`);
  - at 9, its blocked evaluation;
  - at 10, the completion;
  - at 11, the earlier blocked evaluation (`<uuid:2>`) `canceled`.
  
  There is no `PlanResult`, because the plan changed nothing.
- **A periodic child and a dispatched child** (batch, no deployment): the same three writes (evaluation, blocked, completion), with no `PlanResult`, and the child stays `pending` (no `Job` event at the completion).
  - The parents have `Periodic.TimeZone: "UTC"` and `ParameterizedJob.Payload: "optional"` without having sent them.
  - A dispatched child keeps its parent's `ParameterizedJob`.
- **Pause and resume of `cf`'s deployment:**
  - at 20, `paused`;
  - at 21, `running` and a `pending` `deployment-watcher` evaluation in one write. The evaluation has `DeploymentID`, `CreateTime`/`ModifyTime` set and no `JobModifyIndex`;
  - then, as for evaluate: at 22 blocked, at 23 complete, at 24 the previous blocked evaluation canceled.
  
  No watcher evaluation was written when the deployment was created at 4.
- **Stop of `cf`:**
  - at 28, `JobDeregistered`: the job has `Stop: true` and is still `running`, and its `job-deregister` evaluation;
  - at 29, `PlanResult` with the deployment `cancelled` (`Cancelled because job is stopped`) and the evaluation;
  - at 30, the blocked evaluation `canceled`, the deregister evaluation `complete` and the job `dead`.
- **The answers:**
  - A variable write or delete answers `Vary: Origin`.
  - Periodic force, dispatch and stable answer `X-Nomad-Index` without `X-Nomad-KnownLeader`, `X-Nomad-LastContact` and the next-token header.
  - Stable's body is `{"Index"}` only.

Not in H19:
- placements on real nodes, and the job statuses that follow from them (they need a client);
- recording the Q119 probes (they need the reference);
- compat-sched parity (it needs the protocol team's recordings).

**Precondition for execution:** the dev container's disk had 286 MB free on 2026-12-17, with `rsmad-target` taking about 70 GB. Builds, `./dev cov` and `./dev compat-api` need it pruned first. That is the user's step.

### H19 Open Questions

- **Q117 (the order of a run's writes, recorded):**
  - A run that cannot place everything writes its blocked evaluation on its own first.
  - Then, if the plan changes anything, `PlanResult` commits the plan together with the run's evaluation unchanged except for its `ModifyIndex`.
  - Last comes the completion: the evaluation with its outcome and `BlockedEval`.
  - A run that places everything cancels its job's blocked evaluations in the completion's write, before the completion, with `StatusDescription` `evaluation "<the run's evaluation>" successful` (recorded: the stop, 30). The run does it, from its snapshot, not the commit (Task 96): the text names the run's evaluation and its outcome, which the run has; the broker runs one evaluation of a job at a time, so no other blocked evaluation of the job is written between the run's snapshot and its completion; and the commit stays a plain write. The run's own evaluation, when it was itself blocked and released, is not among them.
  - A blocked evaluation replaced by a newer one of its job is cancelled in a later write, after the completion, with `StatusDescription` `existing blocked evaluation exists for job "<job>"` (recorded: 11, 24). Both texts quote the ID as Go's `%q` does; ronin quotes with Rust's `{:?}`, which differs only for control characters (provisional).
  - The completion carries `DeploymentID`: the ID of the job's latest deployment after the plan, terminal or not. It is recorded for a new deployment (5), an existing one (10), a watcher evaluation (23) and a stop that cancelled it (30). The purge's completion (32), and children without a deployment (15, 19), carry none (provisional: a purged job's deployment counts as gone, so a watcher evaluation of a purged job carries none either).
  - The plan's new deployment has `ModifyTime` 0 (recorded, 4). Every later status update stamps it with the write's time: recorded for pause, resume and the stop's cancel (20, 21, 29); provisional for promotion, success and failure.
  - A stop's completion counts every group with all counts 0 (recorded, 30); `job plan` of a stopped job answers the same zero-count groups (provisional).
  - Provisional, unobserved (Tasks 91 and 96):
    - A plan that is refreshed and rerun (the `MAX_PLANS` loop) keeps the run's one blocked evaluation. Its ID is fixed for the run, and a rerun rewrites the same evaluation.
    - A rerun that no longer blocks cancels the earlier attempt's blocked evaluation in the completion's write, as above.
    - A blocked evaluation committed while its evaluation is outstanding in the broker (a worker holds it) is held by the leader, not tracked, until that evaluation ends. Held-ness depends on the broker: a blocked evaluation whose evaluation is not outstanding is tracked at once.
    - When the evaluation ends: the blocked evaluation it names in `BlockedEval` is tracked and the other held ones (from runs given up) are cancelled as replaced. A `complete` evaluation that names none placed everything: its run cancelled the ones in its snapshot, and the leader cancels any other held one. That fallback cancel uses the replaced text, `existing blocked evaluation exists for job "<job>"` (`desc_duplicate`): ronin's choice, as no recording shows it. A `failed` or `canceled` evaluation decides nothing: all held ones are tracked in the order written, and the tracker keeps the newest.
    - Capacity released while a blocked evaluation is held is not lost: the tracker remembers the change, and the held evaluation is released as soon as it is tracked.
    - Held blocked evaluations are not in `nomad.nomad.blocked_evals.total_blocked` while their run lasts, so the gauge under-counts for that time (ronin's choice, H23 Task 115). Counting them would count the blocked evaluations of runs that were given up, which end cancelled, and a job twice while an older one of it is tracked. The window is one run, and no recording reads the gauge during one.
    - An evaluation is ended once. A write that would end, or write again, an evaluation the state already has `complete`, `canceled` or `failed` skips it: a stale blocked evaluation cancelled both as replaced and by a run's completion keeps the first cancel's description, and no second event is sent (provisional).
- **Q118 (the watcher's evaluations, recorded where observed):**
  - A deployment the watcher sees for the first time is not evaluated unless it already has healthy allocations (provisional; recorded only for a new deployment with none). This includes a leader's takeover: a deployment without healthy allocations is not evaluated then either (provisional).
  - A resumed deployment is evaluated in the same write as its status change (recorded).
  - A watcher evaluation carries `CreateTime` and `ModifyTime` (the write's time) and no `JobModifyIndex` (zero, left out). Recorded for the resume (21); every other watcher evaluation (health, promotion, failure by hand) is stamped the same way (provisional).
  - Pause and resume set every group's `RequireProgressBy` to the write's time plus the group's `ProgressDeadline` (provisional: recorded only as set, from the pause on, with times normalized; 20, 21).
- **Q119 (job status; revises Q30; recorded by H21 where Q134 and Q137 say so, provisional otherwise):**
  - A job that is not stopped is:
    - `running` with a non-terminal allocation, or as a periodic or parameterized parent (as before);
    - `running` with a non-terminal deployment (`running`, `paused`, `pending`; recorded for `running`);
    - `pending` with a pending or blocked evaluation and none of these;
    - `dead` after it ran (as before).
  - A stopped job keeps its status while a `job-deregister` evaluation of it is pending, and is `dead` after (recorded). Meanwhile it counts as live (except a stopped system job, which is `dead` at once: see below and Q137), so deleting its namespace or node pool is refused until that evaluation ends (indefinitely while the broker is paused), and garbage collection and `prohibit_overlap` treat it as live (provisional).
  - A deployment that turns terminal on its own write recomputes its job's status in that write (provisional). Its creation and its other status changes do not (recorded: the plan that creates it, 4, leaves the job `pending`).
  - Recorded by H21 (Q134; `backlog` `mp0-read`, `pd-read`, `nj-stopped`, `nj-dead`, `ns2-delete`, `p2-delete`): a service job with `Update.MaxParallel` 0 that cannot be placed stays `pending`; a paused deployment's job stays `running`; a stop keeps the job's status while its evaluation is pending; the namespace and node pool of such a job cannot be deleted (500, the recorded texts).
  - Recorded by Task 107's replay and the 2.0.7 probes of 2026-12-20 (Q137): `fd` `dead` at `<index:72>` with no allocation and nothing waiting (`fd-dead`); `sy` (system) `dead` at its stop's `<index:41>` and `sb` (sysbatch) at its stop's completion, `<index:44>` (`jobs`); a stopped system job `dead` at once even with a running allocation (probe, `docs/protocol/http-api.md`). ronin's reading of them (provisional, Q137): any deployment means the job ran, and a stopped system job is `dead` at once, so its namespace and pool can be deleted while its allocations run. Still provisional as well: GC and `prohibit_overlap` treating a stopping job as live, and the recompute on a deployment's terminal write.
- **Q120 (defaults and children, recorded):**
  - Registration fills `Periodic.TimeZone` with `"UTC"` when it is empty and `ParameterizedJob.Payload` with `"optional"` when it is empty. An explicit value stays.
  - A dispatched child keeps its parent's `ParameterizedJob`. It is still no parameterized parent (provisional, ronin's earlier answers kept): dispatching from it is refused (`job is not parameterized`), and the job list stub says `ParameterizedJob: false` for it.
  - Schedules still read an empty time zone as UTC, so restored jobs without it behave the same.
  - A child dispatched without a payload stores `Payload` `"AA=="`, one zero byte (recorded, 17). ronin reads it as the snappy block format's encoding of an empty input and stores every payload in that format, as one literal per 64 KiB (Task 96, provisional): a real compressor may store a compressible payload in fewer bytes. Settled by Q133 (H21, recorded `backlog` `payload-events`, `child-hello`, `child-hello-versions`): the snappy block is what the reference stores and streams (`BRBoZWxsbw==` for `hello`), `GET /v1/job/:id` shows the decoded bytes, `/versions` the stored ones. Whether a real compressor stores a compressible payload in fewer bytes stays unrecorded.
- **Q121 (answers, recorded):**
  - Revised by Q129 and Q135 (H21, re-recorded `variables`): every variables answer carries `Vary: Accept-Encoding` and then `Vary: Origin`, errors included, and compresses; the 307 for a path with `//` carries `Vary: Accept-Encoding` only (`path-double-slash`), and a path ending in `/` is its own variable. Corrected by Task 114 (H23, recorded `over-one-mib`, `list-delete`): the reference answers no 413; a body over ronin's 1 MiB is the item size 400 (Q135), and the 405 carries both `Vary` lines. The first reading, "`Vary: Origin` in place of `Vary: Accept-Encoding`", was the recorder keeping the last of two header lines.
  - Periodic force, dispatch and stable answer only `X-Nomad-Index` from the query meta.
  - The bodies have only the recorded keys: force `{EvalCreateIndex, EvalID, Index}`, dispatch `{DispatchedJobID, EvalCreateIndex, EvalID, Index, JobCreateIndex}`, stable `{"Index"}` (recorded, steps `force`, `dispatch`, `stable`). The other unrecorded write answers keep Q46's meta fields (provisional).
  - `evaluate` writes its evaluation with the job's `ModifyIndex` as `JobModifyIndex`, and answers it (recorded: `events.json` 8, after the job turned `running` at 5; `evaluations.json` `force-evaluate`). This revises Q26.

### H19 Interfaces

- `crates/ronin-server/src/eval_writes.rs`:
  - `pub struct EvalWrites { pub update: Option<Evaluation>, pub create: Vec<Evaluation> }`: `update` becomes an `Option`, so a write can carry only the blocked evaluation.
  - `pub fn blocked_eval(eval: &Evaluation, outcome: &Outcome, id: &str, snapshot_index: u64, now: i64) -> Option<Evaluation>`
  - `pub fn eval_writes(eval: &Evaluation, outcome: &Outcome, snapshot_index: u64, blocked_id: Option<&str>, deployment_id: &str, now: i64) -> Evaluation`: the completion only.
- `crates/ronin-server/src/plan_request.rs`: the plan request names its evaluation. `PlanResult`'s commit rewrites that evaluation at the plan's index when the request is not empty.
- `crates/ronin-scheduler`: the failed-placement metric is serialized as recorded (`NodePool`, `NodesAvailable: {}`, `ScoreMetaData: null`), and the outcome carries `PlanAnnotations` (`DesiredTGUpdates`).
- `crates/ronin-server/src/summary.rs`: `job_status` per Q119.
- `xtask` fixtures:
  - `pub fn compare(recorded: &Value, replayed: &Value, rules: &Normalize) -> Vec<String>` normalizes both sides with the scenario's current rules before diffing. Normalization is idempotent on recorded placeholders.
  - Frame events tie-break on their payload with UUIDs masked, before UUIDs are numbered.

### Task 90: Replay that holds still

**Files:**
- Modify `xtask/src/fixtures.rs` and `fixtures/api/scenarios/events.toml` (`NodePool` `Hash` in `volatile_keys`, as in `node_pools.toml`).

- [ ] **Step 1: write the tests:**
  - `replay_normalizes_the_recorded_side`: a recording holding a raw `Hash`, compared under rules that mark `Hash` volatile, shows no difference.
  - `normalizing_twice_changes_nothing`: `normalize` applied to an already normalized recording (placeholders `<uuid:n>`, `<time>`, `<index:n>`, `<volatile>`) leaves it equal.
  - `uuids_first_seen_in_one_frame_number_by_payload`: two events of one topic and type whose keys are new UUIDs, in either raw order, get the same `<uuid:n>` each.

  Run → FAIL.
- [ ] **Step 2: implement** `compare` and the tie-break. Run → PASS, gates. `./dev compat-api` still passes its 9 defaults.
- [ ] **Step 3: commit** `fix(xtask): replay normalizes both sides; frame order without raw UUIDs`.

### Task 91: A run's writes in the recorded order

**Files:**
- Modify `crates/ronin-server/src/{scheduler.rs,eval_writes.rs,plan_request.rs,commit.rs}` and the sink the processor writes through.
- Test `crates/ronin-server/tests/` (the scheduler-processor tests) and `crates/ronin-server/tests/events.rs`.

- [ ] **Step 1: write the tests**, all against a `LocalLog` with an `empty` pool and the recorded `cf` job, reading frames from the broker:
  - `an_unplaceable_register_writes_as_recorded`: the frames after the registration are:
    - at +1, `Evaluation` `EvaluationUpdated` `blocked`;
    - at +2, `PlanResult` with `Deployment` and `Evaluation` (`pending`, `ModifyIndex` = +2);
    - at +3, `EvaluationUpdated`: the evaluation `complete` with `BlockedEval` = the blocked ID, and the `Job`.
  - `an_empty_plan_writes_no_plan_result`: a second evaluate of `cf` gives blocked, complete, then the previous blocked `canceled`, with no `PlanResult` (Q117).
  - `a_refreshed_plan_keeps_one_blocked_eval`: with a sink that answers the first submit with `refresh_index`, the run writes one blocked evaluation in total.
  - `a_redelivered_eval_leaves_one_blocked_eval_live`: when a run is abandoned after its blocked write and its evaluation is redelivered, exactly one blocked evaluation of the job is live afterwards. The other is `canceled` by the leader's duplicate rule.

  Run → FAIL.
- [ ] **Step 2: implement** (Q117). Run → PASS, gates and mutants on the changed functions.
- [ ] **Step 3: commit** `fix: a run writes its blocked evaluation, plan and completion as recorded`.

### Task 92: The completion's content

**Files:**
- Modify `crates/ronin-scheduler` (the failed-placement metric and `DesiredTGUpdates`) and `crates/ronin-server/src/eval_writes.rs`.
- Test the scheduler crate's metric tests and `crates/ronin-server/tests/events.rs`.

- [ ] **Step 1: write the tests:**
  - `failed_placement_metric_serializes_as_recorded`: the JSON of the `cf` metric equals `events.json`'s `FailedTGAllocs.g`, apart from `AllocationTime`.
  - `the_completion_carries_deployment_and_annotations`: after the register, the completion has `DeploymentID` = the plan's deployment, `PlanAnnotations` = `{"DesiredTGUpdates": {"g": {…"Place": 1…}}, "PreemptedAllocs": null}`, `QueuedAllocations {"g": 1}` and `SnapshotIndex` = the registration's index. The blocked evaluation carries the same `FailedTGAllocs`.
  - `a_stop_completion_carries_the_cancelled_deployment` (index 30), and `a_purge_completion_has_no_deployment` (index 32).

  Run → FAIL.
- [ ] **Step 2: implement** (Q117). Run → PASS, gates and mutants.
- [ ] **Step 3: commit** `fix: the completion and the failed-placement metric as recorded`.

### Task 93: The watcher's evaluations

**Files:**
- Modify `crates/ronin-server/src/deployments.rs`, and the 2.0.7 schema overlay if `JobModifyIndex` 0 is not yet left out (evidence: `events.json` index 21).
- Test `crates/ronin-server/tests/` (the deployment-watcher tests).

- [ ] **Step 1: write the tests:**
  - `a_new_deployment_without_health_is_not_evaluated`: no `deployment-watcher` evaluation after the register.
  - `a_resumed_deployment_is_evaluated_in_its_write`: a resume gives one write with the deployment `running` and a `pending` watcher evaluation with `CreateTime` = `ModifyTime` = the write's time, `DeploymentID` set and no `JobModifyIndex` key in its JSON.
  - `a_new_deployment_with_health_is_evaluated`: a deployment first seen with one healthy allocation is evaluated (Q118, provisional).

  Run → FAIL.
- [ ] **Step 2: implement** (Q118). Run → PASS, gates and mutants.
- [ ] **Step 3: commit** `fix: the deployment watcher evaluates as recorded`.

### Task 94: Job status

**Files:**
- Modify `crates/ronin-server/src/summary.rs`, and the summary docs that quote Q30.
- Test `crates/ronin-server/tests/` (the summary tests).

- [ ] **Step 1: write the tests:**
  - `blocked_with_a_running_deployment_is_running`: `cf` after its completion is `running`, and the `Job` event rides the completion's write.
  - `blocked_without_a_deployment_is_pending`: a batch child with a blocked evaluation stays `pending`, with no `Job` event at its completion.
  - `a_paused_deployment_keeps_running`.
  - `a_terminal_deployment_does_not_count`: a job with a blocked evaluation whose deployment is `failed` or `cancelled` is `pending`.
  - `a_stop_keeps_the_status_until_its_evaluation_ends`: `running` at the deregister write, `dead` at its completion.
  - `a_stop_whose_evaluation_fails_is_dead`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q119). Amend Q30 to point to Q119. Run → PASS, gates and mutants.
- [ ] **Step 3: commit** `fix: job status while blocked and while stopping`.

### Task 95: Defaults, children and answers

**Files:**
- Modify `crates/ronin-jobspec/src/canonical.rs`, `crates/ronin-server/src/dispatch.rs`, `crates/ronin-http/src/{job_routes.rs,variables.rs,conventions.rs}`.
- Test the jobspec canonical tests, `crates/ronin-server/tests/` (the dispatch tests) and `crates/ronin-http/tests/`.

- [ ] **Step 1: write the tests:**
  - `periodic_time_zone_defaults_to_utc`, and `an_explicit_time_zone_stays` (`Europe/Zurich`).
  - `parameterized_payload_defaults_to_optional`, and `an_explicit_payload_stays` (`required`).
  - `a_dispatched_child_keeps_the_parameterized_block`.
  - `variable_writes_vary_on_origin`: `PUT` and `DELETE` answer `Vary: Origin`, and a variable read still answers `Vary: Accept-Encoding`.
  - `force_dispatch_and_stable_answer_only_the_index`: no `X-Nomad-KnownLeader` or `X-Nomad-LastContact`, and stable's body is `{"Index"}`.

  Run → FAIL.
- [ ] **Step 2: implement** (Q120, Q121). Run → PASS, gates. Run all compat-api scenarios: the 9 defaults still pass, so the defaults do not disturb any other recording.
- [ ] **Step 3: commit** `fix: periodic and parameterized defaults, dispatched children and answer headers as recorded`.

### Task 96: Replay and close

**Files:**
- Modify `devenv/scripts/compat-api.sh` (`events` joins the defaults, 10 scenarios), and Q113's Task 89 list in this plan.
- Docs: `docs/protocol/http-api.md`, wherever it states the job status or write order.

- [ ] **Step 1:** run `./dev compat-api events`. Expected: 0 violations. For each one left, decide whether ronin is wrong (fix it here) or the recording cannot be matched without a client (rule it in Q113, and keep `events` out with the count). Either way, every decision goes in the Q.
- [ ] **Step 2:** move Q113's Task 89 list to "fixed in H19", item by item. Then run:
  - all gates and schema-check;
  - the coverage baseline;
  - mutants on the changed lines, with `CARGO_TARGET_DIR` unset;
  - `./dev compat-api` (10 scenarios).
- [ ] **Step 3: commit** `test: the events scenario replays against the dev agent`.

### H19 Review Focus

- **A plan that is refreshed and rerun:** the run still writes one blocked evaluation, not one per attempt (Task 91, `a_refreshed_plan_keeps_one_blocked_eval`).
- **A run that dies between its blocked write and its completion:** the redelivered evaluation leaves exactly one blocked evaluation live, and the blocked tracker does not keep a stale one (Task 91, `a_redelivered_eval_leaves_one_blocked_eval_live`).
- **A deployment that is already over:** a failed or cancelled deployment does not keep a blocked job `running` (Task 94, `a_terminal_deployment_does_not_count`).
- **A stop whose evaluation never completes:** the job does not stay `running` forever once that evaluation has failed (Task 94, `a_stop_whose_evaluation_fails_is_dead`).
- **Defaults against explicit values:** an explicit time zone or payload is never overwritten, and an empty time zone in a restored job still schedules as UTC (Task 95, `an_explicit_time_zone_stays`, `an_explicit_payload_stays`).

## H20: System and housekeeping routes

The routes come from the public API docs: the system routes (https://developer.hashicorp.com/nomad/api-docs/system), evaluation delete (https://developer.hashicorp.com/nomad/api-docs/evaluations), job submission (https://developer.hashicorp.com/nomad/api-docs/jobs) and the scheduler worker routes (https://developer.hashicorp.com/nomad/api-docs/agent). `job_tracked_versions` (default 6) and `job_max_source_size` (default `"1M"`, an oversized source "is simply discarded and no error is returned") come from the server configuration docs (https://developer.hashicorp.com/nomad/docs/configuration/server). Everything else was observed black-box (CR-2) on 2026-12-18 with `curl` and the event stream against the `nomad-reference` compose service (`-dev`), and against `nomad-reference-server` for one snapshot. Task 97 turns it into a recording, and the recording wins where it differs.

The user chose H20 on 2026-12-18.

**What ronin has today:**
- `CoreGc::force` and `Leader::force_gc` (`crates/ronin-server/src/gc.rs`, `leader.rs`) collect everything terminal while ignoring the thresholds. The deletes go to the outbox as one `Write::Gc`, which emits no events (`events::tag`).
- `summary::job_summary` and `summary::refresh` compute a job's summary. Nothing recomputes every summary at once.
- `WorkerPool` (`crates/ronin-server/src/worker.rs`) has `set_paused`, `reconfigure` (it keeps the existing workers and adds or removes the newest) and `statuses` (`id`, `state`). The dev agent owns the pool as `_workers`, and no route reaches it.
- Job versions are never pruned: every version stays until the job is purged or collected.
- The register route reads only `Job` from its body, and its answer's `Warnings` is always `""`.
- Snapshot record 29 (JobSubmission, `docs/protocol/snapshot.md`) is kept opaque on restore.
- The scheduler configuration's `PauseEvalBroker` pauses the broker (H15).

**Observed:**
- **`PUT /v1/system/gc`:** 200 with an empty body, `Content-Length: 0`, no `Content-Type` and no index headers. It answers at once (the docs: "an asynchronous operation"). `GET`, `POST` and `DELETE` are the 405 `Invalid method`.
  - A stopped batch job `gcj` (dead, three terminal evaluations, no allocations): the evaluations were deleted at 21 with no events, then the job at 22 as one `Job` event of type `JobBatchDeregistered`, with payload `{"Deleted": true, "Job": <the job before, dead>}`. Afterwards the job is 404 and its summary is gone.
  - A stopped service job `svc` with a cancelled deployment: evaluations at 33 (`/v1/evaluations` index 33), the job at 34 (`JobBatchDeregistered`), and the deployment at 36 (`/v1/deployments` index 36), with no event for the deployment.
  - Recorded 2026-12-19 (`system.toml`, Task 97), a stopped batch job and a stopped service job with a cancelled deployment collected together: the evaluations at 14, both jobs at 15 (one `JobBatchDeregistered` event each, no event at 14 or 16) and the deployment at 16, with no gap between the writes. The probe's gap before 36 is not reproduced and is left unexplained; it shows in no read.
  - With nothing to collect, the Raft index moved by one and no table index changed.
- **`PUT /v1/system/reconcile/summaries`:** 200 with an empty body, as for gc; `GET` is 405.
  - With job `rj` (batch, `Count` 2, pool `empty`), its summary was rewritten at a new index (`ModifyIndex` 43 → 44, `Queued` 2 kept). `Children` went from `{"Dead":0,"Pending":0,"Running":0}` to `null`. The job itself was not written.
  - With no jobs at all, `/v1/jobs` and the summary index still moved to the reconcile's index.
  - It sends no events.
- **`DELETE /v1/evaluations`:** the body is `{"EvalIDs": [..]}` or `{"Filter": ".."}`. The checks come in this order:
  - **The body:**
    - no body is 400 `Request body is empty`;
    - JSON that does not parse is 400 with Go's decoder text (`invalid character 'o' in literal null (expecting 'u')`);
    - `{}` is 400 `evals must be deleted by either ID or filter`;
    - both fields are 400 `evals cannot be deleted by both ID and filter`.
  - **The broker:** when it runs, 500 `eval broker is enabled; eval broker must be paused to delete evals`.
  - **The IDs:**
    - an ID that is not 36 characters is 500 `failed to lookup eval: eval lookup failed: index error: UUID must be 36 characters`;
    - an ID that is not found is 500 `eval not found`, and then nothing is deleted, even when other IDs were found.
  - **A filter:**
    - one that does not parse is 500 with go-bexpr's parse error;
    - one that matches nothing is 200 `{"Count":0,"Index":0}` with `X-Nomad-Index: 0`;
    - `per_page` is ignored, so every match is deleted.
  - **Success:** 200 `{"Count":n,"Index":i}`, with `X-Nomad-Index: i` and no `X-Nomad-KnownLeader` or `X-Nomad-LastContact`. One write deletes them, with no events.
- **`GET /v1/job/:job_id/submission?version=n`:**
  - **Found:** 200 `{"Format","JobID","JobModifyIndex","Namespace","Source","VariableFlags","Variables","Version"}`, where `VariableFlags` is `null` when none were sent. `X-Nomad-Index` is the submission's `JobModifyIndex`, with the usual read headers. `index=` is accepted.
  - **Not found:** 404 `job source not found`, with `X-Nomad-Index: 0` and the read headers. That covers an unknown job, an unknown version, another `namespace`, a purged job and a version without a source.
  - **A bad `version`:** none, `abc` or `-1` is 400 `Unable to parse job submission version parameter`, without index headers.
  - **Other methods:** `PUT` is 405.
- **Where a submission comes from:** the register body's `Submission` `{"Source","Format","Variables","VariableFlags"}`.
  - A new version written without a `Submission` carries the previous version's submission forward, as its own `Version` and `JobModifyIndex`. Recorded for a changed registration, a stop (a new version with `Stop: true`), and a revert, which copies the submission of the version it reverts to.
  - An unchanged registration writes no version and keeps the stored submission, even when it sends a different one.
  - A purge deletes every submission of the job.
  - A `Source` over 1,000,000 bytes is discarded: the job registers, its version has no submission, and the answer's `Warnings` is `"1 warning:\n\n* job source size of 1.0 MB exceeds maximum of 1.0 MB and will be discarded"`. Exactly 1,000,000 bytes is kept. 1,000,001, 1,048,576 and 1,048,577 bytes are all discarded with that same text.
  - An empty `Source` and `Format` are stored as sent.
- **Versions:** after nine changed registrations (versions 0–8), `/v1/job/:id/versions` lists 8 to 3, and only those six have submissions (the docs: "Only the most recent 6 job source files are retained").
- **The snapshot** (`nomad-reference-server`, one job with a submission):
  - Record type 29 is a msgpack map with the keys `Format, JobID, JobModifyIndex, Namespace, Source, VariableFlags, Variables, Version`, in that order.
  - The snapshot has no table-index record for submissions.
- **`GET /v1/agent/schedulers`:** 200 `{"schedulers":[..],"server_id":"<node name>.<region>"}`, where each worker is `{"enabled_schedulers","id","started","status","workload_status"}`.
  - `started` is RFC 3339 in UTC, with nanoseconds and trailing zeros trimmed (`2026-12-18T20:59:25.819483354Z`).
  - No index headers; `HEAD` and `POST` are 405.
  - Of n workers, the ⌊3n/4⌋ oldest are `status: "Paused"`, `workload_status: "Paused"`, and the rest are `"Started"`, `"WaitingToDequeue"` when idle. Recorded for every n from 0 to 10.
  - 0 workers is `"schedulers": []`.
  - Recorded (`system.toml`): the list is oldest first, so the `Paused` worker comes first. The default `enabled_schedulers` of a fresh agent is in a different order on each start (not recorded).
- **`GET /v1/agent/schedulers/config`:** 200 `{"enabled_schedulers","num_schedulers","server_id"}`, no index headers. `pretty` indents it.
- **`PUT`/`POST /v1/agent/schedulers/config`:** with `{"num_schedulers","enabled_schedulers"}`, it answers the configuration after the update, as the `GET` does. `DELETE` is 405.
  - **Valid:**
    - `num_schedulers` from 0 to the number of CPUs (10 on the recording machine; 11 is refused);
    - `enabled_schedulers` naming only `service`, `batch`, `system`, `sysbatch` and `_core`, case-sensitive, and including `_core`;
    - unknown keys are ignored, and duplicates are kept as sent.
  - **Refused, each a 400 `Invalid request`:**
    - a missing field, or `{}`;
    - a negative or too large count;
    - a list without `_core`;
    - an unknown or wrongly cased name;
    - the camel-case keys `NumSchedulers`/`EnabledSchedulers`.
  - **Body errors:** an empty body is 400 `Invalid request: Request body is empty`. Bad JSON is 400 `Invalid request: <Go decoder text>`. A string count is 400 `Invalid request: json: cannot unmarshal string into Go struct field .num_schedulers of type int`.
  - **Unchanged:** the same count with the same set of names, in any order, changes nothing: the same workers, the same `started`, and the stored list keeps its old order.
  - **Changed:** any other valid update replaces every worker, with new IDs and new `started` times, even at the same count.
- **`GET /v1/operator/license`:** 204 with no body (not in H20).

Not in H20:
- ACL checks (every route here needs a management token);
- the agent settings `job_tracked_versions`, `job_max_source_size`, `num_schedulers` and `enabled_schedulers` (they wait for the agent configuration doc);
- node collection by a forced GC in a scenario (it needs a client to bring a node down);
- `/v1/operator/license`, `/v1/jobs/statuses` and `/v1/jobs/parse`;
- the reference's empty writes, a GC with nothing to collect and reconcile's second index, which no read shows (a deviation).

### H20 Open Questions

- **Q122 (the scheduler worker routes; recorded, except where marked):**
  - The routes, bodies, checks and texts are as observed.
  - The body is read as Go's decoder reads it (Task 101, observed on the 2.0.7 reference on 2026-12-19, `docs/protocol/http-api.md`, `/v1/agent/schedulers/config`):
    - a body that is not an object fails as `api.AgentSchedulerWorkerConfigRequest`, and a `null` body is plain `Invalid request`;
    - a missing or `null` count is 0;
    - keys match without case, and a later key wins;
    - a wrong-typed element is `.enabled_schedulers.<i>`, and a `null` element is `""`, which validation refuses.
    - Provisional, not probed, from the public `encoding/json` docs (https://pkg.go.dev/encoding/json#Unmarshal: `null` "has no effect" on a non-pointer value and sets a slice to nil):
      - a `null` count after an earlier one keeps the earlier value;
      - a later `"enabled_schedulers":null` empties the list.
    - Provisional, by analogy with the probed `.enabled_schedulers.0` and Task 100's `.EvalIDs.<i>`: the element text for other kinds and indexes, for example `["_core",{}]` gives `.enabled_schedulers.1`.
  - The CPU limit is `std::thread::available_parallelism()`.
  - An update is a no-op when the count and the name set are unchanged, and otherwise replaces every worker. The new workers start at once. The replaced workers finish and ack the evaluation in hand (as a dropped pool's do), and the update waits for them. Dropping the update while it waits (a client gone) leaves the new workers and the configuration in place (Task 101 fix round).
  - The routes reach the pool through `Schedulers`, whose reads are async as well (Task 101): a reconfiguration holds the pool while it waits, and a read waits for it.
  - The configuration lives in memory until the agent stops (the docs: "until the node is restarted").
  - The statuses (provisional where not observed):
    - a pool or leader pause is `Paused`/`Paused`;
    - waiting for an evaluation is `Started`/`WaitingToDequeue` (recorded);
    - processing one is `Started`/`Scheduling`;
    - a backoff after a failure is `Started`/`Backoff`;
    - a stopped worker is not listed.
- **Q123 (the leader's share, recorded):** a pool whose server leads pauses its ⌊3n/4⌋ oldest workers. They are paused the same way `set_paused` pauses a worker: one holding an evaluation finishes it first. The dev agent always leads, so it always pauses its share from the start (`WorkerConfig.leading`). With one worker, none is paused.
  - Open, for leader step-down: the dev agent's pool lock is held while a reconfiguration waits for the evaluation in hand. A future `set_leading(false)` on step-down must not take that lock behind such a wait, because the evaluation's processor may be waiting on the stepping-down leader's plan applier. `set_leading` needs only `&self`, so call it without waiting behind a reconfiguration.
- **Q124 (job submissions; recorded, except where marked):**
  - Stored per job and version, they are written, carried forward, copied by a revert, deleted by a purge, and discarded over 1,000,000 bytes of `Source`, as observed.
  - Provisional:
    - only `Source` counts toward the limit;
    - the warning's sizes are megabytes with one decimal (`{:.1} MB` of bytes / 1,000,000);
    - a scale that writes a new version carries the submission forward;
    - a collected job loses its submissions as a purged one does;
    - a dispatched or periodic child has none;
    - a changed registration whose source was discarded as oversized stores none for its new version (unrecorded): the previous version's is not carried forward, so `/v1/job/:id/submission?version=n` never serves a source the spec did not come from. Older versions keep theirs, and the write prunes as any new version does (`commit::Submission::Discarded`).
  - Snapshots carry them as record 29, with no table-index record.
  - An unchanged registration writes neither the job nor its version: its answer's `JobModifyIndex` is the stored one, and only its evaluation is written, at a new index, naming that `JobModifyIndex` (recorded `sj-unchanged` and `sj-versions`, found in Task 102's replay; the evaluation's `JobModifyIndex` revised by Q134, Task 106: it is 0). Revised by Q134 (H21, recorded `backlog` `ur-again`, `ur-read`, `ur-versions`, `scale-same`): the answer's `JobModifyIndex` is the stored job's `ModifyIndex`, the job and its version are not rewritten, and a scale to the group's current count is no unchanged write: it writes a new version. Provisional as well: an unchanged registration of a periodic or parameterized parent is an empty write, with no evaluation and no `Job` event.
  - A revert answers with the read headers, `X-Nomad-KnownLeader: false` and `X-Nomad-LastContact: 0`, unlike register (recorded `sj-revert`, Task 102).
- **Q125 (version retention; recorded):**
  - A job keeps its six newest versions (`JOB_TRACKED_VERSIONS`).
  - A write that adds a version deletes the oldest beyond six, with their submissions.
  - Provisional: stable versions are pruned like any other, and a revert to a pruned version is refused as a revert to an unknown version is.
- **Q126 (forced GC; recorded where observed):**
  - The route asks the leader for a forced collection and answers at once. Without a leader it answers 500 `No cluster leader`.
  - The deletes are written as up to four writes in this order:
    1. evaluations and their allocations (no events);
    2. jobs, each a `Job` `JobBatchDeregistered` event with `Deleted: true`;
    3. deployments (no events);
    4. nodes (provisional position, no events).

    Empty parts are not written.
  - Provisional: the timers' own collections are written the same way.
  - Within a part, a job is deleted only if it is still at the `ModifyIndex` it was judged at and, once the part's evaluations and allocations are gone, has no non-terminal evaluation (provisional, a controller ruling). A stopped, dead job registered again unchanged, still stopped, between the plan and the jobs part gets no job write (its status stays `dead`), only a pending evaluation; without the second rule the jobs part would delete it under that evaluation. An unchanged re-registration of a job that is not stopped survives through the first rule: its status refresh to `pending` moves its `ModifyIndex`.
  - Only deleted jobs emit events: a job a collection writes but keeps (a status refresh) emits none.
  - A deviation: the reference writes even when nothing is collected; ronin does not.
  - Found in Task 102's replay of the GC part:
    - a `job-deregister` evaluation (stop or purge) is of type `service` whatever the job's type (`commit::DEREGISTER_EVAL_TYPE`). Recorded for the stop of batch job `gcj` (`events-after-gc`), for service jobs, and by H21 for the purge of a batch job and the stops of a system and a sysbatch job (Q134, `backlog` `deregister-evaluations`). Consequences in ronin: the service scheduler runs these evaluations (chosen by the evaluation's type for a stopped or gone job, since Task 107: `sy-stop-done` and `sb-stop-done` annotate every group; a live job's own type decides, provisional, Q137), the broker queues them under `service`, and the GC ages a stopped batch job's deregister evaluation by `eval_threshold`, not `batch_eval_threshold` (`gc.rs`, which keys on the evaluation's type);
    - `GET /v1/job/:id` answers at the job's own `ModifyIndex`, not the jobs table's (recorded `gcj-dead`, read after `svc` was stopped at a later index); a missing job answers at the table's index.
- **Q127 (reconcile; recorded):**
  - One write recomputes and writes every job's summary at its index, and moves the summary table's index even when there are no jobs.
  - `Children` is `null` for a job that is no periodic or parameterized parent (recorded). A parent keeps its counts (provisional). The next refresh of the job writes its usual summary again (provisional).
  - No events, and jobs are not written.
  - A summary's `Queued` comes from the job's newest evaluation that has `QueuedAllocations`: a blocked or pending one has none and leaves the count of the run before it (recorded `gcj-queued`, `Queued: 1` while the blocked evaluation is the newest; found in Task 102's replay).
- **Q128 (evaluation delete; recorded, except where marked):**
  - The checks, their order, texts and statuses are as observed.
  - "Paused" means the stored scheduler configuration's `PauseEvalBroker`. The route checks it once, against its snapshot; the write does not check it again (a resume committed in between does not stop the delete).
  - Delete by ID is all or nothing.
  - Provisional (unrecorded, a controller ruling): a delete by filter skips a match that vanished between the route's match and the write, and answers `Count` with the number actually deleted. When every match vanished it answers as a filter matching nothing does (recorded `del-filter-none`): `{"Count": 0, "Index": 0}` with `X-Nomad-Index: 0`, although the write took an index.
  - A filter matches evaluations in every namespace (provisional) and ignores paging.
  - Observed on the 2.0.7 reference, 2026-12-19 — `docs/protocol/http-api.md` (`DELETE /v1/evaluations`), and agreeing with the recording (`del-by-id` 40, `del-filter` 41, `pv-evals-after` 40):
    - a body that is no JSON object (nor `null`) is `json: cannot unmarshal <kind> into Go value of type structs.EvalDeleteRequest` (`GO_DELETE_REQUEST`);
    - an `EvalIDs` element of the wrong type is `json: cannot unmarshal <kind> into .EvalIDs.<i> of type string`, `i` zero-based, without "Go struct field";
    - a delete by ID writes at a new index, moves the evaluations' table index and writes the new status of each affected job (a pending service job without allocations whose only evaluation was deleted is `dead`, at the delete's index), leaving the summaries alone; revised by Q134 (H21, recorded `backlog` `pj-summary-after-delete`): the summary of an affected child's parent is refreshed at the delete's index;
    - a delete by filter takes a new index, which it answers, but moves no table index and writes no job; the evaluations are deleted all the same;
    - a deleted evaluation's 404 answers the evaluations' table index.
  - `GET /v1/evaluation/:id` answers at the evaluation's own `ModifyIndex`, not the table's (recorded `pv-eval-still`, read after `del-by-id` moved the table; found in Task 102's replay). Provisional: with `related` as well.
  - Settled by Q130 (H21, recorded `backlog` `da-deployment-read`, `da-summary`; `backlog-client` `pa-allocation`, `node`): `GET /v1/allocation/:id`, `/v1/node/:id`, `/v1/deployment/:id` and `/v1/job/:id/summary` answer at the object's own `ModifyIndex` too.
  - Provisional:
    - only evaluations are deleted, not their allocations;
    - the leader drops deleted evaluations from the broker and the blocked tracker, so resuming does not deliver them; a run's writes committed after its evaluation was deleted do not write it back (not its completion, nor a cancel or failure of it), while its new follow-ups are written;
    - after a delete by ID a job's status is computed as if it had run (`dead` with nothing live or waiting), beyond the one observed case;
    - the IDs are checked in order and the first bad one answers (a short ID, then a missing one); a 36-character ID that is no UUID answers `eval not found`;
    - an empty `EvalIDs` or `Filter` counts as not given, and an ID named twice is deleted and counted once;
    - a delete by ID that changes a job's status emits no `Job` event (recorded by H21, Q134: `backlog` `delete-events`).
  - A filter that does not parse answers 500 with ronin's filter error text (a deviation from go-bexpr's text).

### H20 Interfaces

- **`ronin-state`:**
  - `Table::JobSubmission`: not in `Table::ALL`, because snapshots have no index record for it (Q124).
  - `State::job_submission(&self, namespace: &str, id: &str, version: u64) -> Option<&Arc<JobSubmission>>` and `State::job_submissions(&self, namespace: &str, id: &str) -> impl Iterator<Item = &Arc<JobSubmission>>`.
  - `Txn::upsert_job_submission(&mut self, s: impl Into<Arc<JobSubmission>>)` and `Txn::delete_job_submission(&mut self, namespace: &str, id: &str, version: u64) -> Option<Arc<JobSubmission>>`, both touching `Table::JobSubmission`.
  - `Txn::touch_table(&mut self, table: Table)`: moves a table's index with no object written (Q127).
  - The snapshot reads and writes `Record::JobSubmission` as type 29 instead of keeping it opaque.
- **`ronin-server::commit`:**
  - `pub const JOB_TRACKED_VERSIONS: usize = 6`.
  - `Write::Register { job, eval_id, submission: Submission }`, with `pub enum Submission { Carried, Sent(Box<JobSubmission>), Discarded }`: the route sends `Sent` for a source within the limit, `Discarded` for one over it and `Carried` for none. The commit sets a sent one's `JobID`, `Namespace`, `Version` and `JobModifyIndex`.
  - `Write::ReconcileSummaries`.
  - `Write::DeleteEvals { ids: Vec<String>, by_filter: bool }`: by ID, refused with `CommitError::NotFound { what: "eval", .. }` when one is missing, and then deletes none; by filter, a missing one is skipped. By ID it moves the evaluations' index and writes its jobs' new status; by filter it deletes through `Txn::delete_eval_unindexed`, moving no table index.
  - `Applied.removed_evals: Vec<String>`, reported to `Leader::eval_removed(&mut self, id: &str)`.
  - Every write that adds a version prunes per Q125 and carries the submission forward per Q124 (none for `Submission::Discarded`).
- **`ronin-server::gc`:** `GcPlan::parts(self) -> Vec<GcPlan>`, the non-empty parts in Q126's order. `commit::writes_of` writes each as its own `Write::Gc`.
- **`ronin-server::events`:**
  - `pub const JOB_BATCH_DEREGISTERED: &str = "JobBatchDeregistered"`.
  - `Tag` gains `jobs_only: bool`: `tag(&Write::Gc(_))` emits `Job` events of that type for deleted jobs and nothing else. `ReconcileSummaries` and `DeleteEvals` emit nothing.
- **`ronin-server::worker`:**
  - `WorkerStatus { id: String, state: WorkerState, started: jiff::Timestamp }`.
  - `pub fn leader_paused(num_schedulers: usize) -> usize` returns `num_schedulers * 3 / 4`.
  - `WorkerPool::set_leading(&self, leading: bool)` (Q123). Workers started while their slot is paused are listed `Paused` at once.
  - `WorkerPool::reconfigure` is a no-op for an unchanged count and name set, and otherwise replaces every worker (Q122).
  - `WorkerPool::config(&self) -> (usize, Vec<String>)`.
- **`ronin-http`:**
  - `pub trait Schedulers: Send + Sync + Debug` with:
    - `fn workers(&self) -> BoxFuture<'_, Vec<SchedulerWorker>>`;
    - `fn config(&self) -> BoxFuture<'_, SchedulerSettings>` (both async since Task 101, Q122);
    - `fn configure(&self, s: SchedulerSettings) -> BoxFuture<'_, SchedulerSettings>`.
  - `pub struct SchedulerWorker { pub id: String, pub enabled_schedulers: Vec<String>, pub started: jiff::Timestamp, pub status: &'static str, pub workload_status: &'static str }`.
  - `pub struct SchedulerSettings { pub num_schedulers: usize, pub enabled_schedulers: Vec<String> }`.
  - `pub struct NoSchedulers`: no workers, `{0, []}`, and `configure` changes nothing.
  - `Api.schedulers: Arc<dyn Schedulers>`. The dev agent implements it over its `WorkerPool`, held as `Arc<tokio::sync::Mutex<WorkerPool>>`.
  - New modules `system.rs` (gc, reconcile) and `schedulers.rs`. The submission route goes in `reads.rs`, evaluation delete in `evals.rs`.
  - `pub const MAX_SOURCE_SIZE: usize = 1_000_000` and the warning text in `writes.rs`.
  - The error texts are constants beside their routes, verbatim from Observed.

### Task 97: Record the system routes

**Files:**
- Create `fixtures/api/scenarios/system.toml` (dev reference, client-free, every job in pool `empty`).
- Update `docs/protocol/schema/samples.toml` (`JobSubmission` for the submission bodies, `"-"` where the schema has no type), `docs/protocol/http-api.md` (a "System and housekeeping" section and the covered-routes row) and `fixtures/api/deviations.toml` (Q126's empty writes, Q128's filter text).

- [ ] **Step 1: write the scenario** in this order. Every step that waits uses `wait`, as `events.toml` does. Index headers are kept for every read.
  1. Schedulers: `POST` config `{2, [service, batch, system, sysbatch, _core]}`, then read the config and the list. Expected: one `Paused` worker and one `Started`/`WaitingToDequeue` (wait until so).
     - `POST` the same names reordered, and read the list (the same IDs).
     - `PUT` `{2, [service, _core]}`, and read the list (new IDs).
     - The refusals: no `_core`; `-1`; `1000`; `bogus`; `Service`; `{}`; `{"num_schedulers": 2}`; the camel-case keys; a string count; `not-json`; an empty body.
     - The 405s: `DELETE` config, `POST` list, `HEAD` list.
     - End with `{2, [service, batch, system, sysbatch, _core]}`.
  2. GC: create pool `empty`.
     - Register `gcj` (batch) and `svc` (service, `Update.MaxParallel` 1), and stop both. Wait until both are `dead` and `svc`'s deployment is `cancelled`. Capture the index.
     - `PUT /v1/system/gc`, and wait until `/v1/job/svc` is 404.
     - Read the jobs, evaluations and deployments lists with their index headers.
     - Read the event stream from the captured index, with topics `Job`, `Evaluation` and `Deployment`.
     - The 405s: `GET` gc, `GET` reconcile.
  3. Reconcile: register `rj` (batch, `Count` 2), and wait for its blocked evaluation. Read its summary and the job. `PUT` reconcile. Read the summary, the job and `/v1/jobs`.
  4. Submissions: register `sj` with a `Submission` (`Source`, `Format: "hcl2"`, `Variables`, `VariableFlags {"a": "1"}`). Then:
     - re-register it unchanged with another `Source`;
     - register it changed without a submission;
     - revert it to version 0;
     - stop it.

     Read versions 0–3. Then the errors: no `version`, `abc`, `-1`, `7`, job `nope`, `namespace=other`, and `PUT`. Purge it, and read version 0. Register `pv` changed nine times, and read its versions and the submissions of versions 0, 2 and 3. Register `ej` with an empty `Source` and `Format`, and read it.
  5. Evaluation delete, with the broker running: the four body errors, then by ID (500). Pause the broker (the scheduler configuration with `PauseEvalBroker: true`). Then:
     - delete `rj`'s blocked evaluation by ID;
     - delete it again;
     - delete a 4-character ID, the all-zero UUID, and a found ID with the all-zero UUID (then read that the found one is still there);
     - delete the filter `JobID == "pv"`, then a filter that matches nothing.

     Resume the broker.

  The oversized source (a 1 MB body) and a malformed filter are not recorded: Observed and Q128 carry them.
- [ ] **Step 2:** record twice with `fixtures/api/record.sh system` and diff the two recordings. Compare the recording with Observed, and correct Q122–Q128 where they differ.
- [ ] **Step 3:** map the samples, then run `./dev cargo xtask schema-check`. Write the docs and the deviations.
- [ ] **Step 4: commit** `feat(fixtures): system and housekeeping scenario`.

### Task 98: Versions and submissions

**Files:**
- Modify `crates/ronin-state/src/{table.rs,store.rs,state.rs,snapshot.rs}`, `crates/ronin-server/src/commit.rs`, and `crates/ronin-http/src/{writes.rs,reads.rs,lib.rs}` (the route).
- Test `crates/ronin-state/tests/`, `crates/ronin-server/tests/commit.rs` and `crates/ronin-http/tests/` (the job routes).

- [ ] **Step 1: write the tests:**
  - **State:**
    - `submissions_round_trip_a_snapshot`: a submission written, saved and restored is equal. Its record is type 29 with the keys in Q124's order.
    - `a_capture_without_submissions_restores`.
  - **Commit:**
    - `a_registration_stores_its_submission` (`Version` 0, `JobModifyIndex` = the write).
    - `a_new_version_carries_the_submission_forward`: a changed registration and a stop each give the next version the same source.
    - `an_unchanged_registration_keeps_the_stored_submission`: one sending source `Y` leaves `X`.
    - `a_revert_copies_the_reverted_version`: `A`, `B`, revert to 0 gives `A`.
    - `a_purge_deletes_every_submission`, and `a_purged_job_registered_again_has_no_old_source`.
    - `only_six_versions_are_kept`: nine changed registrations leave versions 3–8 and their submissions only.
    - `a_revert_to_a_pruned_version_is_refused`.
  - **Routes:**
    - `the_submission_reads_as_recorded`: the body keys and `X-Nomad-Index` = `JobModifyIndex`.
    - `a_missing_submission_is_404_at_index_0`, and `a_bad_version_is_400` (none, `abc`, `-1`).
    - `an_oversized_source_is_discarded_with_a_warning`: 1,000,001 bytes registers with no submission and the exact `Warnings`; 1,000,000 bytes is stored.

  Run → FAIL.
- [ ] **Step 2: implement** (Q124, Q125). Run → PASS, gates and mutants on the changed functions.
- [ ] **Step 3: commit** `feat: job submissions and six tracked versions`.

### Task 99: Forced GC and reconcile

**Files:**
- Create `crates/ronin-http/src/system.rs`.
- Modify `crates/ronin-server/src/{gc.rs,commit.rs,events.rs,summary.rs}` and `crates/ronin-state/src/store.rs` (`touch_table`).
- Test `crates/ronin-server/tests/{gc.rs,commit.rs,events.rs}` and `crates/ronin-http/tests/` (a new `system.rs`).

- [ ] **Step 1: write the tests:**
  - `gc_parts_follow_the_recorded_order`: a plan with an evaluation, an allocation, a job, a deployment and a node gives four plans in Q126's order; an empty plan gives none.
  - `a_collected_job_is_one_batch_deregistered_event`: the frame of the jobs part has one `Job` event, `JobBatchDeregistered`, `Deleted: true`, with the job as it was. The evaluations and deployments parts have no frame.
  - `a_job_registered_again_survives_the_split_gc`: a job registered again between the plan and its part's write stays, and so do its new evaluations.
  - `reconcile_rewrites_every_summary`: `ModifyIndex` = the write, `Children: null` for a plain job, counts for a periodic parent, `Queued` kept, and the job not written.
  - `reconcile_without_jobs_moves_the_summary_index`.
  - Routes: `gc_answers_an_empty_200` (no `Content-Type`, no index headers; then the job is gone once the outbox has run), `gc_without_a_leader_is_500`, `reconcile_answers_an_empty_200`, and the 405s.

  Run → FAIL.
- [ ] **Step 2: implement** (Q126, Q127). Run → PASS, gates and mutants.
- [ ] **Step 3: commit** `feat: forced GC and summary reconcile routes`.

### Task 100: Evaluation delete

**Files:**
- Modify `crates/ronin-http/src/evals.rs`, `crates/ronin-server/src/{commit.rs,leader.rs,broker.rs,blocked.rs}`.
- Test `crates/ronin-http/tests/` (the evaluation routes), `crates/ronin-server/tests/{commit.rs,leader.rs}`.

- [ ] **Step 1: write the tests:**
  - `delete_checks_in_the_recorded_order`: an empty body, bad JSON, `{}` and both fields each give their 400 while the broker runs. A valid body with the broker running is the 500.
  - `delete_by_id_is_all_or_nothing`: a found ID plus the all-zero UUID is 500 `eval not found`, and both stay. A 4-character ID is the 500 UUID text.
  - `delete_by_filter_counts_and_ignores_paging`: `per_page=1` still deletes all 4. No match gives `{"Count":0,"Index":0}` with `X-Nomad-Index: 0`.
  - `a_delete_answers_only_the_index_header`.
  - `a_deleted_blocked_eval_is_not_released`: a blocked evaluation deleted while the broker is paused is not delivered after resume or after a capacity change, and a deleted ready evaluation is not delivered either.

  Run → FAIL.
- [ ] **Step 2: implement** (Q128). Run → PASS, gates and mutants.
- [ ] **Step 3: commit** `feat: evaluation delete`.

### Task 101: Scheduler worker routes

**Files:**
- Create `crates/ronin-http/src/schedulers.rs`.
- Modify `crates/ronin-http/src/lib.rs` (`Api.schedulers`, the trait, `NoSchedulers`; every `Api { .. }` in tests gets it through `common::api`), `crates/ronin-server/src/worker.rs`, and `crates/ronin/src/agent.rs`.
- Test `crates/ronin-server/tests/worker.rs` and `crates/ronin-http/tests/` (a new `schedulers.rs`).

- [ ] **Step 1: write the tests:**
  - **The pool:**
    - `a_leading_pool_pauses_three_quarters`: for n in 0..=10, `leader_paused(n)` is `[0, 0, 1, 2, 3, 3, 4, 5, 6, 6, 7][n]`, and the paused ones are the oldest.
    - `an_unchanged_reconfigure_keeps_the_workers`: the same count with the names reordered gives the same IDs and `started`, and the stored order stays.
    - `a_changed_reconfigure_replaces_every_worker`: the same count with other names gives all new IDs.
    - `a_reconfigure_waits_for_the_evaluation_in_hand`: a worker holding an evaluation completes it, and the evaluation is acked, not lost.
  - **The routes:**
    - `the_worker_list_as_recorded`: the keys, the `started` format, `Paused`/`Paused` and `Started`/`WaitingToDequeue`, and `server_id` = `<node>.<region>`.
    - `the_config_reads_and_writes_as_recorded`.
    - `config_refusals_are_invalid_request`: every refusal from Observed, with its exact text.
    - `a_count_above_the_cpus_is_refused`, and the 405s.

  Run → FAIL.
- [ ] **Step 2: implement** (Q122, Q123). The dev agent's pool leads. Run → PASS, gates and mutants.
- [ ] **Step 3: commit** `feat: scheduler worker routes`.

### Task 102: Replay and close

**Files:**
- Modify `devenv/scripts/compat-api.sh` (`system` joins the defaults, 11 scenarios) and Q122–Q128 in this plan.

- [ ] **Step 1:** run `./dev compat-api system`. Expected: 0 violations. For each one left, decide whether ronin is wrong (fix it here) or the difference is a deviation (rule it in its Q and in `fixtures/api/deviations.toml`).
- [ ] **Step 2:** run all gates and schema-check, then the coverage baseline, then mutants on the changed lines with `CARGO_TARGET_DIR` unset, then `./dev compat-api` (11 scenarios) and `devenv/scripts/snapshot-roundtrip.sh` (record 29 included).
- [ ] **Step 3: commit** `test: the system scenario replays against the dev agent`.

### H20 Review Focus

- **A job registered again while a forced GC is in flight:** splitting the collection into several writes must not delete a job that came back, nor leave it without evaluations (Task 99, `a_job_registered_again_survives_the_split_gc`).
- **Deleting evaluations the leader still holds:** a deleted blocked or ready evaluation is never delivered after the broker resumes (Task 100, `a_deleted_blocked_eval_is_not_released`).
- **Reconfiguring the workers mid-evaluation:** replacing every worker must not drop or double-process the evaluation in hand (Task 101, `a_reconfigure_waits_for_the_evaluation_in_hand`).
- **Reverting to a version that pruning removed:** it is refused, not reverted to a half-present job (Task 98, `a_revert_to_a_pruned_version_is_refused`).
- **A job purged and registered again under the same ID:** the old sources do not reappear (Task 98, `a_purged_job_registered_again_has_no_old_source`).

## H21: Recording the backlog

H6–H20 left questions open: rules marked provisional because nothing showed them, and recordings that waited for the reference. This milestone settles them. On 2026-12-19 they were observed black-box (CR-2) with `curl` and the event stream against the `nomad-reference` compose service (`-dev`, with its client). Jobs were registered in an empty pool, as `events.toml` and `system.toml` do, unless a placement was the point. Tasks 103 and 104 turn the observations into recordings, and the recording wins where it differs.

The user chose H21 on 2026-12-19.

**What ronin has today:**
- The recorder (`xtask/src/fixtures.rs`, `HttpTransport`) collects a response's headers into a `BTreeMap<String, String>`, so the last of a repeated header wins. `variables.json` therefore shows `vary: Origin` where the reference sent `Vary: Accept-Encoding` and `Vary: Origin`, and Q121 read that as "in place of".
- Job and evaluation single reads answer the object's own `ModifyIndex` (Task 102). Deployment, summary, allocation and node single reads answer their table's index (Q128, "Unverified").
- Boolean query parameters deserialize as serde's `bool`: only `true` and `false` (Q11).
- A filter naming a field the item does not have is "no value" (Q33), except in the variables routes, which already answer go-bexpr's 400 (`variables.rs`).
- A job without `Name` keeps an empty name (Q6).
- Dispatch payloads are stored snappy-encoded, and every read shows the stored bytes (Q120).
- A scale to a group's current count writes nothing but its evaluation (Task 102, Q124).
- A delete of evaluations by ID refreshes the status of each affected job, but not a dispatched or periodic child's parent (H20 final review, deferred).

### H21 Observed

Probed 2026-12-19 against `hashicorp/nomad:2.0.7` (`-dev`), unplaceable jobs in pool `empty`:

- **Repeated headers:** every `/v1/var/...` and `/v1/vars` answer, success or error, `GET`, `PUT` and `DELETE` alike, carries two `Vary` lines, `Accept-Encoding` and then `Origin`. Writes and errors compress under `Accept-Encoding: gzip` (`PUT` 200, `DELETE` 204, a 400 for a bad body, a 409 for `cas`). A path ending in `/` is a variable of its own: `PUT /v1/var/a/b/` is 200 and the list shows `a/b/` next to `a/d`, and `GET /v1/var/a/d/` is 404.
- **Single reads:** each answers at the object's own `ModifyIndex`, not the table's:
  - a deployment read 64 while the deployments table was at 68;
  - a job summary 65, jobs at 69;
  - an allocation 73, allocations at 77;
  - the node 10, nodes at 77.
- **Boolean query parameters:** `diffs` and `meta` take what Go's `strconv.ParseBool` takes: `1`, `t`, `T`, `TRUE`, `true` and `True` are true, `0`, `f`, `F`, `FALSE`, `false` and `False` are false, and an empty value is false. Anything else is 500 `Failed to parse value of "diffs" (yes) as a bool: strconv.ParseBool: parsing "yes": invalid syntax` (`meta` the same with its name). `all` on `/v1/job/:id/allocations` answered 200 for `1`, `t`, `TRUE` and `yes`.
- **Filters:** a filter naming an unknown field is 400 `failed to read result page: error finding value in datum: /<Field> at part 0: couldn't find key: struct field with name "<Field>"`, `<Field>` the name as written (probed with `Status` misspelled on `/v1/jobs` and `JobID` misspelled on `/v1/evaluations`).
- **Job name:** a job registered without `Name` reads back with `Name` equal to its `ID`.
- **Payloads:** a dispatch with `Payload` `aGVsbG8=` (`hello`) stores `BRBoZWxsbw==` as the event stream shows it, which is ronin's one-literal snappy block. `GET /v1/job/:child` shows `aGVsbG8=`, the decompressed bytes. A dispatch without a payload, with `""` or with `null` streams `AA==` and reads `null`.
- **Unchanged registration:** a service job registered at 12 turned `running` at 15 (its default `Update` gives it a deployment). Registered again unchanged, it answered `{"EvalCreateIndex": 21, "Index": 21, "JobModifyIndex": 15}`. The answer's `JobModifyIndex` is the job's `ModifyIndex`, not its `JobModifyIndex` 12. The job and its version 0 kept `ModifyIndex` 15 and `JobModifyIndex` 12.
- **Scale:**
  - A batch job at version 0 (49) scaled to its current count 1 answered `{"EvalCreateIndex": 56, "Index": 57, "JobModifyIndex": 55}` and wrote version 1 at 55. A same-count scale is a write, with three ranks: the job, then its evaluation, then the answer's `Index`.
  - A scale of a job with an active deployment is 400 `job scaling blocked due to active deployment`.
- **Job status (Q119's probes):**
  - A service job with `Update.MaxParallel` 0 (no deployment) that cannot be placed stays `pending` with its blocked evaluation.
  - A job whose deployment is paused stays `running`.
  - A stopped job keeps `running` while its `job-deregister` evaluation is pending (broker paused), and is `dead` once the broker resumes.
  - Meanwhile `DELETE /v1/namespace/ns2` is 500 `1 error occurred:\n\t* namespace "ns2" has non-terminal jobs in regions: [global]\n\n`, and `DELETE /v1/node/pool/p2` is 500 with `node pool "p2" has non-terminal jobs in regions: [global]` in the same frame.
  - A deployment failed by hand (`PUT /v1/deployment/fail/:id`) gets `ModifyTime` stamped and `StatusDescription` `Deployment marked as failed`. Its watcher evaluation is `complete`, with `CreateTime` and `ModifyTime` set and no `JobModifyIndex`. The job's blocked evaluation is `canceled`, and the job turns `dead` in a later write.
- **Deregister evaluations:** the purge of a batch job, and the stop of a system and of a sysbatch job, each write a `job-deregister` evaluation of type `service`.
- **Evaluation delete by ID:** with the broker paused, deleting a pending dispatched child's only evaluation:
  - turned the child `dead` at the delete's index 125;
  - moved the parent's summary from `Children {Pending: 1}` to `{Dead: 1}` at 125;
  - left the parent at `running` and its `ModifyIndex`;
  - sent no event: the stream has no frame at 125.

### Not in H21

- For the client milestone: `/v1/nodes` and a pool's nodes now filter over the stored `Node`, which serializes `SecretID`. Once clients register with secrets, a filter on `SecretID` becomes a guessing oracle (`SecretID == "ab"` answers whether any node matches), and it must be blocked before then.
- The event buffer's start for an index between two frames (`Buffer::start`, H18): no request provokes it reliably.
- Replays that need a client: the allocation and node index steps are recorded in `backlog-client`, which is no compat-api default.

### H21 Open Questions

- **Q129 (repeated headers, ronin's recorder):** the recorder keeps a repeated response header as one value, its lines joined with `", "` in the order received, as an HTTP client may combine them. The replay compares ronin's answers the same way. Recordings made before H21 keep their values until re-recorded. Task 103 re-records `variables` and `events`. Revises Q121's `Vary: Origin` "in place of" to "after `Accept-Encoding`".
- **Q130 (single reads, recorded):**
  - `GET /v1/deployment/:id`, `/v1/job/:id/summary`, `/v1/allocation/:id` and `/v1/node/:id` answer at the object's own `ModifyIndex`, as job and evaluation reads do (Task 102). A 404 answers at the table's index.
  - Blocking reads of them wait for the object itself (`blocking::answers_after`).
  - Provisional: the deployment's `/allocations` and the node's `/allocations` lists keep the table's index (lists, like `/v1/jobs`).
  - Recorded by Task 104 (`backlog` `da-deployment-read`, `da-summary`; `backlog-client` `pa-allocation`, `node`). Also recorded: `GET /v1/job/:id/deployment`, the job's latest deployment, answers at the deployments table's index, not the deployment's own (`backlog` `da-deployment`: the table's index after `db`'s deployment), so it stays as it is.
- **Q131 (boolean query parameters, recorded for `diffs` and `meta`; revises Q11):**
  - Every boolean query parameter parses as Go's `strconv.ParseBool` (the table in Observed), with an empty value false.
  - Any other value is 500 `Failed to parse value of "<name>" (<value>) as a bool: strconv.ParseBool: parsing "<value>": invalid syntax`.
  - Provisional: the same for the other boolean parameters (`resources`, `os`, `related` and the rest; `stale` is a presence flag and stays one).
  - Provisional (Task 105, unrecorded): `diffs` and `meta` are parsed wherever the shared `ReadQuery` takes them, also on routes that do not use them (`/v1/job/:id/summary?meta=yes` is this 500). The reference ignores the parameters a route does not read (`pa-all-*`), so this may differ.
  - `all` on `/v1/job/:id/allocations` is not parsed as a bool (`backlog-client` `pa-all-*`): `true`, `1`, `yes`, `T`, `x`, `0`, `false` and the empty value all answer 200 with the same list. What `all` adds (the allocations of an earlier job of the same ID, per the public jobs API docs) could not be produced: a purge removes the job's allocations at once (`allocations-after-purge`). ronin takes any value of `all` without error and ignores it (provisional, until a recording shows a difference).
- **Q132 (filters naming an unknown field, recorded for jobs and evaluations; revises Q33):** a filter whose selector names a field the item has no key for is 400 `failed to read result page: error finding value in datum: /<Field> at part 0: couldn't find key: struct field with name "<Field>"`, before any item is answered. `<Field>` is the selector's first part. Provisional: the same for every filtered list. Only a selector's first part is checked: nested parts are not (`Meta.zz is empty` is true), so an unknown nested key has no value (provisional, unrecorded). A known key that an item leaves out (an `omitempty` key) has no value either, so `DeploymentID == ""` is false for an evaluation without a deployment (provisional, unrecorded).
  - Recorded by Task 104 (`backlog` `filter-jobs-unknown`, `filter-evaluations-unknown`). The filter runs over the whole object, not the list's stub: on `/v1/allocations`, `JobVersion`, a key of the stub the list answers but not of the allocation (which has `Job.Version`), is the same 400 (`backlog-client` `allocations-filter-stub-key`). The known keys are the full type's.
- **Q133 (job name and payloads, recorded; settles Q6 and Q120's payload):**
  - Registration and `job plan` fill an empty `Name` with the job's `ID`.
  - The stored payload stays snappy-encoded, and the event stream shows it so.
  - `GET /v1/job/:id` shows the decoded bytes, and `null` for an empty payload (`backlog` `child-hello`, `child-none`).
  - Corrected by Task 104: `GET /v1/job/:id/versions` shows the stored bytes, snappy-encoded as the stream shows them (`child-hello-versions`: `BRBoZWxsbw==`).
  - A dispatch with `Payload` `""` or `null` is a dispatch without one.
- **Q134 (writes, recorded):**
  - An unchanged registration answers `JobModifyIndex` with the stored job's `ModifyIndex`, and rewrites neither the job nor its version. This revises Q124's provisional half, and corrects Task 102's "the stored `JobModifyIndex`".
    - Provisional (Task 106): when the registration's own write moves the job's status (a `dead` job's new evaluation makes it `pending`), the answer names that write's index, the job's `ModifyIndex` after it. The recordings cannot tell before from after.
    - The scale answer carries `KnownLeader: true`, unlike register's `false` (`scale-same`, `scale-two`).
  - A scale writes a new version even when the count is unchanged, revising Task 102.
    - The answer has three ranks: `JobModifyIndex` (the job), `EvalCreateIndex` (its evaluation), and `Index` after both.
    - ronin may take the last index with a write of its own: scaling events are still not stored (Q42).
    - A scale that changes the count answers the same way (recorded by Task 104: `backlog` `scale-two`).
  - A scale of a job with an active deployment is 400 `job scaling blocked due to active deployment` (`ERR_SCALE_DEPLOYMENT`, now recorded).
  - Revises Q124's "naming that `JobModifyIndex`" (Task 106): an unchanged registration's evaluation names no `JobModifyIndex`; it is 0 and omitted from the JSON (recorded `backlog` `ur-again-done`). Its blocked follow-ups inherit the 0 (provisional).
  - A scale to the same count of a job with placed allocations (provisional, unrecorded): each scale writes a new version, so a service job with `Update` and live allocations gets a new deployment and updates of every allocation each time.
  - Q126's `job-deregister` type `service` holds for a batch purge and for system and sysbatch stops (now recorded).
  - Q119's rules hold as probed, including the namespace and pool refusals while a stop's evaluation is pending. Task 104 compares ronin's texts with them.
    - Refined by Task 104: a stop keeps the job's status, whatever it is, while the stop's evaluation is pending. `nj`, registered and stopped with the broker paused, keeps `pending` with `Stop: true` (`backlog` `nj-stopped`), and is `dead` once the broker resumes (`nj-dead`).
    - A deployment failed by hand: the job turns `dead` in the write that completes the watcher's evaluation and cancels the blocked one (`fd-evaluations`, `fd-dead`).
  - A delete of evaluations by ID:
    - refreshes the summary of every affected job's parent (a dispatched or periodic child's), at the delete's index;
    - leaves the parent's status and `ModifyIndex` as they are;
    - sends no event, not even for the job status it changes (Q128's "unverified" line, now recorded).
    - Recorded by Task 104: `Children` `{Pending: 5}` became `{Pending: 4, Dead: 1}` at the delete's index (`backlog` `pj-summary-before-delete`, `pj-summary-after-delete`, `delete-events`).
- **Q135 (variables, recorded; revises Q121):**
  - Every variables answer carries `Vary: Accept-Encoding` and then `Vary: Origin`, errors included, and compresses like any other answer.
  - Corrected by Task 107: the 307 for a path with `//` is the exception, with `Vary: Accept-Encoding` only (recorded `variables` `path-double-slash`). The earlier "redirects included" was wrong.
  - A path ending in `/` is its own variable: no redirect, no trimming.
  - The 405 for a method a variables route does not take carries both `Vary` lines (recorded by Task 114: `list-delete`, `DELETE /v1/vars`). ronin's 405 replacement keeps the `Vary` lines of the route's own layers; before Task 114 it dropped `Origin`.
  - No 413 (Task 114): the reference reads a write body of any size and answers the item size refusal, 400 `RPC Error:: 400,variables are limited to 64KiB in total size` at index 0 (recorded `over-one-mib`, 1 MiB + 1 byte; up to 256 MiB observed with `curl`). ronin keeps its 1 MiB read limit (`MAX_BODY`) and answers that refusal for any body over it, before its other checks (a malformed body, `namespace=*`, a `cas` that is no number and the rest). Three answers come before it, in this order (Task 116, provisional): the `Path` extractor's rejection (a path that does not percent-decode), the `Query` extractor's rejection (a query string that does not deserialize into `VarWriteQuery`, for example `?cas=1&cas=2`), and the `//` redirect. The extractors run before the handler, so the query rejection wins over the redirect. Provisional: ronin's own limit. That the reference would read a larger body whose items are small, and answer it on its merits, is inferred from the recorded and observed bodies, not observed.
- **Q136 (job IDs containing `/`; Task 107):** a dispatched or periodic child's ID holds a `/` (`pj/dispatch-1797717531-8567fb69`), and the recorded requests send it unencoded (`backlog` `child-hello`, `child-hello-versions`). Before routing, `job_paths::encode_job_id` percent-encodes the `/` of the ID, so the one-segment routes match and their `Path` decodes it again.
  - The rule: the rest of the path after `/v1/job/` that ends in `/<sub-route>` (`evaluate`, `versions`, `summary`, `submission`, `evaluations`, `allocations`, `deployment`, `deployments`, `plan`, `revert`, `scale`, `stable`, `periodic/force`, `dispatch`, `dispatch/payload`) after a non-empty ID is that sub-route of the ID, whatever the method; any other rest is the ID as a whole, the job's own route. So `POST /v1/job/pj/dispatch` dispatches `pj` (recorded `dispatch-hello`), and `GET /v1/job/pj/dispatch-…/versions` lists the child's versions (recorded).
  - Provisional (unrecorded): `GET /v1/job/pj/dispatch` is the dispatch route's 405, not a read of a job `pj/dispatch`; a job whose own ID ends in a sub-route's name (`a/versions`) is reachable only percent-encoded; an encoded `%2F` stays part of the ID; `/v1/job/a/` and `/v1/job/a/bogus` read the jobs `a/` and `a/bogus` (404 `job not found` with the read headers, where they were axum's empty 404 before); a path with an empty segment (`//`) is left as it is.
- **Q137 (Task 107's replay of `backlog`; fix round 1 separates what is recorded from ronin's reading):**
  - Recorded (`backlog`) and observed (the 2.0.7 probes of 2026-12-20, `docs/protocol/http-api.md`, Backlog, "System jobs and their stops"):
    - a scale with a `Count` and neither `Message` nor `Error` is accepted (`scale-same`; Q42);
    - `fd`, whose deployment was failed by hand with no allocation placed: the watcher's evaluation has `Place` 0 and `QueuedAllocations` 0, no new blocked evaluation, the old one canceled, and `fd` `dead` at `<index:72>` in that write (`fd-evaluations`, `fd-dead`);
    - `sy` (system) `dead` at its stop's `<index:41>`, `sb` (sysbatch, never placed) `dead` at its stop's completion, `<index:44>` (`jobs`); `sy` was `running` before its stop (probe);
    - a stopped system job is `dead` at once even while its allocation still runs and its `job-deregister` evaluation is pending (probe);
    - the `job-deregister` evaluations of the stopped system and sysbatch jobs annotate the group with zeros and queue 0 (`sy-stop-done`, `sb-stop-done`), as the service scheduler does for a stopped job;
    - a service job's `Update` of `{"MaxParallel": 0}` keeps `Stagger` 0 (`mp0-read`), `{"MaxParallel": 1}` gets 30 s (`system` `svc-dead`).
  - ronin's reading (provisional), each fixed with a test:
    - a job that had a deployment, any deployment, has run: with no allocation and nothing waiting it is `dead` (`summary::status_of`). The alternative reading, that the failed deployment's terminal write recomputes the job's status (Q119's provisional recompute) and that only "nothing waits" matters there, fits `fd` too; ronin picked the deployment rule because it keeps `sb`, which never had one, `pending`;
    - a stopped system job (not sysbatch) is `dead` at once, live allocations or not. It follows that its namespace and node pool can be deleted while its allocations still run (`a_stopped_system_jobs_namespace_and_pool_can_be_deleted`); the deletes themselves were not probed;
    - the evaluation's type picks the scheduler only for a stopped or gone job: a `service` `job-deregister` evaluation of a stopped system job runs the service scheduler; for a live job its own type decides, so a system job stopped and registered again before its deregister evaluation runs gets the system scheduler (`a_service_deregister_of_a_live_system_job_runs_the_system_scheduler`; consistent with the probe's one allocation of version 2, which one node cannot tell apart);
    - a failed deployment of the job's version places no missing allocation for its groups (`reconcile::fill`). Recorded only with zero allocations; the fills of the same version after its allocations were collected, or after a forced `evaluate`, are unrecorded;
    - the failed-deployment no-fill reaches further than `fd` (provisional): a job whose reschedule attempts are exhausted gets no replacement until a new version is registered. Lost and migrated allocations are not affected, since they are slots, not `fill`;
    - the no-`Stagger` rule for `MaxParallel` 0 applies to system jobs too.
  - No deviation was added: every step replays against the client-free dev agent.

### H21 Interfaces

- **`xtask`:**
  - `HttpTransport::send` and `stream` collect headers with `join_repeated`.
  - `join_repeated(headers: &http::HeaderMap) -> BTreeMap<String, String>` joins a repeated name's values with `", "` in order.
- **`ronin-http`:**
  - `query::go_bool(name: &str, value: &str) -> Result<bool, ApiError>` gives Q131's parse and its 500. Every boolean query parameter goes through it, through a serde `deserialize_with` named `go_bool_param`.
  - `ApiError::BadFilterField` names Q132's text. `ronin_structs::filter::Filter::matches` reports an unknown first selector part as `FilterError::UnknownField(String)`.
  - `job_paths::{encoded_path, encode_job_id, SUB_ROUTES}` (Task 107, Q136): `router` maps every request through `encode_job_id` before any route matches.
- **`ronin-server`:**
  - `Write::Scale` writes the job version whatever the count.
  - `delete_evals` refreshes parents' summaries.
- **Scenarios:**
  - `fixtures/api/scenarios/backlog.toml`: client-free, a compat-api default after Task 107.
  - `fixtures/api/scenarios/backlog-client.toml`: placements on the dev client, recorded only.

### Task 103: Repeated headers, variables and events re-recorded

**Files:**
- Modify `xtask/src/fixtures.rs`: header collection in `HttpTransport`, and the replay's header comparison.
- Re-record `fixtures/api/recorded/variables.json` and `events.json`.
- Modify `fixtures/api/scenarios/events.toml`: H18's observed edge steps, and `Hash` volatile, which it already is.
- Modify `crates/ronin-http/src/variables.rs` or `conventions.rs`, whichever adds `Vary`.
- Update `docs/protocol/schema/samples.toml` for new samples.

- [ ] **Step 1: test** `repeated_headers_are_joined_in_order` in `xtask/src/fixtures.rs`. A `HeaderMap` with `vary: Accept-Encoding` and `vary: Origin` becomes `{"vary": "Accept-Encoding, Origin"}`, and one with a single value is unchanged. Run → FAIL.
- [ ] **Step 2: implement** `join_repeated`, and use it in `send` and `stream`. Run → PASS.
- [ ] **Step 3: events steps.** Add to `events.toml` the requests Q115 lists as observed:
  - `index=1` with `Accept-Encoding: gzip` on an error: `index=abc`, gzipped 400;
  - `HEAD` 405;
  - `index=99999999999999999999` (out of range);
  - `index=+1` (`" 1"`, invalid syntax).
- [ ] **Step 4: record** `variables` and `events` twice each with `fixtures/api/record.sh`, and diff the pairs. Map new samples, and run `./dev cargo xtask schema-check`.
- [ ] **Step 5: ronin.**
  - Test `variables_answer_both_vary_values` in `crates/ronin-http/tests/variables.rs`. A `PUT`, a `GET`, a `DELETE`, a 400 and a 409, each under `Accept-Encoding: gzip`, answer `vary` lines `["Accept-Encoding", "Origin"]` in that order and `content-encoding: gzip`.
  - Test `a_trailing_slash_is_its_own_variable`: `PUT /v1/var/a/b/` is 200, and the list holds `a/b/`.
  - Run → FAIL where ronin differs, then fix.
  - Run `./dev compat-api variables events` → 0 violations.
- [ ] **Step 6:** write Q129 and Q135 into `docs/protocol/http-api.md`, then run the gates, coverage and mutants. **Commit** `feat(fixtures): repeated headers kept; variables and events re-recorded`.

### Task 104: Record the backlog

**Files:**
- Create `fixtures/api/scenarios/backlog.toml` (dev reference, client-free, every job in pool `empty`).
- Create `fixtures/api/scenarios/backlog-client.toml` (dev reference, pool `default`, placements on the client).
- Their recordings.
- `docs/protocol/schema/samples.toml`.
- `docs/protocol/http-api.md`: a "Backlog" section with the Observed facts and the covered-routes rows.
- `fixtures/api/deviations.toml` where ronin cannot match.

- [ ] **Step 1: write `backlog.toml`** in this order. Steps that wait use `wait`. Index headers are kept for every read.
  1. Booleans: register batch `dv`, then register it changed. Read `/v1/job/dv/versions` with `diffs` = `true`, `1`, `T`, `True`, `0`, `F`, `false`, the empty value, `yes` and `x`. Read `/v1/jobs` with `meta` = `1` and `yes`.
  2. Filters: `/v1/jobs?filter=Bogus == "pending"`, `/v1/evaluations?filter=Nope == "x"`, and one filter that matches (`ID == "dv"`).
  3. Name: register `noname` without `Name`, and read it.
  4. Payloads: register parameterized `pj`. Capture the jobs index. Dispatch with `aGVsbG8=`, with `{}`, with `""` and with `null`, and read each child. Read the event stream from the captured index, topic `Job`.
  5. Unchanged registration: register service `ur`, unplaceable with the default `Update`, and wait until it is `running`. Register it again unchanged, then read it and its versions.
  6. Scale: register batch `sc` and wait for its blocked evaluation. Scale `g` to 1, the same count, and read the job and its versions. Then scale to 2. Scale `ur`, whose deployment is active: expect 400.
  7. Deregister types: register `bj` (batch), `sy` (system) and `sb` (sysbatch). Purge `bj`, stop `sy` and `sb`, then read `/v1/evaluations?filter=TriggeredBy == "job-deregister"`.
  8. Status probes: register service `mp0` with `Update.MaxParallel` 0, then read it once its blocked evaluation is there. Register service `pd`, pause its deployment, and read the job and the deployment.
  9. With the broker paused:
     - create namespace `ns2` and pool `p2`;
     - register `nj` there, then stop it;
     - read it;
     - delete `ns2`, then `p2` (expect two 500s);
     - dispatch a child of `pj`;
     - capture the index;
     - delete the child's evaluation by ID;
     - read the child, `pj`, `pj`'s summary, and the event stream from the captured index.

     Resume the broker, and read `nj` once it is `dead`.
  10. Single reads: register `da` and then `db`, both service, unplaceable. Read `da`'s deployment and summary, and `/v1/deployments` and `/v1/jobs` with their index headers.
  11. Fail by hand: register service `fd`, fail its deployment, then read the deployment, `fd`'s evaluations and `fd` once it is `dead`.
- [ ] **Step 2: write `backlog-client.toml`**, with `profile` the dev reference default:
  - register services `pa` and then `pb` in pool `default`, and wait until both allocations run;
  - read `pa`'s allocation, `/v1/allocations`, the node and `/v1/nodes`, with their index headers;
  - register `pa` changed (a second version), and wait for its new allocation;
  - read `/v1/job/pa/allocations` with `all` = `true`, `1`, `yes`, `false` and empty.
- [ ] **Step 3:** record each twice with `fixtures/api/record.sh` and diff the pairs. Compare with Observed, and correct Q129–Q135 where they differ. Write the `all` rule into Q131 from step 2's recording.
- [ ] **Step 4:** map the samples, run `./dev cargo xtask schema-check`, and write the docs. **Commit** `feat(fixtures): backlog scenarios`.

### Task 105: Reads

**Files:**
- `crates/ronin-http/src/` (`deployments.rs`, `reads.rs`, `allocs.rs`, `nodes.rs`, `listing.rs`, `lib.rs` for `ApiError`, a new `query.rs` if none fits).
- `crates/ronin-structs/src/filter.rs`.
- Tests in `crates/ronin-http/tests/` beside each route's tests.

- [ ] **Step 1: tests (RED):**
  - `single_reads_answer_the_objects_index`, one per route. Write a second object of the same table, then read the first, expecting its `ModifyIndex`. A 404 answers the table's index.
  - `boolean_parameters_parse_as_go_does`. For `diffs`: `1`, `T`, `True` are true; `0`, `F` and empty are false; `yes` is 500 with Q131's exact text. The same for `meta`.
  - `an_unknown_filter_field_is_a_400`, on `/v1/jobs` and `/v1/evaluations`, with Q132's exact text.
  - `an_optional_field_left_out_is_no_error`: a field the item type has but one item leaves out (an `omitempty` key) is no 400; the filter treats it as no value there.
  - In `single_reads_answer_the_objects_index`, a blocking case per route: `index` set to the object's index waits until that object changes, and a write to another object of the table does not wake it.
  - `a_payload_reads_decoded`: a child dispatched with `aGVsbG8=` reads `aGVsbG8=` and streams `BRBoZWxsbw==`, and one without a payload reads `null`.
- [ ] **Step 2: implement** per Q130–Q133 and the Interfaces. Run → PASS.
- [ ] **Step 3:** the gates, coverage and mutants. **Commit** `fix: single reads, boolean parameters, filter fields and payload reads as recorded`.

### Task 106: Writes

**Files:**
- `crates/ronin-jobspec/src/canonical.rs` (Name).
- `crates/ronin-server/src/commit.rs` (scale, delete_evals).
- `crates/ronin-http/src/writes.rs` and `job_routes.rs` (answers).
- Tests beside them.

- [ ] **Step 1: tests (RED):**
  - `a_missing_name_takes_the_id`: canonicalize and register.
  - `an_unchanged_registration_answers_the_jobs_modify_index`: a job whose `ModifyIndex` differs from its `JobModifyIndex` (its status moved).
  - `a_same_count_scale_writes_a_version`. Version 1 is written, and the answer has `JobModifyIndex` < `EvalCreateIndex` < `Index`. A second same-count scale with `EnforceIndex` set to the first answer's `JobModifyIndex` is accepted. Replace Task 102's `a_same_count_scale_answers_the_stored_job_modify_index` with it.
  - `a_delete_by_id_refreshes_the_parent_summary`. A dispatched child's evaluation is deleted. The child is `dead`, and the parent's summary `Children` moves from `Pending` to `Dead` at the delete's index. The parent's status and `ModifyIndex` are unchanged, and no event is sent for the write. A second case does the same for a periodic child: the periodic parent's summary refreshes, and its next launch is still scheduled.
- [ ] **Step 2: implement** per Q133–Q134. Then compare the namespace and pool refusal texts with Task 104's recording, and fix them where they differ. Run → PASS.
- [ ] **Step 3:** the gates, coverage and mutants. **Commit** `fix: names, scale, unchanged registrations and eval deletes as recorded`.

### Task 107: Replay and close

**Files:**
- `devenv/scripts/compat-api.sh` (`backlog` as the 12th default).
- The plan: the H21 row, Q6, Q11, Q33, Q42, Q119–Q121, Q124, Q126 and Q128 marked settled or revised, pointing at Q129–Q135.
- `docs/protocol/http-api.md`.

- [x] **Step 1:** run `./dev compat-api backlog`, and fix every violation in ronin. Add a deviation only for what ronin cannot do without a client. Then run all 12 defaults → 0 violations, five times for `backlog`. (Q136, Q137; no deviation.)
- [x] **Step 2:** update the earlier Q-entries as listed. Every rule that H21's recordings settle loses "provisional".
- [x] **Step 3:** the full suite, the gates, coverage and mutants. **Commit** `test: the backlog scenario replays against the dev agent`.

### H21 Review Focus

- **A blocking read of a deployment, summary, allocation or node:** answering at the object's index must not make a client blocked on the table's index spin or miss a change (Task 105, `single_reads_answer_the_objects_index` with a blocking case: `index` = the object's index waits until that object changes).
- **A boolean parameter that old clients send as `true`:** the Go parse must keep `true`/`false` working on every route that had them (Task 105, `boolean_parameters_parse_as_go_does` over every converted route).
- **A filter over a list whose items lack an optional key:** an unknown-field 400 must not fire for a field the item type has but one item leaves out (Task 105, `an_optional_field_left_out_is_no_error`).
- **Scaling twice to the same count with `EnforceIndex`:** the second must accept the first's answered `JobModifyIndex` (Task 106, in `a_same_count_scale_writes_a_version`).
- **Deleting the evaluation of a periodic child:** the periodic parent's summary refreshes too, and its launches go on (Task 106, `a_delete_by_id_refreshes_the_parent_summary` with a periodic case).

## H22: Search

The routes and their bodies come from the public API docs (https://developer.hashicorp.com/nomad/api-docs/search). The defaults of the server's `search` block come from the configuration docs (https://developer.hashicorp.com/nomad/docs/configuration/search): `fuzzy_enabled` true, `limit_query` 20, `limit_results` 100, `min_term_length` 2. Everything else was observed black-box (CR-2) on 2026-12-20 with `curl` against the `nomad-reference` compose service (`-dev`, with its client). Task 108 turns the observations into a recording. Where the recording differs, it wins.

The user chose H22 on 2026-12-20.

**What ronin has today:** no search route. `/v1/search` and `/v1/search/fuzzy` answer 404. The state has every table that the search contexts name except plugins, volumes, scaling policies and host volumes, which ronin does not store.

### H22 Observed

Task 108 recorded `fixtures/api/scenarios/search.toml` on 2026-12-20, and `docs/protocol/http-api.md` ("Search") cites its steps. The recording corrects two items below: the fuzzy order (a match at the start comes before a shorter ID: `fuzzy-ab`), and the "unexplained" answers under `all`, which a 20-object scan explains (`prefix-x-all-late`, `prefix-t-all-late`). Q138–Q141 follow the recording.

Probed 2026-12-20 against `hashicorp/nomad:2.0.7` (`-dev`), with jobs in pool `empty` unless a placement was needed.

**Routes:**
- `PUT` and `POST /v1/search` and `/v1/search/fuzzy` are the routes.
- `GET` is 405 `Invalid method`.
- An empty body is 400 `Request body is empty`, and a broken body is 400 with Go's decode text (`unexpected EOF`).
- The answers carry `Content-Type: application/json`, `Vary: Accept-Encoding`, `X-Nomad-Index`, `X-Nomad-Knownleader: true`, `X-Nomad-Lastcontact: 0` and `X-Nomad-Protocol`.
- The body is `{"Index", "KnownLeader": true, "LastContact": 0, "Matches", "NextToken": "", "Truncations"}`.

**Contexts:**
- `Context` must be one of `allocs jobs nodes node_pools evals deployment plugins volumes scaling_policy vars namespaces host_volumes`, or `all`.
- Anything else, the empty or missing `Context` included, is 500: `context must be one of [allocs jobs nodes node_pools evals deployment plugins volumes scaling_policy vars namespaces host_volumes] or 'all' for all contexts; got "<ctx>"`. `variables` is refused the same way, because the context is `vars`.
- `Index` is the searched table's index. Seen: jobs 17, namespaces 21, node pools 10, evals 19. For `all`, it is the highest of them.

**Prefix search (`{"Prefix", "Context"}`):**
- `Matches` maps a context to its matching IDs, sorted, or to `null` when none match. `Truncations` maps each context to a boolean.
- With a single context, both maps hold that context only, for example `{"jobs": ["alpha", "alpine"]}` and `{"jobs": false}`.
- With `all`, both maps hold all twelve contexts.
- An empty prefix matches everything: every job, namespace, pool, evaluation, deployment and variable.
- IDs per context:
  - jobs, namespaces, node pools: their name or ID;
  - evals, allocs, nodes, deployment: the UUID;
  - vars: the path, for example `app/db`.
- At most 20 IDs per context. Prefix `t` over 25 jobs `t01`–`t25` answered `t01`–`t20` with `"jobs": true`.
- Namespaces:
  - `?namespace=` or a body `Namespace` selects one namespace (`apps` gave `alpaca` only);
  - `?namespace=*` searches all of them;
  - an unknown namespace gives `null`;
  - without either, the namespace is `default`.
- UUID contexts (nodes, allocs, evals, deployment):
  - A prefix that is a run of hex digits and dashes matches by string prefix, whatever its length: `1`, `105`, `10518e84-`, `10518e84-c3` and `dd00` all matched.
  - A prefix with a non-hex character gives `null` (`z`, `1051G`).
  - The two-character non-hex prefix `zz` dropped the UUID contexts from both maps altogether. Under `all`, `zz` left only the eight non-UUID contexts.
- Two answers looked unexplained: prefix `1` under `all` answered `"jobs": null` with `"jobs": true`, and two evals with `"evals": true`. **Corrected by the recording:** under `all`, a context looks at its first 20 objects only and is truncated when it holds more (Q139).

**Fuzzy search (`{"Text", "Context"}`):**
- `Text` shorter than 2 characters is 500 `fuzzy search query must be at least 2 characters, got 1`.
- Matching:
  - case-insensitive (`ALP` matched `alpha` and `alpine`);
  - a substring anywhere (`lph` matched `alpha`).
- Each match is `{"ID", "Scope"}`. The Scope depends on the kind:
  - jobs: `[namespace, job]`;
  - groups: `[namespace, job]`;
  - tasks: `[namespace, job, group]`;
  - task services: `[namespace, job, group, task]`;
  - commands: `[namespace, job, group, task]`, from a task's `Config.command`;
  - nodes: `[node ID]`, matched on the node name;
  - node pools: `[name]`;
  - allocs: `[namespace, alloc ID]`, matched on the allocation name (`runner.g[0]`);
  - vars: `[namespace, path]`;
  - namespaces: no Scope (`{"ID": "apps"}`).
- The `jobs` context also yields `groups`, `tasks`, `services` and `commands` keys in `Matches`. `redis` as a raw_exec `Config.image` matched nothing: images are not searched for that driver.
- Order within a key:
  - an exact match first;
  - then the shorter ID (`ab`, `abz`, `abxxx`). **Corrected by the recording:** a match at the start comes before a shorter one further in (`ab`, `abz`, `abxxx`, `xab`: `fuzzy-ab`);
  - then by ID (`alpaca` before `alpine` at the same length);
  - across namespaces, `alpha`, `alpaca`, `alpine`.
- `Matches` holds only the keys with matches (`{}` when none), with one exception: under `all`, `evals`, `deployment`, `volumes`, `scaling_policy` and `host_volumes`, which fuzzy search does not match, are present as `[]`. **Corrected by the probe:** fuzzy search matches evaluations and deployments by ID prefix (Q140).
- `Truncations`:
  - for a single context, it holds that context;
  - for `jobs`, also each derived key that was truncated (`"commands": true`);
  - under `all`, it holds all twelve.
- The `deployment` and `evals` contexts answer `{"<ctx>": []}` with `false`.
- `plugins` answers `{}` with `{"plugins": false}`.
- The scan limit:
  - Each context scans at most 20 objects, in ID order, before matching (`limit_query`).
  - Jobs beyond the 20th were never found: `t2` and `xab` matched nothing while `t20`–`t25` and `xab` existed.
  - A key's truncation is `true` when the scan stopped at 20 and the next object would have matched. `t1` stopped at `t13` with `t14` next, giving `true`. `t0` stopped at `t16` with `t17` next, giving `false`. (The probe's state: only `alpha`, `alpine`, `beta` and `runner` sorted before `t01`. In the recording seven jobs do, `ab`, `abxxx`, `abz`, `alpha`, `alpine`, `beta`, `runner`, and the scan ends at `t13`.)
- `?namespace=*` searches every namespace, as in prefix search.

### Not in H22

- `plugins`, `volumes`, `scaling_policy` and `host_volumes`: ronin stores none of them, so they always answer as empty.
- The `search` block settings: the dev agent uses the documented defaults.
- ACL filtering of the matches.
- Classes in fuzzy job search (nothing observed shows them; Q140). Images are searched for docker tasks since Task 110.

### H22 Open Questions

- **Q138 (routes and contexts, recorded; settled 2026-12-20 by the replay, Task 111):**
  - The methods, the errors and the answer headers are as in Observed.
  - The context list and its 500 text are verbatim.
  - Errors carry no index headers, `Content-Type: text/plain; charset=utf-8` (recorded, Task 108).
  - The bodies' Go types and type errors (observed on the 2.0.7 reference, 2026-12-20, `docs/protocol/http-api.md` "Search", Bodies): `structs.SearchRequest`, `structs.FuzzySearchRequest`, `.Context` of type `structs.Context`, `.Prefix`/`.Text`/`.Namespace` of type `string`. The fuzzy body also decodes `Prefix`; the prefix body ignores `Text`. A `null` body is an empty request (prefix: the context 500 with `got ""`; fuzzy: `got 0`).
  - `Index` is the context's table index, also for a context that `zz` drops from the answer (`prefix-zz-deployment`). For `all` it is the highest of the tables: the variables' right after the variable write (`prefix-g-all`), the evaluations' after the last evaluation, above the jobs' (`prefix-g-all-late`). In both cases that highest table index was also the latest index overall, so "the highest of the contexts' tables, rather than the latest index overall" is provisional. `plugins` answers 0 on the reference (`fuzzy-alp-plugins`); for volumes, scaling policies and host volumes, which ronin does not store, it is 0 (provisional).
- **Q139 (prefix search; settled 2026-12-20 by the replay, Task 111, for every recorded rule):**
  - Recorded:
    - IDs are sorted;
    - at most 20 per context, with `true` past that;
    - `null` when none match;
    - single-context maps hold one context, `all` maps hold twelve;
    - the namespace rules, except the order under `*` (below); observed on the 2.0.7 reference, 2026-12-20 (`docs/protocol/http-api.md` "Search", Namespaces): the query's `namespace` wins over the body's `Namespace`, and under `*` an ID in two namespaces is listed twice (`["alpaca", "alpaca"]`);
    - UUID contexts match by string prefix: recorded for whole captured IDs only (`prefix-eval-id`, `prefix-deployment-id`); the scenario format cannot cut a shorter prefix from a capture, so shorter hex prefixes rest on Observed.
    - the one-character non-hex prefix `g` is `null` in every UUID context (`prefix-g-all`); the two-character `zz` drops `deployment` from both maps, answering `{}` and `{}` (`prefix-zz-deployment`), and under `all` leaves the eight non-UUID contexts (`prefix-zz-all`).
    - `.*` and `[` match literally: `null`, no 500 (`prefix-dot-star`, `prefix-bracket`).
    - **The scan under `all`:** each context looks at its first 20 objects in ID order and keeps those with the prefix; its truncation is `true` when it holds more than 20, whether or not anything matched. With 33 jobs in `default` (`ab`, `abxxx`, `abz`, `alpha`, `alpine`, `beta`, `runner`, `t01`–`t25`, `xab`): `t` gives `t01`–`t13` with `true` (`prefix-t-all-late`), where `jobs` alone gives `t01`–`t20` (`prefix-t`); `x` misses `xab` (`null`, `true`: `prefix-x-all-late`); `g` gives `null` with `"jobs": true` and `"evals": true` (`prefix-g-all-late`), and `false` everywhere while each table held 20 or fewer (`prefix-g-all`). This explains Observed's `1` under `all`.
    - A non-hex prefix in a single UUID context answers the same way: `g` over `evals` is `null` with `true` once there are more than 20 evaluations (`prefix-g-evals-late`), while `g` over `jobs` is `null` with `false` (`prefix-g-jobs-late`).
  - Provisional:
    - a UUID-context prefix with a non-hex character other than the recorded `g` is `null`, truncated as above;
    - an even-length one with a non-hex character drops the UUID contexts from both maps, beyond the recorded `zz`;
    - whether a hex prefix of odd length in a single UUID context is also limited to the first 20 objects (Observed had fewer than 20). ronin's choice (Task 109): it scans the first 20, as `g` does, and is truncated when the context holds more; pinned by `uuid_prefixes` (`abc0001` over 21 evaluations finds four, with `true`) so that it can be flipped deliberately;
    - under `all` with `?namespace=*`, whether the 20 objects span the namespaces;
    - under `?namespace=*`, IDs are sorted by ID across namespaces, and the limit takes the first 20 of that order. `prefix-al-any` (`alpaca`, `alpha`, `alpine`) cannot tell this from namespace-then-ID order, as `alpaca` is in `apps`, which sorts before `default`.
- **Q140 (fuzzy search, recorded where observed; settled 2026-12-20 by the replay, Task 111, for every recorded rule):**
  - The 2-character minimum and its text.
  - Case-insensitive substring matching.
  - The Scope per kind and the derived keys of the `jobs` context.
  - The order: exact first, then a match at the start before one further in (`xab` after `abxxx`: `fuzzy-ab`), then the shorter ID, then by ID. How matches at positions past the start rank among themselves is provisional.
  - The empty-key rules of `Matches`.
  - Matches across namespaces under `*` follow the same order (`fuzzy-alp-any`); equal IDs keep the jobs' order (`fuzzy-sleep`).
  - `Truncations` of the `jobs` context always holds `jobs`. A derived key (`groups`, `tasks`, `services`, `commands`, and `images`, observed on the 2.0.7 reference but not recorded) appears only when it is truncated (`fuzzy-true`). An untruncated derived key is left out, even when it has matches: `{"jobs": false}` for `fuzzy-grp`.
  - The scan limit: 20 jobs in ID order; a key's truncation is `true` when the 21st job would have matched under that key. With the seven jobs `ab`, `abxxx`, `abz`, `alpha`, `alpine`, `beta`, `runner` before `t01`–`t25` (and `xab` after them), the scan ends at `t13`: `t1` gives `t10`–`t13` with `true` (`fuzzy-t1`), `t0` gives `t01`–`t09` with `false` (`fuzzy-t0`), `t2` nothing (`fuzzy-t2`). `true` gives the 17 `/bin/true` commands of the scanned jobs with `{"commands": true, "jobs": false}`, as `t14`'s command would have matched and its ID would not (`fuzzy-true`).
  - Literal matching: `.*` and `a[` match nothing, with no 500 (`fuzzy-dot-star`, `fuzzy-bracket-a`); `[` alone is the 2-character 500 (`fuzzy-bracket`).
  - Observed on the 2.0.7 reference, 2026-12-20 (`docs/protocol/http-api.md` "Search", not recorded):
    - evaluations and deployments match by an ID prefix, alone and under `all` (`b6ac` over `evals` and `all`, `994d` under `all`), as `{"ID": "<uuid>"}` without a `Scope`;
    - group services are searched under `services`, with Scope `[namespace, job, group]`; by the order key, `svc` gives `tasksvc` (position 4) before `groupsvc` (position 5);
    - a docker task's `Config.image` is searched under the derived key `images`, with Scope `[namespace, job, group, task]`; a raw_exec task's is not.
  - Open: `classes` (a task's device or driver class, named by the public search API docs) is not implemented; nothing observed shows it.
  - Provisional (ronin's choices, Task 110):
    - `limit_results` (100) is never reached first in the dev agent; ronin caps each key at 100 and marks that key truncated.
    - Evaluations and deployments match by a plain, case-folded string prefix of the ID, looked up past the first 20 objects, at most 20 with `true` past that; prefix search's hex rule is not applied (only hex texts were probed; a non-hex text gives `[]` either way).
    - Images are read for the `docker` driver only; other drivers than docker and raw_exec are not probed.
    - Under `?namespace=*`, the 20-object scan uses the merged order of prefix search (by ID across the namespaces, a duplicate in namespace order).
    - Case folding uses Rust's `to_lowercase`, which can differ from Go's for rare characters; positions and lengths count characters of the folded name.
    - The 21st-object truncation check is per job, not per derived item: the 21st job's names are all checked, and none of its matches is answered.
    - Node and allocation matches (the name; Scope `[node ID]` and `[namespace, allocation ID]`) follow the public search API docs; no recording shows them.
- **Q141 (the empty contexts; settled 2026-12-20 by the replay, Task 111, for the recorded rule):** `plugins`, `volumes`, `scaling_policy` and `host_volumes` always match nothing (recorded: the reference had none either; `prefix-g-all`, `fuzzy-zzzz-all`, `fuzzy-alp-plugins`). Provisional: `volumes`, `scaling_policy` and `host_volumes` searched alone in fuzzy search answer `{"<ctx>": []}`, as under `all` (only `plugins` alone is recorded, as `{}`).
- **Q142 (the registration warning, Task 111; settled 2026-12-20 by the probe for the observed rules; its negative-delay gap closed by Q144, H23):** found by the replay of `search` (step `runner`, the only recorded registration of a job with services in any scenario).
  - Recorded: a task with services and no `ShutdownDelay` registers with `Warnings` `1 warning:\n\n* task "t" in group "g" defines services, but has no shutdown_delay set`. ronin builds the items in `ronin_jobspec::validate::warnings` and the frame in `ronin_http::writes::warnings_text`.
  - Observed on the 2.0.7 reference, 2026-12-20 (`docs/protocol/http-api.md` "Search", Registration warning; not recorded):
    - a group with services and an unset or zero group `ShutdownDelay` warns `group "<g>" defines services, but neither the group nor any of its tasks have shutdown_delay set`;
    - with a task item and a group item, the answer is `2 warnings:\n\n* <task item>\n* <group item>`: the task items first, the plural `warnings`, the separator `\n* `;
    - a group `ShutdownDelay` above 0 silences the group item (observed with 1 s);
    - an explicit task `ShutdownDelay: 0` warns, as an unset one does.
  - A negative task or group `ShutdownDelay` is refused before any warning (Q144, H23 Task 113; recorded `validation` `task-delay`, `group-delay`), so only zero, unset and positive delays reach the warning rule.
  - Provisional (ronin's choices):
    - a task's `ShutdownDelay` above 0 silences its group's item (read from the item's wording; not probed);
    - across several groups, each group's task items come before its own item, in job order;
    - the job's warnings come before the oversized-source warning (Q124), which joins the same list;
    - only registration warns, not revert, plan or validate (`job plan`, `/v1/validate/job` and a revert answer `Warnings: ""`);
    - the warning does not depend on the job type or the service provider.

### H22 Interfaces

- **`ronin-http::search`** (new `crates/ronin-http/src/search.rs`):
  - `enum Context { Allocs, Jobs, Nodes, NodePools, Evals, Deployment, Plugins, Volumes, ScalingPolicy, Vars, Namespaces, HostVolumes }`:
    - `Context::ALL: [Context; 12]`, in the error text's order;
    - `Context::key(self) -> &'static str`.
  - `pub const LIMIT: usize = 20;` and `pub const MIN_TERM: usize = 2;`.
  - `enum Contexts { All, One(Context) }`: the request's `Context`, `all` or a single one.
  - `fn prefix(state: &State, scope: Scope, prefix: &str, contexts: Contexts) -> SearchAnswer`.
  - `fn fuzzy(state: &State, scope: Scope, text: &str, contexts: Contexts) -> FuzzySearchAnswer`.
  - Under `Contexts::All`, prefix search scans the first 20 objects of each context in ID order and then filters them by the prefix, `true` when the context holds more than 20. A single non-UUID context looks up by prefix and returns up to 20 matches. A non-hex prefix in a single UUID context scans and truncates as under `all` (Q139).
  - Routes `PUT|POST /v1/search` and `PUT|POST /v1/search/fuzzy`.
- **Answers:** the schema has no search types (checked 2026-12-20). Build the answers in `search.rs` as small `Serialize` structs, with `Matches` and `Truncations` as `BTreeMap<&'static str, …>`. Map the samples in `samples.toml` as `"-"`, with the reason "no schema type".

### Task 108: Record search

**Files:**
- Create `fixtures/api/scenarios/search.toml`: dev reference, client-free, every job in pool `empty`.
- Create its recording.
- Update `docs/protocol/schema/samples.toml`.
- Update `docs/protocol/http-api.md`: a "Search" section with Observed, and the covered-routes row.

- [x] **Step 1: write the scenario.** Index headers stay on every step. The dev reference has a node, `nomad-reference`, whose ID starts with a hex digit; ronin has no node. So:
  - no prefix may match a node ID: use prefixes that start with a letter past `f`, or the exact contexts;
  - no fuzzy text may match `nomad-reference`.

  The steps:
  1. Writes:
     - pool `empty`, namespace `apps`;
     - batch jobs `alpha` and `alpine` with group `web-grp`, task `server-task` and `Config.command` `/bin/sleep`;
     - batch `beta`;
     - `alpaca` in `apps`;
     - service `runner` with a nomad service `svc-runner`, still in pool `empty`;
     - jobs `ab`, `abz`, `abxxx`;
     - variable `app/db`.

     Wait for each job's evaluation to complete.
  2. Prefix:
     - `al` over `jobs`, with no namespace, with `?namespace=apps`, with `?namespace=*`, with `?namespace=nope`, and with a body `Namespace: apps`;
     - `ab` over `jobs`;
     - `` (empty) over `namespaces`, `node_pools` and `vars`;
     - `app` over `vars`;
     - `zz` over `deployment`;
     - `g` over `all`;
     - `POST` once.
  3. Errors:
     - context `bogus`, `variables`, and missing;
     - `GET` (405);
     - an empty body;
     - `{`.
  4. Fuzzy:
     - `alp` over `jobs` and over `jobs` with `?namespace=*`;
     - `ALP`, `lph` and `ab` over `jobs`;
     - `grp`, `task` and `sleep` over `jobs`;
     - `svc-run` over `jobs`;
     - `emp` over `node_pools`;
     - `app` over `vars` and over `namespaces`;
     - `alp` over `evals`, `deployment` and `plugins`;
     - `zzzz` over `all`;
     - `a` (500);
     - `bogus` context;
     - `GET` (405).
  5. Limits: register `t01`–`t25`. Then:
     - prefix `t` over `jobs`;
     - fuzzy `t1`, `t2` and `t0` over `jobs`.
- [x] **Step 2:** record twice with `fixtures/api/record.sh fixtures/api/recorded fixtures/api/scenarios/search.toml`, record once more into a scratch directory, and diff. Compare with Observed, and correct Q138–Q141 where they differ.
- [x] **Step 3:** map the samples, run `./dev cargo xtask schema-check`, and write the docs. **Commit** `feat(fixtures): search scenario`.

### Task 109: Prefix search

**Files:**
- Create `crates/ronin-http/src/search.rs`.
- Modify `crates/ronin-http/src/lib.rs` (routes).
- Create the test `crates/ronin-http/tests/search.rs`.

- [x] **Step 1: tests (RED):**
  - `prefix_matches_as_recorded`: every 200 step on `/v1/search`, compared with the recording (`as_recorded` as in `eval_delete.rs`). These are the 24 steps named `prefix-*`: `prefix-g-all`, `prefix-zz-all` (section 1); `prefix-al`, `prefix-al-apps`, `prefix-al-any`, `prefix-al-nope`, `prefix-al-body-apps`, `prefix-ab`, `prefix-empty-namespaces`, `prefix-empty-node-pools`, `prefix-empty-vars`, `prefix-app-vars`, `prefix-zz-deployment`, `prefix-post`, `prefix-eval-id`, `prefix-deployment-id` (section 2); `prefix-dot-star`, `prefix-bracket` (section 3); `prefix-g-all-late`, `prefix-g-jobs-late`, `prefix-g-evals-late`, `prefix-x-all-late`, `prefix-t-all-late`, `prefix-t` (section 5).
  - `search_errors_as_recorded`: the six non-200 steps on `/v1/search`: `context-bogus`, `context-variables`, `context-missing`, `prefix-get`, `prefix-no-body`, `prefix-broken-body`.
  - `prefix_truncates_at_twenty`: 25 jobs, prefix `t`, giving `t01`–`t20` and `"jobs": true`.
  - `uuid_prefixes`: on evals and deployments:
    - a hex prefix of odd length matches;
    - `z` is `null`;
    - `zz` drops the context from both maps;
    - under `all`, `zz` leaves the eight non-UUID contexts;
    - `g` over evals with more than 20 evaluations is `null` with `true` (`prefix-g-evals-late`).
  - `prefix_under_all_scans_twenty`: the seven-job preamble of Q139 plus `t01`–`t25` and `xab`; under `all`, `t` gives `t01`–`t13` with `true`, `x` gives `null` with `true`, `g` gives `null` with `"jobs": true`.
  - `the_index_is_the_contexts_table`: one context answers its table's index, and `all` answers the highest.
  - `search_reads_one_snapshot`: the route reads one `State` for the whole answer (Review Focus).
  - `special_characters_match_literally`: `.*`, `[` and `\` in a prefix match literally, with no 500.
  - In `prefix_truncates_at_twenty`, a second case with half the jobs in `apps` and `?namespace=*`: the limit applies to the whole answer.
  - In the vars cases, prefix `app/` matches `app/db`.
- [x] **Step 2: implement** per Q138, Q139 and Q141, and the Interfaces. Run → PASS.
- [x] **Step 3:** run the gates, coverage and mutants. **Commit** `feat: prefix search`.

### Task 110: Fuzzy search

**Files:**
- `crates/ronin-http/src/search.rs`.
- `crates/ronin-http/tests/search.rs`.

- [x] **Step 1: tests (RED):**
  - `fuzzy_matches_as_recorded`: every step on `/v1/search/fuzzy`, compared with the recording. The 23 answers: `fuzzy-zzzz-all` (section 1); `fuzzy-alp`, `fuzzy-alp-any`, `fuzzy-ALP`, `fuzzy-lph`, `fuzzy-ab`, `fuzzy-grp`, `fuzzy-task`, `fuzzy-sleep`, `fuzzy-svc-run`, `fuzzy-emp-node-pools`, `fuzzy-app-vars`, `fuzzy-app-namespaces`, `fuzzy-alp-evals`, `fuzzy-alp-deployment`, `fuzzy-alp-plugins`, `fuzzy-post`, `fuzzy-dot-star`, `fuzzy-bracket-a` (section 4); `fuzzy-t1`, `fuzzy-t2`, `fuzzy-t0`, `fuzzy-true` (section 5). The six errors: `fuzzy-short`, `fuzzy-context-bogus`, `fuzzy-get`, `fuzzy-no-body`, `fuzzy-broken-body`, `fuzzy-bracket` (section 4).
  - `fuzzy_orders_exact_then_position_then_length_then_id`: `ab`, `abz`, `abxxx`, `xab`, plus two same-length IDs.
  - `fuzzy_scans_twenty_objects`: the seven jobs `ab`, `abxxx`, `abz`, `alpha`, `alpine`, `beta`, `runner` (`alpha`, `alpine` and `runner` with `/bin/sleep`, `ab`, `abxxx`, `abz` and `beta` with `/bin/true`: `fuzzy-sleep`, `fuzzy-true`), then 25 jobs `t01`–`t25` (`/bin/true`), then `xab`.
    - `t2` matches nothing.
    - `t1` matches `t10`–`t13` with `true`.
    - `t0` matches `t01`–`t09` with `false`.
    - `true` matches 17 commands with `{"commands": true, "jobs": false}`.
  - `fuzzy_scopes`: the Scope of every kind in Q140.
  - `fuzzy_under_all_keeps_the_prefix_only_keys`: `zzzz` over `all` gives `evals`, `deployment`, `volumes`, `scaling_policy` and `host_volumes` as `[]`, plus twelve truncations.
  - `fuzzy_counts_characters`: `Ä` and `ä` match each other, and a 2-character `ÄÖ` passes the minimum.
  - `special_characters_match_literally` for fuzzy: `.*` and `a[` in a text, with no 500 (`[` alone is the 2-character 500).
  - Fuzzy `db` over `vars` matches `app/db`.
- [x] **Step 2: implement** per Q140. Run → PASS.
- [x] **Step 3:** run the gates, coverage and mutants. **Commit** `feat: fuzzy search`.

### Task 111: Replay and close

**Files:**
- `devenv/scripts/compat-api.sh`: `search` becomes the 13th default.
- The plan's H22 row.
- `docs/protocol/http-api.md`.

- [x] **Step 1:** run `./dev compat-api search`. Fix every violation in ronin, with a test for each. Add a deviation only for what ronin cannot do without a client. Then run all 13 defaults to 0 violations, `search` five times. (One violation, the registration warning of `runner`: Q142; no deviation.)
- [x] **Step 2:** settle Q138–Q141, so that every rule the recording shows loses "provisional". **Commit** `test: the search scenario replays against the dev agent`.

### H22 Review Focus

- **Search while jobs are written:** a search reads one consistent state. It must not answer a job whose evaluation it does not also see as written, or panic on an object deleted mid-search (Task 109, `search_reads_one_snapshot`: a search answers from one `State` read).
- **A prefix or text with regex or glob characters** (`.*`, `[`, `\`): matched literally, never as a pattern, never a 500 (Task 109 and 110, `special_characters_match_literally`).
- **Non-ASCII text:** case folding and length count characters, not bytes. `Ä` and `ä` match. A 2-character `ÄÖ` passes the minimum. (Task 110, `fuzzy_counts_characters`.)
- **A variable path with `/`:** prefix `app/` matches `app/db`, and fuzzy `db` matches it (Task 109/110, in the vars cases).
- **Many matches across namespaces under `*`:** the 20-per-context limit applies to the whole answer, not to each namespace (Task 109, `prefix_truncates_at_twenty` with half the jobs in `apps` and `?namespace=*`).

## H23: Clean-up pass

H23 adds no routes. It does three things:
- builds the nested validation errors that a negative `ShutdownDelay` needs (the gap named in Q142), and gives every job validation error its real shape;
- re-records the scenarios that H21's repeated-header recorder left behind;
- clears the deferred items from H19–H22 that are still open.

Job validation was observed black-box (CR-2) with `curl` on 2026-12-20, against the `nomad-reference-server` compose service (2.0.7). Task 112 turns those observations into a recording, and where the two differ the recording wins.

The user chose H23 on 2026-12-20.

**What ronin has today** (when H23 started; superseded: Task 113 nests the errors, refuses negative delays and answers `DriverConfigValidated: true`, and Task 114 re-recorded the four scenarios):
- **Validation:** `ronin_jobspec::validate::validate(job) -> Vec<String>` returns a flat list of texts. `response.rs` prints a list in Go's multierror form (`N error(s) occurred:\n\t* …\n\n`). Nothing nests: a group's or a task's errors are not wrapped in `Task group <g> validation failed: …`.
- **Negative delays:** a negative `ShutdownDelay` is accepted (Q142, known gap).
- **`/v1/validate/job`:** answers `DriverConfigValidated: false` (Q43).
- **Recordings:**
  - `conventions.json` was recorded before H21. Its `vary` values are "the last line wins".
  - `variables.toml` records no 405 or 413.
  - `system.toml` resumes the broker with `SystemSchedulerEnabled: false`, so the scenario ends with the configuration changed.
  - `backlog-client.toml` waits for the node's `ModifyIndex` to equal a hard-coded 10, and its step `pa-all-x` has no `expect_status`.

### H23 Observed

Probed 2026-12-20 against `hashicorp/nomad:2.0.7` (server, no `-dev`). Each job is a service job with group `grp` and task `tk`, registered with `PUT /v1/jobs`. Every refusal below is a 500 with this body:

| Job | Answer |
|---|---|
| a task without `Driver` | `1 error occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task tk validation failed: 1 error occurred:\n\t* Missing task driver\n\n\n\n\n\n` |
| group `Count: -1` | `1 error occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task group count can't be negative\n\n\n\n` |
| a task without `Driver` and with `ShutdownDelay: -1` | `1 error occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task tk validation failed: 2 errors occurred:\n\t* Missing task driver\n\t* ShutdownDelay must be a positive value\n\n\n\n\n\n` |
| groups `a` (task without a driver) and `b` (task `ShutdownDelay: -1`) | `2 errors occurred:\n\t* Task group a validation failed: 1 error occurred:\n\t* Task tk validation failed: 1 error occurred:\n\t* Missing task driver\n\n\n\n\n\t* Task group b validation failed: 1 error occurred:\n\t* Task tk validation failed: 1 error occurred:\n\t* ShutdownDelay must be a positive value\n\n\n\n\n\n` |
| two tasks named `tk` | `1 error occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task 2 redefines 'tk' from task 1\n\n\n\n` |
| `Priority: 1000` and group `Count: -1` | `2 errors occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task group count can't be negative\n\n\n\t* job priority must be between [1, 100]\n\n` |
| group `ShutdownDelay: -1` | `1 error occurred:\n\t* ShutdownDelay must be a positive value\n\n` (not nested under the group) |
| no task groups | `1 error occurred:\n\t* Missing job task groups\n\n` |

Two more observations:
- `PUT /v1/job/v1/plan` with the driverless job answers the same 500 text as `PUT /v1/jobs`.
- `PUT /v1/validate/job` answers 200 in every case:
  - **Valid job:** `{"DriverConfigValidated": true, "Error": "", "ValidationErrors": null, "Warnings": ""}`.
  - **Invalid job:** `Error` is the register text. `ValidationErrors` lists the top-level items, each with its nested text. With groups `a` and `b`, that gives two strings, each starting `Task group a validation failed: 1 error occurred:\n\t* …` and ending `\n\n\n\n`.

**The frame:** a list of n errors prints as `"1 error occurred:"` (or `"<n> errors occurred:"`), then `"\n\t* " + item` for each item, then `"\n\n"`. A nested item is `"Task group <g> validation failed: " + <the group's list>`, and `"Task <t> validation failed: " + <the task's list>`, each list in the same frame. Tabs are not indented further.

### Not in H23

- No validation rules beyond the ones the `validation` recording shows. H23 nests the checks ronin has and adds the two `ShutdownDelay` checks and the four other rules that recording needs (Q143).
- These H19 items: `healthy_seen` lost for a non-running deployment, the leader takeover test, the pause→resume→deadline clock test, and a purged job's watcher evaluation losing `DeploymentID` (Tasks 92–93). They need a client, or a design of their own.
- The omitempty zero-value question for filters (Q132), and Go's versus Rust's case folding (Q140). Both stay open.
- The dev image re-pin. It waits for `dev-image.yml` to run in `kiyome-project/ronin`.

### H23 Open Questions

- **Q143 (the nested frame, recorded; settled by the replay, Task 116):**
  - Errors form a tree: job → groups → tasks. Each level prints in the frame above.
  - A group's or task's own list is wrapped in `Task group <g> validation failed: ` or `Task <t> validation failed: `.
  - Order (recorded in `validation.toml`, Task 112; the Observed table confirmed byte for byte):
    - A group's own errors come before its tasks' items (recorded: `count-and-task`, `Count -1` beside a driverless task).
    - Tasks come in declaration order, not name order (recorded: `two-bad-tasks`, `tz` before `ta`).
    - Groups come in job order (recorded: `two-groups`).
    - Group items come before job-level items (recorded: `priority-count`, `Priority 1000` + `Count -1`).
    - Within a task, `Missing task driver` comes before the `ShutdownDelay` text (recorded: `no-driver-delay`).
    - Otherwise, within a level, the checks run in ronin's existing order (provisional where unrecorded).
  - The rules the recording needs beyond the `ShutdownDelay` checks (Task 113, controller ruling 2026-12-20), each with its recorded text and level:
    - task: `Missing task driver` for a task without `Driver` (recorded: `no-driver`, `no-driver-delay`, `two-groups`, `two-bad-tasks`, `count-and-task`, `plan-no-driver`, `validate-two-groups`);
    - group: `Task group count can't be negative` (recorded: `count-negative`, `priority-count`, `count-and-task`); a `Count` of 0 is valid;
    - group: `Task <n> redefines '<name>' from task <m>` (recorded: `duplicate-task`, `Task 2 redefines 'tk' from task 1`): tasks are numbered from 1 in declaration order, and `<m>` is the first task of that name. Provisional: a third task of the name names task 1 too, and each repeated task is still validated on its own;
    - job: `job priority must be between [1, 100]` (recorded: `priority-count`), checked after canonicalization, so a missing or 0 `Priority` is 50 (Q5 addendum).
  - Provisional (ronin's order, not recorded): the job-level items after the group items are `Missing job ID`, `Missing job task groups`, the job type, the priority, then one `ShutdownDelay must be a positive value` per group with a negative delay, in job order; within a group, the count before repeated task names.
- **Q144 (`ShutdownDelay`, recorded; settled by the replay, Task 116):**
  - A negative task `ShutdownDelay` is a task-level error, `ShutdownDelay must be a positive value`.
  - A negative group `ShutdownDelay` is the same text at job level, not nested under the group.
  - Recorded: `task-delay`, `no-driver-delay`, `two-groups`, `two-bad-tasks` (task) and `group-delay` (group).
  - This replaces Q142's known gap. The negative-delay choices in the warning rule (Q142) are now moot, because such a job is refused before any warning.
- **Q145 (`/v1/validate/job`, recorded; revises Q43; settled by the replay, Task 116, except the open `Warnings` question below):**
  - `DriverConfigValidated` is `true`.
  - `Error` is the register text, or `""`.
  - `ValidationErrors` is the list of top-level item texts, nested frames included, or `null` (recorded: `validate-valid`, `validate-no-groups` → `["Missing job task groups"]`, `validate-two-groups`).
  - The answer is 200 `application/json` without index headers, valid or not.
  - `Warnings` is `""`. Provisional: does validate warn the way register does?
- **Q146 (`plan`, recorded; settled by the replay, Task 116):** `job plan` refuses an invalid job with the same 500 text as register (recorded: `plan-no-driver` against `no-driver`, `text/plain; charset=utf-8`, no index headers).

### H23 Interfaces

- **`ronin-jobspec::validate`:**
  - `pub enum Problem { Text(String), Group { name: String, problems: Vec<Problem> }, Task { name: String, problems: Vec<Problem> } }`
  - `pub fn validate(job: &Job) -> Vec<Problem>`, returning the job-level list in Q143's order.
  - `pub fn multierror(problems: &[Problem]) -> String`, printing the frame.
  - `impl Problem { pub fn text(&self) -> String }`: one item's text. `Group` and `Task` items carry their prefix and nested frame.
  - `pub fn multierror_texts(errors: &[String]) -> String`: the same frame for plain-text errors.
- **Callers:** register, plan and validate use `multierror`. `ValidationErrors` uses `Problem::text` for each top-level item. The `response.rs` helper sentence is superseded: the helper was removed, and the plain-text callers (node pools, namespaces, variables, the commit refusals) use `multierror_texts`.

### Task 112: Record validation

**Files:**
- Create `fixtures/api/scenarios/validation.toml`: profile `reference-server`, no client.
- Create its recording.
- Update `docs/protocol/schema/samples.toml`.
- Add a "Job validation" section and a covered-routes row to `docs/protocol/http-api.md`.

- [ ] **Step 1: write the scenario.**
  - Every job in the Observed table, through `PUT /v1/jobs`.
  - The driverless job through `PUT /v1/job/v1/plan`.
  - Through `PUT /v1/validate/job`: a valid job, the job without groups, and the `a`/`b` job.
  - Add two cases: a task `ShutdownDelay: -1` alone, and a group with two bad tasks, so the order of tasks within a group is recorded.
  - Record `content-type` and the index headers.
- [ ] **Step 2:** record twice with `fixtures/api/record.sh fixtures/api/recorded fixtures/api/scenarios/validation.toml`, plus once into `target/`, and diff. Compare with Observed, and correct Q143–Q146 where they differ.
- [ ] **Step 3:** map the samples, run `./dev cargo xtask schema-check`, and write the docs. **Commit** `feat(fixtures): validation scenario`.

### Task 113: Nested validation errors

**Files:**
- `crates/ronin-jobspec/src/validate.rs`
- the register, plan and validate callers in `crates/ronin-http/src/` (`writes.rs`, `jobs.rs`, `job_routes.rs`)
- `crates/ronin-http/src/response.rs`
- tests: `crates/ronin-jobspec/tests/validate.rs`, `crates/ronin-http/tests/job_writes.rs`, `job_routes.rs`

- [ ] **Step 1: tests (RED):**
  - `validation_errors_nest`: each Observed row, comparing `multierror(&validate(job))` byte for byte with the recorded text.
  - `negative_shutdown_delays_are_refused`: a task delay gives the nested task item; a group delay gives the job-level text.
  - `register_and_plan_refuse_with_the_nested_text`: the recorded steps through the routes (`as_recorded`).
  - `validate_answers_as_recorded`: `DriverConfigValidated: true`, `Error`, and `ValidationErrors` as recorded.
  - `existing_validation_texts_keep_their_place`: every flat text recorded before H23 (the `register-invalid` fixture and others: grep the recordings for `error occurred`) still answers as recorded.
- [ ] **Step 2: implement** per Q143–Q146 and the Interfaces. Run → PASS.
- [ ] **Step 3:** run the gates, `./dev compat-api` (13 defaults), coverage and mutants. **Commit** `feat: nested validation errors and the ShutdownDelay checks`.

### Task 114: Recordings left behind

**Files:**
- `fixtures/api/scenarios/conventions.toml`, `variables.toml`, `system.toml` and `backlog-client.toml`, and their recordings.
- `docs/protocol/schema/samples.toml`.
- `docs/protocol/http-api.md`.

- [ ] **Step 1:** in `variables.toml`, add a `DELETE /v1/vars` step (405) and a `PUT /v1/var/x` step with a body over the size limit (413), keeping `vary`.
- [ ] **Step 2:** in `system.toml`, change the broker-resume body to the recorded default (`SystemSchedulerEnabled: true`), and add the wait for `svc`'s deployment to be `cancelled`.
- [ ] **Step 3:** in `backlog-client.toml:`
  - replace `equals = 10` with a wait that doesn't depend on the absolute index (`index_above` a captured `CreateIndex`, or a new "differs from" wait in xtask);
  - give `pa-all-x` its `expect_status`.
- [ ] **Step 4:** re-record `conventions`, `variables`, `system` and `backlog-client`: each twice, plus once into `target/`, then diff. Explain every changed value in the report. Repeated headers are now kept joined, so `vary` may change.
- [ ] **Step 5:** make ronin match where the new recordings differ. Each change needs a test. Run all 13 defaults to 0 violations. **Commit** `fix(fixtures): conventions, variables, system and backlog-client re-recorded`.

### Task 115: Code left behind

**Files:** as each item says.

- [ ] **Step 1: tests and fixes:**
  - `fields_of` guard (`crates/ronin-structs/tests/filter.rs`): compare `fields_of::<T>()` with the full serde field list of each of the seven types, not with a default value's keys. Allocation and Node are covered too.
  - Search (`crates/ronin-http/src/search.rs`):
    - `merged` keeps a bounded top `LIMIT + 1` instead of sorting the whole table;
    - `State::variables(Some(ns), prefix)` stops once paths pass the prefix (`crates/ronin-state`);
    - behaviour stays identical, and every search test passes.
  - Fallback cancel text (H19): in `end_run`, the cancel for a complete parent uses `desc_duplicate`. Note it as provisional in Q117, as ronin's choice, because no recording shows it.
  - `total_blocked` (H19): count held blocked evaluations in `nomad.nomad.blocked_evals.total_blocked`, with a test. Alternatively, mark the under-count provisional in Q117. Pick one and say why.
  - The `crates/ronin-server/tests/commit.rs` assertion message citing `Q134 fd-dead` names Q137.
  - Wrap the long comment lines in `crates/ronin-server/tests/job_routes.rs`, `fixtures/api/scenarios/backlog.toml` and `crates/ronin/src/agent.rs`.
- [ ] **Step 2:** run the gates, coverage and mutants. **Commit** `chore: deferred items from H19–H22`.

### Task 116: Replay and close

**Files:**
- `devenv/scripts/compat-api.sh`: `validation` becomes the 14th default.
- The plan: the H23 row; Q43, Q117 and Q142 revised.
- `docs/protocol/http-api.md`.

- [ ] **Step 1:** run `./dev compat-api validation`. Fix every violation in ronin, with a test. Then run all 14 defaults to 0 violations, and `validation` five times.
- [ ] **Step 2:** revise Q43, which Q145 now revises, and Q142, whose gap is closed by Q144. Settle Q143–Q146. **Commit** `test: the validation scenario replays against the dev agent`.

### H23 Review Focus

- **A job with many problems at every level.** The answer lists every problem once, in Q143's order, and never panics on deep nesting (Task 113, `validation_errors_nest` with a job holding one error at each level and two groups).
- **A valid job.** Nesting must add nothing: register's answer and validate's `Error: ""` / `ValidationErrors: null` stay as recorded (Task 113, in `validate_answers_as_recorded`).
- **Every existing refusal text.** Texts recorded in other scenarios keep their exact bytes (Task 113, `existing_validation_texts_keep_their_place`).
- **Re-recording drift.** A re-recorded scenario may change values that earlier tasks pinned. Every change is explained, and no comparison is weakened (Task 114, Step 4).
- **The bounded search merge.** A bounded top-21 must give the same 20 IDs, and the same truncation, as the full sort, including duplicates across namespaces (Task 115, the existing `prefix_truncates_at_twenty` and duplicate-ID tests unchanged).
