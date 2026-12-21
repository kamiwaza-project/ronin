# Request: scheduler recordings for `compat-sched`

**Status:** answered on 2026-12-21 by plan `docs/superpowers/plans/2026-12-21-compat-sched-recordings.md`.
`fixtures/sched/recorded/` holds 11 scenarios, all at parity (coverage: `docs/protocol/scheduler.md`,
"SCH-004 coverage"). Departures from this request (plan Q3, Q7):
- Random scenarios run 200 times, not 1000 (provisional, `fixtures/sched/README.md`).
- `equal-nodes` runs on 2 equal nodes, not 3.
- `spread-algorithm` is random (count 3 on 2 nodes); `spread-preloaded` is the deterministic step
  that tells spread from binpack.
- `constraints` uses meta and node class instead of `kernel.name` and versions, which are the same
  in every container.
- `destructive-update` pins its job to `sched-client1` and uses `min_healthy_time = "1s"` (reason
  in its scenario file).
- `reschedule` is still open: it needs a capture sequence for failed allocations.

**To:** the protocol team (clean-room "dirty" side, spec 02 §2).
**From:** the scheduler implementation (plan `docs/superpowers/plans/2026-12-04-scheduler.md`, M8).
**Why:** SCH-004 asks that ronin and Nomad 2.0.7 produce plans with the same metrics for a
scenario corpus. The harness that replays recordings is built
(`crates/ronin-scheduler/tests/compat_sched.rs`, format in `fixtures/sched/README.md`). It has
nothing to replay: there are no scheduler recordings yet (scheduler plan Q2, Q42).

## What we need

One JSON file per scenario in `fixtures/sched/recorded/<scenario>.json`, recorded from the
reference binary, in this shape:

```json
{ "scenario": "binpack", "deterministic": true, "runs": 1,
  "provenance": { "binary": "nomad 2.0.7 <sha256>", "clients": { "n1": "<client config>" }, "jobspec": "<HCL or JSON>" },
  "steps": [ { "name": "register",
    "before": { "nodes": [Node], "allocations": [Allocation], "jobs": [Job], "deployments": [Deployment],
                "scheduler_configuration": SchedulerConfiguration, "node_pools": [NodePool] },
    "job": Job, "eval_type": "service",
    "runs": [ { "evaluation": Evaluation, "allocations": [Allocation] } ] } ] }
```

| Field | Meaning |
|---|---|
| `scenario` | File name without `.json`. |
| `deterministic` | Required. `true` when only one node choice is possible (nodes are compared exactly); `false` when the reference chooses among equal nodes (distributions are compared). A `false` recording has exactly one step. |
| `runs` | Repetitions per step: 1 when deterministic, 1000 otherwise. |
| `provenance` | How it was recorded: the binary's version and checksum, each client's configuration, the jobspec. Not read by the harness; it lets anyone re-record. |
| `steps[].name` | A label, used in reports and `deviations.toml`. |
| `steps[].before.nodes` | Every node, full objects (`GET /v1/node/:id`). |
| `steps[].before.allocations` | **Every allocation in the cluster, all namespaces and jobs** (full objects, `GET /v1/allocation/:id`): other jobs' allocations hold the capacity the scheduler works around. |
| `steps[].before.jobs`, `.deployments` | Every stored job; the deployments of the step's job. |
| `steps[].before.scheduler_configuration` | `GET /v1/operator/scheduler/configuration` (`SchedulerConfig`). |
| `steps[].before.node_pools` | `GET /v1/node/pools`, full objects (their scheduler configuration, where the build supports one). |
| `steps[].job` | The job as stored after the step's registration (`GET /v1/job/:id`), from the first run: we need Nomad's canonical form, defaults filled in. |
| `steps[].eval_type` | The evaluation's `Type`. |
| `steps[].runs[].evaluation` | The evaluation the registration created (its ID is in the registration response), read once its status is `complete` or `failed`. When placements fail, the reference creates a separate `blocked` evaluation; it is not this one. |
| `steps[].runs[].allocations` | The step's job's allocations right after that, full objects. |

## Cluster

Each scenario runs on its own reference cluster: one server and several clients.

- Clients are persistent for the whole scenario and **named explicitly** in their configuration
  (`name`), so the same name means the same node in every run.
- The scenario sets their scheduling-relevant properties through client configuration, for
  example `cpu_total_compute`, `memory_total_mb`, `node_class`, `node_pool`, `datacenter`,
  `meta`, available drivers (`raw_exec`, a mock driver) and host volumes.
- Clients are `ready` and eligible before the first step unless the scenario says otherwise.
- Nothing else should schedule while a step is recorded: no automatic follow-up evaluations
  (for updates set `min_healthy_time` long enough, for example `10m`, so the deployment
  watcher does not place the next batch before the allocations are read).

## Capture sequence per step

1. Read the pre-state (`before`).
2. Register the job (`PUT /v1/jobs`); keep the evaluation ID from the response.
3. Wait until that evaluation is `complete` or `failed`.
4. Read the job as stored, the evaluation, and the job's allocations.
5. For `runs > 1` (random scenarios, one step): stop and purge the job, wait until its
   allocations are gone and the cluster is back at the recorded pre-state, and repeat 2–4.

Only job registrations are covered for now. Steps that drain or fail a node, or fail an
allocation, need their own capture sequence; we will ask for it with the scenarios that need it.

## Normalisation

- UUIDs become `<uuid:N>`, consistent within a file. **A node keeps one symbol across all
  runs** (map node IDs to symbols by node name), and so does every allocation that exists before
  the step: the harness recognises "before" allocations by ID.
- Node names, indexes and times stay as recorded. Times must stay numbers: the evaluation's
  `CreateTime` is the scheduler's clock when we replay.
- Nothing else is dropped: the harness picks the fields it compares.

## First scenarios

| Scenario | Source (public docs) | `deterministic`, `runs` | Setup | Steps |
|---|---|---|---|---|
| `binpack` | scheduling concepts, scheduler configuration | true, 1 | 2 clients, one half full with another job | register a small service job |
| `spread-algorithm` | operator scheduler configuration (`scheduler_algorithm`) | true, 1 | 3 equal clients, cluster algorithm set to `spread` | register count 3 |
| `equal-nodes` | scheduling concepts | false, 1000 | 3 equal empty clients | register count 1 |
| `constraints` | job specification `constraint` | true, 1 | clients with different `kernel.name`, `meta.rack`, versions | jobs with `=`, `!=`, `regexp`, `version`, `set_contains`, `is_set` |
| `distinct-hosts` | job specification `constraint` (`distinct_hosts`) | true, 1 | 3 clients | count 4 with `distinct_hosts` (one fails) |
| `full-cluster` | `nomad eval status` (placement failures) | true, 1 | 2 small clients | a job that does not fit |
| `pools-and-datacenters` | node pools, job `datacenters` | true, 1 | clients in 2 pools and 2 datacenters | jobs targeting each pool and a datacenter glob |
| `destructive-update` | job specification `update` | true, 1 | 2 clients | register, then change a task's config (`min_healthy_time = "10m"`) |
| `system-mixed` | schedulers (`system`) | true, 1 | 3 clients, one without the job's driver | a `system` job |
| `sysbatch` | schedulers (`sysbatch`) | true, 1 | 2 clients | a `sysbatch` job |
| `reschedule` | job specification `reschedule` | true, 1 | 2 clients | a job whose task fails; record the evaluation that replaces it (we will send the capture sequence) |

We can add to the list once the first recordings work end to end.

## How we use them

`./dev cargo test -p ronin-scheduler --test compat_sched` replays every file. Differences we
accept go to `fixtures/sched/deviations.toml` with a reason. See `fixtures/sched/README.md` for
what is compared.
