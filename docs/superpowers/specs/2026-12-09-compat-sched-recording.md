# Request: scheduler recordings for `compat-sched`

**To:** the protocol team (clean-room "dirty" side, spec 02 §2).
**From:** the scheduler implementation (plan `docs/superpowers/plans/2026-12-04-scheduler.md`, M8).
**Why:** SCH-004 asks that rsmad and Nomad 2.0.7 produce plans with the same metrics for a
scenario corpus. The harness that replays recordings is built
(`crates/rsmad-scheduler/tests/compat_sched.rs`, format in `fixtures/sched/README.md`). It has
nothing to replay: there are no scheduler recordings yet (scheduler plan Q2, Q42).

## What we need

One JSON file per scenario in `fixtures/sched/recorded/<scenario>.json`, recorded from the
reference binary, in this shape:

```json
{ "scenario": "binpack", "deterministic": true, "runs": 1,
  "steps": [ { "name": "register",
    "before": { "nodes": [Node], "allocations": [Allocation], "jobs": [Job], "deployments": [Deployment] },
    "job": Job, "eval_type": "service",
    "runs": [ { "evaluation": Evaluation, "allocations": [Allocation] } ] } ] }
```

| Field | Meaning |
|---|---|
| `scenario` | File name without `.json`. |
| `deterministic` | `true` when only one node choice is possible (we compare nodes exactly); `false` when the reference chooses among equal nodes (we compare distributions). |
| `runs` | Repetitions per step: 1 when deterministic, 1000 otherwise. |
| `steps[].name` | A label, used in reports and `deviations.toml`. |
| `steps[].before` | The cluster right before the step, as the HTTP API returns it: every node (`GET /v1/node/:id`, full objects), the job's allocations (full objects, `GET /v1/allocation/:id`), the stored jobs, the job's deployments. |
| `steps[].job` | The job as stored after the step's registration (`GET /v1/job/:id`): we need Nomad's canonical form, defaults filled in. |
| `steps[].eval_type` | The evaluation's `Type`. |
| `steps[].runs[]` | Per repetition: the evaluation the registration created, read once it is terminal (`complete`, `failed` or `blocked`), and the job's allocations after it (full objects). |

## Cluster

Each scenario needs a fresh reference cluster: one server and several clients whose
scheduling-relevant properties the scenario sets through client configuration, for example
`cpu_total_compute`, `memory_total_mb`, `node_class`, `node_pool`, `datacenter`, `meta`,
available drivers (`raw_exec`, a mock driver), and host volumes. Clients must be `ready` and
eligible before the first step unless the scenario says otherwise.

## Capture sequence per step

1. Read the pre-state (`before`).
2. Register the job (`PUT /v1/jobs`); note the evaluation ID.
3. Wait until the evaluation is terminal.
4. Read the job as stored, the evaluation, and the job's allocations.
5. For `runs > 1`: restore the pre-state (fresh cluster, or stop and purge the job and wait until
   its allocations are gone) and repeat 2–4. Each run must start from the same pre-state.

## Normalisation

- UUIDs become `<uuid:N>`, consistent within a file: a node's ID in `before.nodes` must match
  the `NodeID` of allocations on it.
- Node names, indexes and times stay as recorded. Times must stay numbers: the evaluation's
  `CreateTime` is the scheduler's clock when we replay.
- Nothing else is dropped: we pick the compared fields ourselves.

## First scenarios

Each item names the public doc that motivates it (scheduling concepts, job specification).

| Scenario | Setup | Steps |
|---|---|---|
| `binpack` | 2 clients, one half full | register a small service job (deterministic: the fuller client) |
| `spread-algorithm` | 3 equal clients, scheduler algorithm `spread` | register count 3 |
| `equal-nodes` | 3 equal empty clients | register count 1, `runs = 1000` |
| `constraints` | clients with different `kernel.name`, `meta.rack`, versions | jobs with `=`, `!=`, `regexp`, `version`, `set_contains`, `is_set` constraints |
| `distinct-hosts` | 3 clients | count 4 with `distinct_hosts` (one fails) |
| `full-cluster` | 2 small clients | a job that does not fit (failed placement metrics, blocked evaluation) |
| `pools-and-datacenters` | clients in 2 pools and 2 datacenters | jobs targeting each pool and a datacenter glob |
| `destructive-update` | 2 clients | register, then change a task's config (version 1) |
| `system-mixed` | 3 clients, one without the job's driver | a `system` job |
| `sysbatch` | 2 clients | a `sysbatch` job |

We can add to the list once the first recordings work end to end.

## How we use them

`./dev cargo test -p rsmad-scheduler --test compat_sched` replays every file. Differences we
accept go to `fixtures/sched/deviations.toml` with a reason. See `fixtures/sched/README.md` for
what is compared.
