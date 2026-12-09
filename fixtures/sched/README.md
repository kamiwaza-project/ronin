# Scheduler recordings (`compat-sched`)

Recorded scheduling decisions of the reference Nomad 2.0.7 binary, replayed against rsmad's
scheduler by `crates/rsmad-scheduler/tests/compat_sched.rs` (SCH-004, spec 08 §5). Like every
fixture here, they are recorded by the protocol team (spec 02, CR-2); the request that describes
how is `docs/superpowers/specs/2026-12-09-compat-sched-recording.md`.

| Path | Contents |
|---|---|
| `recorded/*.json` | One scenario per file (schema below). None yet: the suite then passes and prints `compat-sched: no recordings`. |
| `deviations.toml` | Accepted differences. Unlisted differences fail the suite, and so do listed ones that no longer happen. |

## Recording schema

```json
{ "scenario": "binpack", "deterministic": true, "runs": 1,
  "steps": [ { "name": "register",
    "before": { "nodes": [Node], "allocations": [Allocation], "jobs": [Job], "deployments": [Deployment] },
    "job": Job, "eval_type": "service",
    "runs": [ { "evaluation": Evaluation, "allocations": [Allocation] } ] } ] }
```

- `before` is the state before the step as the reference API returns it (`GET /v1/node/:id`,
  the job's allocations, jobs, deployments). Each step is judged on its own pre-state.
- `job` is the job as the reference stored it (`GET /v1/job/:id` after registering).
- `runs` holds one entry per repetition: the evaluation the registration created, read once it
  is terminal, and the job's allocations after it. `runs` at the top says how many there are:
  1 for deterministic scenarios, 1000 where node choice is random.
- UUIDs become `<uuid:N>` consistently within a file; node names, times and indexes stay as they
  are (times must stay numeric: the evaluation's `CreateTime` is the scheduler's `now`).

## What is compared

Per step and group: placed, stopped (desired status turned `stop` or `evict`), preempted and
queued allocations; for failed groups the metric fields `NodesEvaluated`, `NodesFiltered`,
`NodesInPool`, `NodesAvailable`, `ClassFiltered`, `ConstraintFiltered`, `NodesExhausted`,
`ClassExhausted`, `DimensionExhausted`, `QuotaExhausted` and `CoalescedFailures` (no scores, no
`AllocationTime`). Nodes by name: exactly when `deterministic`, otherwise as a χ² homogeneity
test of the node histograms (rsmad runs with seeds 1…N), passing at p ≥ 0.01. A step whose
reference runs disagree on counts is reported as unstable, not as a failure.

Difference fields, for `deviations.toml`: `groups.<group>.<placed|stopped|preempted|queued>`,
`failed.<group>`, `nodes`, `nodes.distribution`, `error`.
