# Scheduler recordings (`compat-sched`)

Recorded scheduling decisions of the reference Nomad 2.0.7 binary, replayed against ronin's
scheduler by `crates/ronin-scheduler/tests/compat_sched.rs` (SCH-004, spec 08 §5). Like every
fixture here, they are recorded by the protocol team (spec 02, CR-2); the request that describes
how is `docs/superpowers/specs/2026-12-09-compat-sched-recording.md`.

| Path | Contents |
|---|---|
| `recorded/*.json` | One scenario per file (schema below), recorded by `record.sh` from `scenarios/*.toml` and `jobs/`. The suite fails when a scenario it expects is missing. |
| `deviations.toml` | Accepted differences. Unlisted differences fail the suite, and so do listed ones that no longer happen. |

## Recording

- **Cluster:** the compose profile `reference-sched` runs one 2.0.7 server and three clients,
  `sched-client1` to `sched-client3`, with pinned CPU and memory. Their datacenter, node pool,
  class, meta and drivers come from `devenv/reference/sched-client*.hcl`. The profile starts only
  through `egress_start` and sits on the internal `cluster` network (`fixtures/README.md`,
  "Network isolation").
- **Scenarios:** one TOML file per scenario in `scenarios/`, with JSON jobs in `jobs/`. Keys:
  - `name`, `deterministic`, `runs` and `source` (the public docs page the scenario follows);
  - an optional `[scheduler_configuration]`, merged into the cluster's before the setup;
  - `[[setup]] job = "<file>"`: registered first, and waited on until its allocations run;
  - `[[step]] name, job`: the recorded steps.

  A random scenario has one step, and a multi-step one has one run. Unknown keys are refused.
- **`record.sh [SCENARIO.toml …]`** (default: all of `scenarios/`) starts a fresh cluster per
  scenario and runs `cargo xtask fixtures sched-record` into `target/sched-record/`. Before each
  step it waits until no evaluation or allocation is pending and the job's deployments are
  terminal. Between runs it purges the job, runs a system GC, and checks that the cluster's
  allocations are those of the pre-state again. A recording that names a local egress target is
  refused before anything is copied here.

## Recording schema

```json
{ "scenario": "binpack", "deterministic": true, "runs": 1,
  "steps": [ { "name": "register",
    "before": { "nodes": [Node], "allocations": [Allocation], "jobs": [Job], "deployments": [Deployment],
                "scheduler_configuration": SchedulerConfiguration, "node_pools": [NodePool] },
    "job": Job, "eval_type": "service",
    "runs": [ { "evaluation": Evaluation, "allocations": [Allocation] } ] } ] }
```

- `deterministic` is required. Deterministic: runs ≥ 1, and all runs must agree on nodes.
  A random (`false`) recording has exactly one step.
- `before` is the state before the step as the reference API returns it: every node, every
  allocation of every job (they hold capacity), the stored jobs, the job's deployments, the
  scheduler configuration and the node pools. Each step is judged on its own pre-state, with
  the recorded scheduler configuration (default when absent) and the job's pool's overrides.
- `job` is the job as the reference stored it (`GET /v1/job/:id` after registering).
- `runs` holds one entry per repetition: the evaluation the registration created, read once it
  is `complete` or `failed`, and the job's allocations after it, without their copy of the
  job (`Job`: the step's `job` holds it; the only field dropped). `runs` at the top says how
  many there are: 5 for one-step deterministic scenarios, 1 for multi-step ones, 200 where node
  choice is random. 200 is provisional: SCH-004 asks for χ² over 1000 runs. At 200 per side,
  every outcome with a frequency of 2.5 % or more keeps its own bin, and a 50/50 split against
  70/30 fails at p ≈ 4·10⁻⁵, while 50/50 against 57/43 passes (p ≈ 0.13). Shifts of about 10
  points and outcomes rarer than 2.5 % go unseen. 1000 runs would see such shifts and lower
  the bin floor to 0.5 %, at about 16 minutes per scenario. Measured at 200: about 1 s per
  run, and about 3.1 KB (count 1) or 7.3 KB (count 3) of compact JSON per run. At 1000 runs
  that is about 11.5 MB for `recorded/` in all, so the 5 MB budget of `recorded/` must be
  revisited. Raising the count changes `runs` in the scenario file. Random recordings are
  written as compact JSON, deterministic ones pretty, to keep `recorded/` small. A run's
  `ClientStatus` is timing noise (an allocation may still be pending or already running).
- UUIDs become `<uuid:N>` consistently within a file; a node and every allocation that exists
  before the step keep their symbol across runs. Node names, times and indexes stay as they
  are (times must stay numeric: the evaluation's `CreateTime` is the scheduler's `now`).
- Unknown top-level fields (such as `provenance`) are ignored.

## What is compared

Only the step's job is observed. Per step and group: placed allocations (new ones of the step's
evaluation with desired status `run`), stopped ones (desired status turned `stop` or `evict`),
preempted ones (the placements' `PreemptedAllocations`) and
queued ones; for failed groups the metric fields `NodesEvaluated`, `NodesFiltered`,
`NodesInPool`, `NodesAvailable`, `ClassFiltered`, `ConstraintFiltered`, `NodesExhausted`,
`ClassExhausted`, `DimensionExhausted`, `QuotaExhausted` and `CoalescedFailures` (no scores, no
`AllocationTime`). Nodes by name: exactly when `deterministic`, otherwise as a χ² homogeneity
test over runs, one observation per run (its sorted node names), against ronin runs with seeds
1…N, passing at p ≥ 0.01.

A step whose reference runs disagree on counts or metrics, or in a deterministic recording on
nodes, is unstable: printed, not judged; a recording
with no judged step fails the suite. A deviation whose scenario has no recording fails it too.

Difference fields, for `deviations.toml`: `groups.<group>.<placed|stopped|preempted|queued>`,
`failed.<group>`, `nodes`, `nodes.distribution`, `error`.
