# Scheduler

What the reference scheduler decides, as far as black-box recordings show it. The recordings are
`fixtures/sched/recorded/*.json` (schema and comparison: `fixtures/sched/README.md`), made on the
`reference-sched` cluster: one server and three clients with pinned resources
(`devenv/reference/sched-client*.hcl`). Scores, the limit iterator and other algorithm details
that no recording settles stay provisional (spec 02, CR-1; scheduler plan Q1).

## Observed (nomad 2.0.7)

### Placement

- **Binpack:** a filler job holds half of `sched-client1`. A small service job in pool `default`
  then goes to `sched-client1`, the fuller of the two equal nodes, in each of 5 runs
  (`binpack.json`).
- **System and sysbatch jobs:** one allocation per feasible node of the pool, here
  `sched-client1` and `sched-client2`. `QueuedAllocations` is `{"g": 0}` (`sysbatch.json`,
  `system-mixed.json`).
- **Destructive update:** the same job is registered again with new task `args`. The evaluation
  stops the old allocation (`DesiredStatus` `stop`, `DesiredDescription`
  `"alloc is being updated due to job update"`) and places one new allocation. Here it lands on the
  same node, because the job is pinned there (`destructive-update.json`, step `change`).

### Node pools and datacenters

- **Pool `all`:** a job in the built-in pool `all` is placed on nodes of every pool.
  - A service job in pool `all` with `Datacenters: ["dc2"]` goes to `sched-client2` (pool
    `default`). `sched-client3` (pool `edge`, no `raw_exec`) is not chosen
    (`pools-and-datacenters.json`, step `all-dc2`).
  - A system job in pool `all` runs on `sched-client1` and `sched-client2`. `sched-client3` lacks
    the driver and gets no allocation, and the evaluation has no `FailedTGAllocs` for it
    (`system-mixed.json`).
- **Datacenter globs:** `Datacenters: ["d*2"]` matches `dc2` (`pools-and-datacenters.json`, step
  `dc-glob`).
- **Nodes outside the job's datacenters are not candidates.** A job in `dc3`, which has no node,
  fails with `NodesEvaluated`, `NodesFiltered` and `NodesInPool` all 0 and `NodesAvailable: {}`.
  Pool `default` still has two nodes (`pools-and-datacenters.json`, step `dc3`).

### Failed placements (`FailedTGAllocs`)

- **Every failed placement:**
  - The evaluation is `complete`.
  - `QueuedAllocations` counts the unplaced allocations.
  - `BlockedEval` names a blocked evaluation.
  - `NodesAvailable` counts the evaluated nodes per datacenter.
- **Constraint keys:** a failed constraint is counted under `"<LTarget> <Operand> <RTarget>"`.
  - For example, `{"${meta.rack} = r9": 2}`, with `ClassFiltered` per node class
    `{"alpha": 1, "beta": 1}` (`constraints.json`, step `unsatisfiable`).
- **Missing driver:** a node without a task's driver is counted under the `ConstraintFiltered` key
  `"missing drivers"` and under its node class in `ClassFiltered`.
  - A job in pool `edge`, where `sched-client3` has no `raw_exec`, shows `NodesEvaluated: 1`,
    `NodesFiltered: 1`, `ClassFiltered: {"edge": 1}` and
    `ConstraintFiltered: {"missing drivers": 1}` (`pools-and-datacenters.json`, step `edge`).
- **`distinct_hosts`:** a node that already holds an allocation of the group is counted under the
  `ConstraintFiltered` key `"distinct_hosts"` and under its node class.
  - Count 3 on two nodes places two allocations. The third fails with `NodesEvaluated: 2`,
    `NodesFiltered: 2`, `ClassFiltered: {"alpha": 1, "beta": 1}` and
    `ConstraintFiltered: {"distinct_hosts": 2}` (`distinct-hosts.json`).
- **Exhaustion:** a job that needs 4096 MB, on nodes with 2048 MB, fails with:
  - `NodesExhausted: 2`;
  - `ClassExhausted: {"alpha": 1, "beta": 1}`;
  - `DimensionExhausted: {"memory": 2}`;
  - `NodesInPool: 2`;
  - `QueuedAllocations: {"g": 1}`.

  Source: `full-cluster.json`.

### Constraint operands

Each step of `constraints.json` places one allocation on the single node that satisfies its
constraint: `=`, `!=`, `regexp`, `version`, `set_contains` and `is_set` on client meta, and
`${node.class}`.
