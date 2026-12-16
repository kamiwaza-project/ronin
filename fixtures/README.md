# Fixtures

Recorded black-box behaviour of the reference Nomad 2.0.7 binary. These are facts captured by the
protocol team under the clean-room rules (`docs/spec/02-clean-room.md`, CR-2); they contain no
Nomad source code.

| Path | Contents |
|---|---|
| `api/scenarios/*.toml` | Request sequences with capture and normalisation rules |
| `api/recorded/*.json` | Normalised recordings from the reference agent |
| `sched/recorded/*.json` | Recorded scheduler scenarios for `compat-sched` (`sched/README.md`) |
| `wire/gossip/*.json` | Serf/memberlist facts observed from the reference agent (`docs/protocol/gossip.md`) |
| `wire/rpc/nomad-2.0.7/` | Raw client↔server RPC recording (`conns/NNN.c2s`, `.s2c`), a snapshot and the workload log (`docs/protocol/rpc.md`, `snapshot.md`); recorded with `spikes/codec-msgpack/capture/capture.sh` |

## Recording

```sh
fixtures/api/record.sh                           # all scenarios, each on a fresh reference agent
fixtures/api/record.sh /cache/target/rec jobs.toml   # one scenario into another directory
```

`record.sh` restarts the Nomad 2.0.7 reference agent (compose profile `reference`) before each
scenario, because state left by one scenario (e.g. a purged job's evaluations) changes later
responses. The underlying command is:

```sh
./dev cargo xtask fixtures record --target http://host.containers.internal:4646 \
    fixtures/api/scenarios/<name>.toml           # writes fixtures/api/recorded/<name>.json
```

Record twice and diff the results to check that the scenario's normalisation rules make the
recording deterministic:

```sh
./dev cargo xtask fixtures diff <first>.json <second>.json
```

## Scenario format

```toml
name = "jobs-register"                  # output file name
description = "Register a job and read it back."

[normalize]
time_keys = ["SubmitTime"]              # non-zero values become "<time>"
index_keys = ["ModifyIndex", "x-nomad-index"]   # values become "<index:N>" by ascending rank
headers = ["content-type", "x-nomad-index"]     # response headers to keep (lower case)
addresses = true                        # ip:port strings become "<addr>"
volatile_keys = ["AllocationTime"]      # values become "<volatile>" (measured, or Go map order)
volatile_patterns = ['periodic-\d+']   # matching parts of strings become "<volatile>"
# keep_uuids = true                     # otherwise UUIDs become "<uuid:N>" in order of appearance

[[step]]
name = "register"
method = "PUT"
path = "/v1/jobs"
headers = { "X-Nomad-Token" = "..." }
body = '{"Job": {}}'                     # JSON text; ${var} is substituted
expect_status = 200
capture = { eval = "/EvalID" }          # variable name -> JSON pointer into the response

[[step]]
name = "alloc-running"
path = "/v1/job/web/allocations"
wait = { pointer = "/0/ClientStatus", equals = "running" }   # repeat until it matches;
                                        # optional attempts (60) and interval_ms (500)

[[step]]
name = "evaluation"
path = "/v1/evaluation/${eval}"
```

A `stream` step reads newline-delimited JSON (`GET` only, `/v1/event/stream`). It stops once
`frames` lines other than the `{}` heartbeat have come, or after `timeout_ms`, which is no error.
The lines are recorded as `{"stream": [...]}`, and a frame's `Events` are sorted by `Topic`, `Type`
and `Key`. A status other than 200 is recorded as for any step.

```toml
[[step]]
name = "jobs"
path = "/v1/event/stream?topic=Job&index=${reg}"
path_template = true
stream = { frames = 2, timeout_ms = 1500 }   # frames is optional
```

The same scenarios replayed against ronin and compared with `fixtures diff` form the `compat-api`
suite (`docs/spec/08-testing.md` §5).
