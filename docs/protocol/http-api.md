# HTTP API

Status: Phase 0 baseline for jobs, allocations, nodes and evaluations. The other route groups follow in Phase 1 in the same form: scenario, recording, then this document.

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Nomad API documentation, https://developer.hashicorp.com/nomad/api-docs (jobs, json-jobs, allocations, nodes, evaluations, status) | public docs | Routes, parameters, request bodies; the scenarios cite their page |
| Recordings of the Nomad 2.0.7 reference agent: `fixtures/api/recorded/*.json`, made by `fixtures/api/record.sh` from `fixtures/api/scenarios/*.toml` | observed | Everything under "Observed" |

Response field sets, names and values are in the recordings, which are the reference for `compat-api` (spec 08 §5). This document records the conventions they share and the behaviour that is easy to get wrong.

## Recording procedure

- Each scenario runs against a **fresh** reference agent (`record.sh` restarts the compose service), because purged jobs leave evaluations behind that change later responses and index ranks.
- The agent's hostname is fixed (`nomad-reference`) so node names are stable.
- Normalisation per scenario: time keys become `<time>`, index keys become `<index:N>` by rank, UUIDs become `<uuid:N>` by first appearance, and `ip:port` strings become `<addr>`. `volatile_keys` become `<volatile>`; they cover measured durations (`AllocationTime`) and values that follow Go map order (`os.signals`, and `ComputedClass`, which hashes it).
- Steps that depend on asynchronous work (evaluation complete, allocation running) wait for that state, and only the final response is recorded.
- Every scenario was recorded twice on fresh agents and the recordings compared equal (`cargo xtask fixtures diff`).

## Observed conventions (Nomad 2.0.7)

### Success responses

- `Content-Type: application/json` on every success response, including writes.
- **Reads** carry `X-Nomad-Index` and `X-Nomad-KnownLeader: true` headers.
- **Writes** (`PUT /v1/jobs`, `DELETE /v1/job/:id`, `POST …/evaluate`, `…/plan`, `…/eligibility`, `…/stop`) carry `X-Nomad-Index` but no `X-Nomad-KnownLeader` header. Their JSON body includes the query metadata as fields: `Index`, `KnownLeader`, `LastContact`, `NextToken`, plus the write's own fields (`EvalID`, `EvalCreateIndex`, `JobModifyIndex`, `Warnings`, …).
- `GET /v1/status/leader` and `/v1/status/peers` have no `X-Nomad-Index`.
- **List endpoints return stubs**, not full objects. Observed top-level key counts: job stub 19, allocation stub 26 (27 with `?resources=true`), evaluation 16, node stub 16 (18 with `?resources=true`).
- `GET /v1/job/:id/versions` returns an object `{Versions, Diffs, Index, KnownLeader, LastContact, NextToken}`, not a bare array.
- `GET /v1/evaluations/count` returns `{Count, Index, KnownLeader, LastContact, NextToken}`.

### Encoding

- The JSON uses the same struct field names and omitempty rules as the msgpack wire (`docs/protocol/schema/`).
- A zero `time.Time` is `null`; set times are RFC 3339 strings with nanoseconds.
- Some fields exist only in the JSON. The node's `Drain` boolean is absent from the msgpack node. Others exist only in msgpack: the CPU topology's `BusAssociativity` is absent from the node JSON. The schema marks them with `only`.

### Errors

- Errors are `Content-Type: text/plain; charset=utf-8` with a short message as the body, not JSON.
- **Not found** is 404 with `job not found`, `alloc not found`, `eval not found` or `node not found`. A 404 from a read still carries `X-Nomad-Index` and `X-Nomad-KnownLeader`.
- **Validation errors are 500**, not 400, and carry no index headers:
  - job without task groups: `1 error occurred:\n\t* Missing job task groups\n\n` (Go multierror format);
  - node eligibility `"maybe"`: `invalid scheduling eligibility "maybe"`.

### Ordering

- With two allocations of one job (one stopped, one replacement), `GET /v1/job/:id/allocations` listed them in an order matching both ascending ID and ascending create index. *Open:* which key defines list order. Scenarios avoid recording lists whose order is not pinned.

## Covered routes

| Group | Routes recorded |
|---|---|
| Jobs (`jobs.toml`) | `PUT /v1/jobs` (valid, invalid), `GET /v1/jobs` (+`prefix`), `GET /v1/job/:id` (+missing), `/versions`, `/summary`, `/evaluations`, `/deployment`, `/allocations`, `POST /v1/job/:id/plan` (diff), `DELETE /v1/job/:id` (stop, `?purge=true`) |
| Allocations (`allocations.toml`) | `GET /v1/allocations` (+`resources`, `prefix`), `GET /v1/allocation/:id` (+missing), `POST /v1/allocation/:id/stop` |
| Nodes (`nodes.toml`) | `GET /v1/nodes` (+`resources`), `GET /v1/node/:id` (+missing), `/allocations`, `POST /v1/node/:id/eligibility` (both values, invalid) |
| Evaluations (`evaluations.toml`) | `GET /v1/evaluation/:id` (+`related`, missing), `/allocations`, `GET /v1/evaluations` (+`filter`), `/count`, `POST /v1/job/:id/evaluate` |
| Status (`example-status.toml`) | `/v1/status/leader`, `/v1/status/peers` |

## Open items (Phase 1)

- Blocking queries (`index`, `wait`), stale reads, ACL tokens and namespaces, pagination (`per_page`, `next_token`).
- The remaining route groups (deployments, variables, services, ACL, operator, agent, client FS/logs/exec, event stream).
- List ordering rules.
