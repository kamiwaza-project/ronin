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

### Conventions on every route (`conventions.toml`)

Recorded 2026-12-13. The public HTTP API overview (https://developer.hashicorp.com/nomad/api-docs) names `pretty`, gzip, the token headers and `X-Nomad-LastContact`; the details below are what the reference answers.

- **Headers on every response:** `Vary: Accept-Encoding` and `X-Nomad-Protocol: HTTP/1.1` (reads, writes, errors, status routes, compressed or not).
- **`pretty`:**
  - Any presence of the key formats the JSON (`?pretty`, `?pretty=false`), unless the value is exactly `0`. A curl session also saw `=FALSE`, `=f`, `=no`, `=00`, `=1` and `=-1` format.
  - The indent is 4 spaces and the body ends with `\n` (`[\n    "<addr>"\n]\n`, `"<addr>"\n`).
  - Text errors are unchanged. Writes are formatted too (curl session).
- **Compression:**
  - `Accept-Encoding: gzip` gives `Content-Encoding: gzip`; `deflate` gives raw DEFLATE (RFC 1951, no zlib header).
  - The highest q-value wins (`deflate, gzip;q=0.5` gives deflate).
  - `gzip;q=0`, `*` and upper-case `GZIP` are not compressed.
  - Tiny bodies and text 404s are compressed too.
- **`X-Nomad-LastContact: 0`:** on every state read, 200 or 404, plain, `stale` or blocking. It is not on status routes or writes.
- **Tokens:** without ACLs, `X-Nomad-Token`, `Authorization: Bearer …`, `Authorization: Basic …` and `?token=` are ignored; the answer is the same as without them.
- **Refused methods:** a method a known path does not take, `HEAD` and `OPTIONS` included, is 405 `Invalid method` with `text/plain; charset=utf-8`, `Vary` and `X-Nomad-Protocol`, and no `Allow` header (steps `options-jobs`, `method-refused`, `method-refused-gzip`, `head-*`). A `HEAD` answer sends no body but keeps the length of `Invalid method` (`Content-Length: 14`, 39 when gzipped; seen with curl, not in the recording).
- **Unknown paths:** an empty 404 with `Vary` only: no `Content-Type`, no `X-Nomad-Protocol`, whatever the method; gzipped when asked (steps `unknown-path`, `unknown-path-gzip`).
- **Trailing slashes (curl, not recorded, not built):** `GET /v1/job` answers 307 to `/v1/job/`, and `/v1/job/` is the read of a job with an empty ID (404 `job not found` with the read headers); `/v1/jobs/` is an unknown path.

### Differences from earlier assumptions (`followups.toml`)

Recorded 2026-12-13, for a later ronin milestone:

- A read of an empty table answers `X-Nomad-Index: 0` (`GET /v1/jobs` on a fresh agent).
- `GET /v1/evaluations?per_page=1` answers `X-Nomad-Nexttoken` in the form `<CreateIndex>.<ID>` of the next evaluation (seen as `11.<uuid>` and `12.<uuid>`). The recording marks the header `<volatile>`, because the index inside the text shifts between runs.
- `POST /v1/job/:id/evaluate` with the body `{}` is 400 `Job ID must be specified`, `{"JobID": <other>}` is 400 `JobID not same as job name`; an empty body and the path's own `JobID` evaluate.

### Lists, tokens and UUID prefixes (`lists.toml`, `conventions.toml`)

Recorded 2026-12-13:

- `/v1/evaluations`, `/v1/allocations` and `/v1/deployments` list by `CreateIndex`, then ID. Their next token is `<CreateIndex>.<ID>` of the first item of the next page; a token built that way selects exactly that item onward. With `reverse=true` the list runs downward from the token, the token itself included. A token's index is compared as a number (`100000.a` gives `[]`), a token without `.` starts at that index, and a token that is no number (`x`) gives `[]` with 200. `/v1/job/:id/deployments` lists by ID (seen with `curl`; not recordable deterministically).
- On those three lists and `/v1/nodes`, `prefix` is a UUID prefix with hyphens dropped. An odd number of digits is 500 `<lead>index error: Input (without hyphens) must be even length`; then a non-hex character is 500 `<lead>index error: Invalid UUID: encoding/hex: invalid byte: U+0078 'x'`. The lead is `eval lookup failed: `, `alloc lookup failed: `, `node lookup failed: `, and empty for deployments. `xyz` gives the length error. `/v1/jobs?prefix=` is a plain string prefix.

### Trailing slashes (`conventions.toml`)

- `/v1/job`, `/v1/node`, `/v1/allocation`, `/v1/evaluation` and `/v1/deployment` are 307 to the same path with `/` appended, the query kept (`Location: /v1/job/?pretty`). A `GET` carries `text/html; charset=utf-8` and `<a href="/v1/job/">Temporary Redirect</a>.` plus `\n\n`; a `PUT` carries no content type and no body.
- `<prefix>/` reads the ID `""`: job 404 `job not found` (read headers); node 500 `missing node ID`; deployment 500 `missing deployment ID`; allocation 500 `alloc lookup failed: index error: UUID must be 36 characters`; evaluation 500 `failed to lookup eval: eval lookup failed: index error: UUID must be 36 characters`.

### Deployments (`deployments.toml`)

Recorded 2026-12-13 with a service job of `Count: 2`, `Canary: 1`, `HealthCheck: task_states`, `MinHealthyTime: 1s`, through four versions. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/deployments.

- `GET /v1/deployment/:id` answers the deployment with the read headers; a missing one is 404 `deployment not found`. `GET /v1/deployment/allocations/:id` answers allocation stubs; a missing deployment gives `[]`. `GET /v1/deployments` takes `prefix`, `per_page`, `next_token`, `reverse` as above.
- Statuses and descriptions seen: `running` "Deployment is running but requires manual promotion" (canaries waiting), `running` "Deployment is running" (after a resume), `paused` "Deployment is paused", `successful` "Deployment completed successfully", `failed` "Failed due to unhealthy allocations", `failed` "Deployment marked as failed", with ` - rolling back to job version N` on an auto-revert.
- Writes answer `{"DeploymentModifyIndex", "EvalCreateIndex", "EvalID", "Index", "RevertedJobVersion"}` with `X-Nomad-Index` = `Index`. Body checks: no `DeploymentID` is 400 `DeploymentID must be specified`, another one 400 `Deployment ID does not match`, a body that is not JSON 400 with the Go decoder's text.
- `pause`: `Pause: true` writes `paused` without an evaluation (`EvalID ""`, `EvalCreateIndex 0`); pausing again writes again. `Pause: false` writes `running` "Deployment is running" with an evaluation.
- `promote`: `All: true` promotes the canaries, also while paused (the status stays `paused`); no `All` and no `Groups`, or only unknown `Groups`, still write (new index, an evaluation) and promote nothing.
- `fail` writes `failed` "Deployment marked as failed" with an evaluation; with `AutoRevert`, `RevertedJobVersion` names the version rolled back to and the description says so.
- `allocation-health` with the canary in `UnhealthyAllocationIDs` fails the deployment ("Failed due to unhealthy allocations", `UnhealthyAllocs 1`); an unknown allocation is 500 `unknown alloc "<id>"`.
- `unblock` of a running deployment that is not multiregion answers every field zero with `X-Nomad-Index: 0`.
- Errors: an unknown deployment is 500 `deployment not found` (fail, unblock); a terminal one 500 `can't promote terminal deployment`, `can't pause terminal deployment`, `can't fail terminal deployment`, `can't unblock terminal deployment`.

### Ordering

- With two allocations of one job (one stopped, one replacement), `GET /v1/job/:id/allocations` listed them in an order matching both ascending ID and ascending create index. *Open:* which key defines the order of a job's allocations and evaluations. The global lists are recorded above.

### Node pools (`node_pools.toml`)

Recorded 2026-12-14. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/node-pools.

- A fresh agent has `all` and `default` at index 1 (`Hash: null`, `NodeIdentityTTL` 24 h). The list is by name; `prefix` is plain; the next token is a name.
- `GET /v1/node/pool/:name` is 404 `node pool not found`; `/jobs` and `/nodes` of an unknown pool are `[]`.
- Upserts (`PUT`/`POST /v1/node/pools` and `/v1/node/pool/:name`, the pool as the body) answer 200 with an empty body and the index; an update keeps `CreateIndex`; a user pool has a `Hash` whose derivation is not observable.
- Errors: path and body names differ: 400 `Node pool name does not match request path`; a name outside `^[a-zA-Z0-9-_]{1,128}$`: 400 `invalid node pool "<name>": 1 error occurred:` with `invalid name "<name>", must match regex ^[a-zA-Z0-9-_]{1,128}$`; writing `all` or `default`: 400 `modifying node pool "<name>" is not allowed`.
- Deletes: an unknown pool: 500 `node pool <name> not found`; `all`: 500 `deleting node pool "all" is not allowed`; a pool with non-terminal jobs and/or nodes: 500, a multierror of `node pool "<name>" has non-terminal jobs in regions: [global]` and `... has nodes in regions: [global]`.

### Node drain and purge (`node_drain.toml`)

Recorded 2026-12-14 with the reference's client. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/nodes.

- Drain answers `{EvalCreateIndex, EvalIDs, Index, NodeModifyIndex}`. Setting a drain makes the node `ineligible`, sets `DrainStrategy` and `LastDrain` (`AccessorID: "token:acls-disabled"`, `Status: "draining"`), appends `Node drain strategy set`, and writes no evaluation. The drainer marks allocations `Migrate` ("alloc is being migrated"); on completion `LastDrain.Status` is `complete`, the node stays `ineligible`, and `Node drain complete` is appended (`deadline_reached: "true"` when the deadline ended it).
- `MarkEligible: true` makes the node `eligible` (also after a completed drain, `LastDrain` unchanged); `EvalIDs` names `node-update` evaluations of jobs with non-terminal allocations on the node (`null` if none) and `EvalCreateIndex` is the index plus one. `{}` on a node not draining writes and changes nothing.
- Purge answers a node update response with `EvalIDs` and `EvalCreateIndex` the index plus one; the node is then 404 `node not found`.
- A node ID that is not 36 characters is 500 `node lookup failed: index error: UUID must be 36 characters` on drain, purge and eligibility; an unknown full ID is 500 `node not found` on drain and purge.
- Canceling a running drain (`DrainSpec: null`) sets `LastDrain.Status: "canceled"` and appends `Node drain disabled` (seen with `curl`; racing the drainer, not recorded).

### Namespaces (`namespaces.toml`)

Recorded 2026-12-14. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/namespaces.

- A fresh agent has `default` ("Default shared namespace") at index 1, with a `Hash` whose derivation is not observable and `null` configuration fields. The list is by name, `prefix` is plain, and `per_page` is ignored (no token). A read answers at the namespace's `ModifyIndex`; a missing one is 404 `Namespace not found`; `GET /v1/namespace` is the 405 `Invalid method`.
- Upserts (`PUT`/`POST /v1/namespace` and `/v1/namespace/:name`) answer 200 with an empty body; `default` can be updated. Errors: another name in the path: 400 `Namespace name does not match request path`; a name outside `^[a-zA-Z0-9-]{1,128}$` (no `_`, not empty): **500** `Invalid namespace "<name>": 1 error occurred:` with `invalid name "<name>". Must match regex ^[a-zA-Z0-9-]{1,128}$`; a quota: 500 `namespace "<name>" using non-existent quota "<quota>"`.
- Deletes: `default`: 500 `can not delete default namespace`; unknown: 500 `namespace not found`; with non-terminal jobs: 500, the multierror `namespace "<name>" has non-terminal jobs in regions: [global]`; after the job's purge it deletes.
- Jobs: a nonexistent namespace (body or query) is 500, the multierror `job "<id>" is in nonexistent namespace "<ns>"`; a nonexistent node pool is 500, the multierror `job "<id>" is in nonexistent node pool "<pool>"`. An explicit `?namespace=` wins over `Job.Namespace`. Reads in a nonexistent namespace answer as for an empty one.

## Covered routes

| Group | Routes recorded |
|---|---|
| Jobs (`jobs.toml`) | `PUT /v1/jobs` (valid, invalid), `GET /v1/jobs` (+`prefix`), `GET /v1/job/:id` (+missing), `/versions`, `/summary`, `/evaluations`, `/deployment`, `/allocations`, `POST /v1/job/:id/plan` (diff), `DELETE /v1/job/:id` (stop, `?purge=true`) |
| Allocations (`allocations.toml`) | `GET /v1/allocations` (+`resources`, `prefix`), `GET /v1/allocation/:id` (+missing), `POST /v1/allocation/:id/stop` |
| Nodes (`nodes.toml`) | `GET /v1/nodes` (+`resources`), `GET /v1/node/:id` (+missing), `/allocations`, `POST /v1/node/:id/eligibility` (both values, invalid) |
| Evaluations (`evaluations.toml`) | `GET /v1/evaluation/:id` (+`related`, missing), `/allocations`, `GET /v1/evaluations` (+`filter`), `/count`, `POST /v1/job/:id/evaluate` |
| Status (`example-status.toml`) | `/v1/status/leader`, `/v1/status/peers` |
| Conventions (`conventions.toml`) | `pretty`, gzip and deflate, LastContact, the shared headers, tokens, `HEAD`, refused methods and unknown paths, trailing-slash redirects, UUID prefixes, `unblock` of an unknown deployment |
| Follow-ups (`followups.toml`) | the empty-table index, the evaluations next token, `evaluate` with a body |
| Lists (`lists.toml`) | `GET /v1/evaluations` and `/v1/allocations`: order, `per_page`, `next_token`, `reverse`, malformed tokens |
| Namespaces (`namespaces.toml`) | `GET /v1/namespaces` (+`prefix`, `per_page`), `GET /v1/namespace/:name` (+missing), upserts by both routes, the write errors, deletes and their errors, jobs in missing namespaces and pools, the namespace query |
| Node pools (`node_pools.toml`) | `GET /v1/node/pools` (+`prefix`, `per_page`), `GET /v1/node/pool/:name` (+missing), `/jobs`, `/nodes`, upserts by both routes, the write errors, deletes and their errors |
| Node drain (`node_drain.toml`) | `POST /v1/node/:id/drain` (deadline, none, `{}`, `MarkEligible`, errors), eligibility with a short ID, `PUT /v1/node/:id/purge` (+errors) |
| Deployments (`deployments.toml`) | `GET /v1/deployments` (+`per_page`, `next_token`, `reverse`), `GET /v1/deployment/:id` (+missing), `/v1/deployment/allocations/:id` (+missing), `POST /v1/deployment/pause`, `promote`, `fail`, `allocation-health`, `unblock` (and their errors) |

## Open items (Phase 1)

- Blocking queries (`index`, `wait`), ACL tokens with ACLs enabled, namespaces, and the order of a job's evaluations and allocations.
- The remaining route groups (variables, services, ACL, operator, agent, client FS/logs/exec, event stream); multiregion deployments.
