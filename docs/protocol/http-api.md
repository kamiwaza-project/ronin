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
- **Repeated headers** (observed on the 2.0.7 reference, 2026-12-19): a response header sent on several lines is recorded as one value, its lines joined with `", "` in the order received, as an HTTP client may combine them (`vary: "Accept-Encoding, Origin"`). The replay reads ronin's answers the same way. Recordings made before 2026-12-19 keep the last line only until they are re-recorded; `variables` and `events` were re-recorded that day, and `conventions`, `system` and `backlog-client` on 2026-12-20 (`conventions` unchanged: its routes send one `Vary` line).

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

- **Headers on every response:** `Vary: Accept-Encoding` and `X-Nomad-Protocol: HTTP/1.1` (reads, writes, errors, status routes, compressed or not). The variables routes add a second `Vary: Origin` line (see Variables).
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
- The evaluation `evaluate` writes, and its answer, carry the job's `ModifyIndex` as `JobModifyIndex`, so a status change of the job counts (`events.json` index 8, after the job turned `running` at 5; `evaluations.json` `force-evaluate`).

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

### Variables (`variables.toml`)

Recorded 2026-12-14. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/variables. The size limit and the lock expiry time were observed with `curl` on the same day; they are not in the recording.

- Reads: `GET /v1/vars` lists metadata (no `Items`) by namespace, then path, at the variables table's index (1 on a fresh agent). `prefix` is plain; `namespace=*` lists all. `per_page` answers `X-Nomad-Nexttoken: <namespace>.<path>` of the next page's first entry, and `next_token` starts at that entry. `GET /v1/var/:path` answers the variable with `Items` and `Lock` at its `ModifyIndex`; a missing one is 404 `variable not found` at the table's index; `GET /v1/var/` is 400 `missing variable path` (no index header).
- `filter` on a page that has entries fails for every selector: 400 `failed to read result page: error finding value in datum: /<a>/<b> at part 0: couldn't find key: struct field with name "<a>"`. On an empty page it answers `[]`. A filter that does not parse is 400 `failed to create result paginator: failed to read filter expression: <parser text>`.
- Writes: `PUT /v1/var/:path` with `{"Items": {…}}` answers 200 with the written variable and the index. The path is the URL's; a body `Path` is ignored. An update keeps `CreateIndex`. A namespace that does not exist is accepted. The body's `Namespace` wins over the `namespace` query; `namespace=*` is 400 `RPC Error:: 400,can not target wildcard ("*")namespace`, index 0. The body is read as Go's `json.Decoder` reads it: the first value only; an empty body is 400 `Request body is empty`, a truncated one `unexpected EOF`; field names match without case; a `null` item is `""`. A `cas` that is no `uint64`: 400 `can not parse cas: strconv.ParseUint: parsing "<cas>": invalid syntax`; `cas` with a lock operation: 400 `CAS can't be used with lock operations`. (These were observed with `curl`.) `Items` missing or empty: 400 `variable missing required Items object`; a non-string item or a body that is not JSON: 400 with Go's decoder text (no index header). The key and value lengths together over 65536 bytes: 400 `RPC Error:: 400,variables are limited to 64KiB in total size`, index 0. The reference reads a write body of any size and answers this refusal, never a 413: recorded for a body of 1 MiB + 1 byte (`over-one-mib`, 2026-12-20), and bodies up to 256 MiB were answered alike by `curl`. ronin reads at most 1 MiB and answers the same refusal for any larger body, before its other checks: a malformed body, `namespace=*`, a `cas` that is no number and the rest (its own limit, provisional). Three answers come before it, in this order (ronin's own, unrecorded): the path extractor's rejection (a path that does not percent-decode), the query extractor's rejection (a query string ronin cannot deserialize; a repeated parameter such as `?cas=1&cas=2` gets axum's query rejection), and the `//` redirect. The extractors run before the handler, so the query rejection wins over the redirect (`PUT /v1/var//a?cas=1&cas=2` is the rejection, not the 307). That a larger body whose items are small would be read by the reference is inferred from the bodies above, not observed.
- Paths: alphanumerics, `~`, `_`, `-` and `/` (a trailing `/` names its own path). Anything else (`.`, also as `%2E`, `@`): 400 `RPC Error:: 400,invalid path "<path>"`, index 0. Under `nomad/` only `nomad/jobs` and `nomad/job-templates` and below: otherwise 400 `RPC Error:: 400,only paths at "nomad/jobs" or "nomad/job-templates" and below are valid paths under the top-level "nomad" directory`. `a//b` is a 307 to the collapsed path; percent-encoded slashes are kept (`a%2F%2Fb` is the path `a//b`, `%2F` the path `/`). The path is quoted as Go's `%q` quotes it (`"a\x00b"`, `"a\nb"`, `"ä"`), and its check comes after the body's. A numeric `TTL` beyond 24 h (also `1e20`) is the TTL bounds error. (Observed with `curl`.)
- Check-and-set (`?cas=N`): a match writes; `cas=0` creates. A mismatch is 409, `Content-Type: text/plain`, the current variable as JSON at its index; on a missing variable the zero body `{CreateIndex: 0, CreateTime: 0, ModifyIndex: 0, ModifyTime: 0, Namespace, Path}` at index 0. `DELETE /v1/var/:path` is 204 with a new index, also for a missing path; its `cas` follows the same rules.
- Locks: `?lock-acquire` writes the body's `Items` (none is allowed) and a lock `{TTL, LockDelay, ID}`; `TTL` and `LockDelay` default to `15s` when missing or zero and are written back in Go's duration form (`1h0m0s`). A `TTL` outside 10 s–24 h is 400, the multierror `TTL must be between 10 seconds and 24 hours` with `RPC Error:: 400,` in front, index 0; one that does not parse is 400 `time: invalid duration "<text>"`. An acquire on a locked variable, a release with another ID: 409 zero body, no index header. A plain write or delete on a locked variable: 409 zero body, index 0. `?lock-renew` with the lock's ID answers the variable without `Items` and without an index (nothing is written); another ID: 409 `attempting to modify locked variable`; no lock: 409 `variable doesn't hold a lock`; no variable: 404 `variable doesn't exist`. `?lock-release` with `Items`: 400 `RPC Error:: 400,lock release operation doesn't take variable items`, index 0; with the ID: 200, the variable without `Items` or `Lock`; no lock: 500 `variable doesn't hold a lock`, index 0; no variable: 500 `variable doesn't exist`, index 0. An answer omits `Items` when there are none.
- Expiry: a lock not renewed is cleared about 2 × `TTL` + `LockDelay` after its acquire or renew (observed 21 s, 25 s and 31 s for 10 s/1 s, 10 s/5 s and 15 s/1 s). An acquire right after it succeeds.
- Deleting a namespace that holds variables is 500, the multierror `namespace "<name>" has variables associated with it in regions: [global]`.
- **`Vary`** (observed on the 2.0.7 reference, 2026-12-19, and recorded that day): every `/v1/vars` and `/v1/var/...` answer, `GET`, `PUT` and `DELETE`, success or error (400, 404, 409, 500), carries two `Vary` lines, `Accept-Encoding` and then `Origin`, and compresses under `Accept-Encoding: gzip` like any other answer (a `PUT` 200, a `DELETE` 204, a 400 for a bad body, a 409 for `cas`). The 307 for a path with `//` is the exception: it carries `Vary: Accept-Encoding` only (recorded step `path-double-slash`). A method the routes do not take is 405 `Invalid method` with both `Vary` lines (recorded `list-delete`, `DELETE /v1/vars`, 2026-12-20; ronin answers other methods, such as `POST /v1/var/:path`, the same way, provisional: no recording shows them). This replaces the earlier reading of a single `Vary: Origin` on writes, which was the recorder keeping only the last of the two lines.
- **A trailing `/`** (same day): a path ending in `/` is a variable of its own, with no redirect and no trimming. `PUT /v1/var/a/b/` is 200, the list shows `a/b/` next to `a/d`, and `GET /v1/var/a/d/` is 404.

### Operator and agent (`operator.toml`, `agent.toml`)

Recorded 2026-12-15. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/operator/scheduler, https://developer.hashicorp.com/nomad/api-docs/agent, https://developer.hashicorp.com/nomad/api-docs/regions.

- `GET /v1/operator/scheduler/configuration`: `{Index, KnownLeader, LastContact, NextToken: "", SchedulerConfig}` with the read headers, at the configuration's `ModifyIndex`. A fresh agent has `binpack`, `NodeLimitForFeasibilityChecks: 0`, preemption for system jobs only, everything else false. It does not block: `index` and `wait` are ignored (timed with `curl` after the H15 review; the public docs say "Blocking Queries: NO").
- `PUT` or `POST` replace the whole configuration (a field left out is its zero value) and answer `{"Index", "Updated": true}` with `X-Nomad-Index` only; `CreateIndex` stays. `cas` with another `ModifyIndex` changes nothing and answers `Updated: false`, yet at a new index. `SchedulerAlgorithm: ""` stores `binpack`; another unknown value is 400 `invalid scheduler algorithm: <value>`. Body errors are 400 `Error parsing scheduler config: <Go decoder text>` (`Request body is empty`; `json: cannot unmarshal number -1 into Go struct field .NodeLimitForFeasibilityChecks of type uint`; `… .PauseEvalBroker of type bool`); a bad `cas` is 400 `Error parsing cas value: strconv.ParseUint: parsing "abc": invalid syntax`. `DELETE` is the 405. ronin stores `NodeLimitForFeasibilityChecks` as a signed 64-bit number: a limit above it (Go's `uint` takes up to 2^64−1) reads back as 9223372036854775807. Field names match as Go's decoder folds them (ASCII case, the long s, the Kelvin sign; provisional). `RejectJobRegistration: true` does not refuse registrations while ACLs are disabled (observed with `curl`).
- `GET /v1/regions` answers `["global"]` without index headers.
- `GET /v1/agent/health`: `{"client": {"message": "ok", "ok": true}, "server": {…}}`; `?type=server` or `client` only that part, another type `{}`. `GET /v1/agent/servers`: the servers' RPC addresses. `GET /v1/agent/members`: `{Members, ServerDC, ServerName, ServerRegion}`, each member with Serf's numbers and the tags `build` (`2.0.7`), `bootstrap`, `dc`, `expect`, `id`, `port`, `raft_vsn`, `region`, `revision`, `role`, `rpc_addr`, `vsn`. `GET /v1/agent/self`: `{config, member, stats}`; `stats` has `nomad`, `raft`, `client` and `runtime`, all values strings; `config` is the agent configuration. None of these carries an index header. `agent.toml` is recorded for its shape: compat-api does not replay it.

### Snapshot, Raft and autopilot (`snapshot.toml`, `raft.toml`)

Recorded 2026-12-16. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/operator/snapshot, https://developer.hashicorp.com/nomad/api-docs/operator/raft, https://developer.hashicorp.com/nomad/api-docs/operator/autopilot. `raft.toml` is recorded against the dev agent (`reference`), `snapshot.toml` against a 2.0.7 server without `-dev` (`reference-server`, `profile` in the scenario).

- **The 2.0.7 dev agent cannot snapshot** (observed with `curl`): `GET /v1/operator/snapshot` is 500 `failed to open snapshot: open is not supported:`, and a `PUT` of a valid archive makes the agent panic (`failed to restore snapshot: failed to open snapshot discard`). ronin's dev agent snapshots like the server without `-dev` (jobs HTTP API plan Q99).
- `GET /v1/operator/snapshot` (and `?stale`): 200 with the archive (§1 of `snapshot.md`), `Content-Type: application/x-gzip`, `Digest: sha-256=<base64 of the archive's SHA-256>`, no index headers. With `Accept-Encoding: gzip` the archive is gzipped once more, without `Content-Type`; `Digest` stays the inner archive's. `DELETE` is 405 `Invalid method`.
- `PUT` or `POST /v1/operator/snapshot` restores: 200 with an empty body and no `Content-Type`. Errors are 500 `failed to restore from snapshot: ` followed by `failed to decompress snapshot: EOF` (empty body), `… unexpected EOF` (shorter than a gzip header), `… gzip: invalid header` (not gzip), `failed to read snapshot file: failed reading snapshot: unexpected EOF` (gzip, not tar), `failed to read snapshot file: failed checking integrity of snapshot: hash check failed for "state.bin"`, or `… file missing for "meta.json"` (no `SHA256SUMS`). ronin also refuses a snapshot whose `state.bin` is larger than 4 GiB, or whose other archive members are larger than 1 MiB (`kiyome_snapshot::Limits::DEFAULT`), with `… is larger than the limit of <n> bytes` (provisional, not in the reference). This is a ronin limit that Nomad does not have: a Go Nomad snapshot over 4 GiB cannot be migrated (SNAP-001). ronin streams the request body into `read_archive_with_limits`, which also caps the whole decompressed archive, and never buffers it whole; an upload cut off midway is `… failed to decompress snapshot: unexpected EOF` (provisional, unrecorded). Decoding also refuses a `state.bin` that holds more records than one per 16 bytes of its length, with `… snapshot state.bin holds more records than the limit of <n>` (provisional; the smallest recorded Nomad 2.0.7 record takes 18 bytes, the capture averages about 1100). This caps how many top-level records are decoded. A declared collection length larger than the remaining input cannot force a huge allocation: kiyome-codec (v0.5.0) caps pre-allocation by the remaining input, and the record fails as truncated. It does not bound decoded memory: empty maps nested in one record and records of 16 bytes or more with distinct IDs still decode into default-filled objects, about 768 times their size for a job's empty task groups and about 1535 times for nested tasks (measured), against the 4 GiB `state.bin` limit. Follow-up: one absolute element cap shared across the whole `state.bin` (kiyome-codec's shared `kiyome_codec::Budget`, spent across the partial decodes with `from_slice_partial_budget`; a failed call keeps its charge, so clone the budget to retry), calibrated on a real large snapshot first, due before ACLs land or before a non-loopback default bind. Restores run one at a time: one that arrives while another runs waits for it (provisional, unrecorded). Follow-up: a stalled upload holds the restore lock indefinitely, because ronin's HTTP server runs no read or idle timer; a per-restore deadline is still to come. A stalled restore also hangs the agent's graceful stop. The fix is due before ACLs land or before a non-loopback default bind.
- After a restore the tables answer the snapshot's indexes (an empty table 0), while the next write lands above both the old index and the snapshot's. The Raft configuration is the running server's, not the snapshot's. The autopilot configuration is never in a snapshot: after every restore it is the default again, at a new index. Restoring the 2.0.7 capture snapshot serves its jobs, versions, summaries, nodes, pools, namespaces, evaluations, allocations, deployments and scheduler configuration as stored.
- ronin keeps record kinds it does not model opaque and writes them back on save. Encrypted variables (kind 22) are among them: until the keyring milestone, `/v1/vars` lists nothing after a restore, and the dev agent's own variables (held decrypted) are neither saved nor kept by a restore (plan Q106).
- `GET /v1/operator/raft/configuration`: `{"Index": 0, "Servers": [{"Address", "ID", "Leader", "Node": "<node>.<region>", "RaftProtocol": "3", "Voter"}]}`, no index headers, does not block; `PUT` is 405 with an empty body.
- `DELETE /v1/operator/raft/peer`: 400 `Must specify the peer's ID to remove` without `id`; 400 `Removing a peer by address is not supported in the current raft protocol version` with any `address`; 500 `id "<id>" was not found in the Raft configuration`; the single server's own ID is 500 `need at least one voter in configuration: {[]}` and changes nothing. `GET`, `POST` and `PUT` are 404 `Invalid method`.
- `PUT` or `POST /v1/operator/raft/transfer-leadership`: 400 `must specify id or address`, `must specify either id or address`, `id must be a uuid: uuid string is wrong length`, `id must be a uuid: encoding/hex: invalid byte: U+007A 'z'`, `id "<id>" was not found in the Raft configuration` (IDs compare exactly: upper case is unknown), `address "<a>" was not found in the Raft configuration`; to itself 200 `{"Err": null, "From": {"Address", "ID"}, "Noop": true, "To": {…}}`. `GET` is 405 `Invalid method`.
- `GET /v1/operator/autopilot/configuration`: the bare configuration (`LastContactThreshold` and `ServerStabilizationTime` as Go durations, `CleanupDeadServers`, `MaxTrailingLogs`, `MinQuorum`, the three Enterprise booleans, `CreateIndex`, `ModifyIndex`), no index headers, does not block. Fresh: `200ms`, `10s`, `true`, `250`, `0`, the rest false.
- `PUT` replaces it whole (a missing field is zero, a `null` field leaves the value an earlier duplicate key gave (Go docs); a `null` body writes all zeros; negative and fractional durations such as `-5s` and `1.5h` are kept) and answers the bare `true`, or `false` on a `cas` mismatch, which still takes an index; no index header. Field names fold case as Go's decoder does. Body errors are 400 `Error parsing autopilot config: <Go decoder text>` (`Request body is empty`; `json: cannot unmarshal number into Go struct field .LastContactThreshold of type string`; `json: cannot unmarshal number -1 into Go struct field .MaxTrailingLogs of type uint64`; `json: cannot unmarshal array into Go value of type struct { LastContactThreshold string; ServerStabilizationTime string; *api.Alias }`; `time: invalid duration "x"`; `time: missing unit in duration "300"`). `POST` and `DELETE` are 404 `Invalid method`.
- `GET /v1/operator/autopilot/health`: `{FailureTolerance, Healthy, Leader, Servers: [{Address, Healthy, ID, LastContact: "0s", LastIndex, LastTerm, Leader, Name, SerfStatus: "alive", StableSince, Version: "2.0.7", Voter}], Voters}`, no index headers. `/v1/operator/autopilot/state` is 404 with an empty body.

### Metrics (`metrics.toml`)

Recorded 2026-12-16. Route: https://developer.hashicorp.com/nomad/api-docs/metrics; names: https://developer.hashicorp.com/nomad/docs/reference/metrics.

- `GET /v1/metrics`: 200 `application/json`, no index or leader headers, does not block. The body has the keys `Counters`, `Gauges`, `Points`, `PrecisionGauges`, `Samples`, `Timestamp` in that order; `Timestamp` is the start of the current 10-second interval in Go's `time.String` form (`2026-12-16 09:36:30 +0000 UTC`). Gauges are `{Labels, Name, Value}`, sorted by name, `Value` a float, server gauges labelled `{"host": <node name>}`; counters and samples are `{Count, Labels, Max, Mean, Min, Name, Rate, Stddev, Sum}`.
- A fresh agent's server gauges: `nomad.nomad.broker.total_{cancelable,pending,ready,unacked,waiting}`, `nomad.nomad.blocked_evals.total_{blocked,escaped,quota_limit}`, `nomad.nomad.job_status.{dead,pending,running}` and `nomad.nomad.plan.queue_depth` at 0, `nomad.raft.peers` and `nomad.nomad.autopilot.healthy` at 1, `nomad.nomad.autopilot.failure_tolerance` at 0. The reference also reports Go runtime, Raft, gossip, RPC and client metrics; the recording compares only these fifteen.
- `?format=prometheus` (exactly; `PROMETHEUS`, `Prometheus`, `format=` and other values answer JSON; of a repeated `format` the first value decides): `text/plain; version=0.0.4; charset=utf-8; escaping=underscores`, each family as `# HELP n n` / `# TYPE n gauge` / `n{host="<node>"} <value>` with `_` for `.`, sorted by name. The reference adds the Go client's `go_*` and `process_*` families; ronin does not.
- `PUT` and `POST` are 405 `Invalid method`.

### Event stream (`events.toml`)

Recorded 2026-12-16 (plan H18, Q111–Q115). Route, topics, event types and parameters: https://developer.hashicorp.com/nomad/api-docs/events. The rest was observed black-box; the edge cases of the errors, `index`, `namespace` and `topic` below were observed with `curl` on the same day (plan Task 88) and are not in the recording. The recorder reads the stream until a timeout and records each line, sorting a frame's events by `(Topic, Type, Key)`. Object key order was observed with `curl`, but the recording does not keep it.

Re-recorded 2026-12-19 with the edge steps `index-not-a-number-gzip` (a gzipped 400), `index-out-of-range`, `index-plus` and `head` (a 405 with an empty body). The dev reference's client registers its node again once during a recording, at a step that varies between runs. Its `Node` frame is outside the topics the scenario reads, but an evaluation scheduled after it carries its index as `SnapshotIndex`, so `SnapshotIndex` is volatile in `events.toml`, and `newest` is read right after the last variable write, before that frame can be the newest one.

- **The answer.** `GET /v1/event/stream` answers 200 with `Content-Type: application/json`, `Cache-Control: no-cache` and `Vary: Accept-Encoding`, and no index or leader headers. The reference sends `Connection: close` with no `Content-Length` and no chunking: the body runs until the connection closes. The body is newline-delimited JSON. The first line is `{}`, and a `{}` heartbeat follows every 30 s from when the connection opened. `gzip` and `pretty` change nothing, and the stream has no `X-Nomad-Protocol`. `PUT`, `POST`, `DELETE`, `HEAD` and `OPTIONS` are 405 `Invalid method` (`HEAD` with `Content-Length: 14`). The errors follow the shared conventions: every 400 and 405 carries `X-Nomad-Protocol` and `Vary`, and a 400 is gzipped under `Accept-Encoding: gzip`.
- **A frame.** A frame is the line `{"Events":[…],"Index":n}`. An event is `{FilterKeys, Index, Key, Namespace, Payload, Topic, Type}`, and every event carries its frame's `Index`. There is mostly one frame per Raft index. A job registration or deregistration (register, periodic force, dispatch, stop, purge) gives two frames at one index: the `Job` event's frame, then the `Evaluation` event's frame. A periodic or parameterized parent's registration gives the job's frame only.
- **Payloads.** A payload has one key named after the object, holding the object as its API read serializes it: `{"Job"}`, `{"Evaluation"}`, `{"Deployment"}` or `{"NodePool"}`. A pending evaluation leaves out `SnapshotIndex` (0), and pending and blocked evaluations leave out `PlanAnnotations` and `QueuedAllocations` (unset), as every evaluation leaves out its other zero `omitempty` fields (`docs/protocol/schema/nomad-2.0.7.toml`). A purge gives `{"Deleted": true, "Job": <the job before the purge>}`. A variable gives `{"Deleted": bool, "Metadata": {CreateIndex, CreateTime, ModifyIndex, ModifyTime, Namespace, Path}}`, and a deletion carries the deleted variable's metadata, indexes and all. A child dispatched without a payload carries `"Payload": "AA=="`, one zero byte: ronin reads it as the snappy block encoding of an empty payload (jobs HTTP API plan Q120).
- **Key, Namespace and FilterKeys.**
  - `Key` is the object's ID. It is the name for a job or a pool, and the path for a variable.
  - `Namespace` is `""` for pools.
  - `FilterKeys` is `[JobID, DeploymentID]` for an evaluation (`""` when it has no deployment), `[JobID]` for a deployment, and `null` otherwise.
- **The types recorded for a client-free job in a pool with no nodes:**
  - register: `JobRegistered` (split);
  - the scheduler's blocked evaluation, then its completed evaluation: `EvaluationUpdated`, each in its own frame, with the job when its status changed (`pending` → `running`);
  - the plan: `PlanResult` (the deployment and the evaluation; on a stop, the deployment `cancelled`);
  - `/evaluate`: `AllocationUpdateDesiredStatus` (the evaluation). Its scheduling then writes a new blocked evaluation, the completed evaluation, and the cancellation of the earlier blocked evaluation (`StatusDescription` `existing blocked evaluation exists for job "cf"`): three `EvaluationUpdated` frames;
  - pause: `DeploymentStatusUpdate` (the deployment). Resume: `DeploymentStatusUpdate` (the deployment and its new evaluation). Its scheduling writes as `/evaluate` does;
  - stop: `JobDeregistered` (split; the job still `running`), `PlanResult`, then one `EvaluationUpdated` frame with, in this order, the cancelled blocked evaluation (`StatusDescription` `evaluation "<the stop's evaluation>" successful`), the completed evaluation and the job (`dead`);
  - purge: `JobDeregistered` (split, `Deleted: true`), then `EvaluationUpdated` (the evaluation);
  - pool upsert: `NodePoolUpserted`;
  - variable write and delete: `VariableUpdated`;
  - job stability, namespace upsert and scheduler configuration: no event.
- **`index`.** The stream starts at the newest buffered frame whose `Index` is at or below `index`. `index=99999999` replays the newest frame. `index=abc` is 400 `Unable to parse index: strconv.Atoi: parsing "abc": invalid syntax`.
  - The value is read as Go's `strconv.Atoi` reads it: an optional sign, then decimal digits, read as a `u64` first. `9999999999999999999x` is invalid syntax, while digits past `u64` are `value out of range` even with a bad character after them (`99999999999999999999x`). `±99999999999999999999` and `9223372036854775808` are out of range.
  - The query is form-decoded, so a literal `+` is a space: `index=+1` is 400 `…parsing " 1": invalid syntax`.
  - `index=-1`, `index=-0` and `index=%2B1` get a broken answer: a 400 status line without `X-Nomad-Protocol`, then the stream.
  - `index=` is 0. Of a repeated `index`, the first decides: `index=1&index=abc` is 200, `index=abc&index=1` is 400.
- **`topic`.** The value is `Topic` or `Topic:Key`, and `*` matches all. The key matches `Key` or one of the `FilterKeys`: `Evaluation:cf` gives the job's evaluations. Repeated parameters add up. Topics are case-sensitive: `job` gives nothing, with no error. `Job:cf:x` is 400 `Invalid topic query: error parsing topics: Invalid key value pair for topic, topic: Job:cf:x`. `topic=` and `topic=Job:` match nothing, and `topic=*:` matches the evaluations without a deployment (their `FilterKeys` hold `""`).
- **`namespace`.** The default is `default`, and `*` means all. Pool events pass any namespace, and `namespace=other` is no error even before `other` exists. `namespace=` means `default`, and of a repeated `namespace` the first decides.

### System and housekeeping (`system.toml`)

Recorded 2026-12-19 (plan H20, Task 97, Q122–Q128), against the dev reference with every job in the pool `empty`. Routes: https://developer.hashicorp.com/nomad/api-docs/system, https://developer.hashicorp.com/nomad/api-docs/evaluations, https://developer.hashicorp.com/nomad/api-docs/jobs and https://developer.hashicorp.com/nomad/api-docs/agent. A 1 MB `Source` and a malformed `Filter` were observed with `curl` on 2026-12-18 and are not in the recording.

- **`PUT /v1/system/gc` and `PUT /v1/system/reconcile/summaries`.** Both answer 200 with an empty body and no index headers; `GET`, `POST` and `DELETE` are 405 `Invalid method`.
  - A forced GC of a stopped batch job and a stopped service job with a cancelled deployment writes the evaluations (index 14), the jobs (15) and the deployments (16), each its own write. The event stream shows no event for 14 and 16, and one `Job` event of type `JobBatchDeregistered` per job at 15, with payload `{"Deleted": true, "Job": …}`. Afterwards the jobs, evaluations and deployments lists are empty and the job is 404.
  - A reconcile rewrites a job's summary at a new index (`ModifyIndex` 19 → 20, `Queued` kept) and turns its `Children` from the zero counts into `null`. The job itself is not written, and `/v1/jobs` moves to the summary's index.
  - The stop of a batch job writes a `job-deregister` evaluation of type `service` (`events-after-gc`).
  - `GET /v1/job/:id` answers at the job's own `ModifyIndex` (`gcj-dead`: 10, though `svc` was stopped at 11), and `GET /v1/evaluation/:id` at the evaluation's own (`pv-eval-still`: 37, though `del-by-id` moved the evaluations to 40).
  - A job that cannot be placed shows the completed evaluation's `QueuedAllocations` as its summary's `Queued` (`gcj-queued`: 1), though its blocked evaluation is newer.
- **`GET /v1/job/:id/submission?version=n`.** 200 `{Format, JobID, JobModifyIndex, Namespace, Source, VariableFlags, Variables, Version}` (`VariableFlags` is `null` when none were sent), with `X-Nomad-Index` the submission's `JobModifyIndex`. 404 `job source not found` (`X-Nomad-Index: 0`) for an unknown job, version or namespace, a purged job and a version without a source. A missing, non-numeric or negative `version` is 400 `Unable to parse job submission version parameter` with no index headers. `PUT` is 405.
  - A register's `Submission` is stored for the new version. An unchanged registration writes no version and keeps the stored submission; its answer's `JobModifyIndex` is the stored one while its evaluation is new (`sj-unchanged`); the evaluation names no `JobModifyIndex`, revised by `ur-again-done` (Q134). A revert answers with `X-Nomad-KnownLeader: false` and `X-Nomad-LastContact: 0` (`sj-revert`), which register does not send. A changed registration without a `Submission`, a revert and a stop write a version that carries the previous submission forward (a revert copies the one of the version it reverts to). A purge deletes them all.
  - After nine changed registrations only versions 3 to 8 have a submission.
  - An empty `Source` and `Format` are stored as sent.
- **`DELETE /v1/evaluations`.** Body `{"EvalIDs": […]}` or `{"Filter": "…"}`. Checked in this order: an empty body (400 `Request body is empty`), bad JSON (400, Go's decoder text), neither field (400 `evals must be deleted by either ID or filter`), both (400 `evals cannot be deleted by both ID and filter`), a running broker (500 `eval broker is enabled; eval broker must be paused to delete evals`), then the IDs (a short ID is 500 `failed to lookup eval: eval lookup failed: index error: UUID must be 36 characters`, an unknown or already deleted ID is 500 `eval not found` and deletes nothing, even when other IDs were found). Success is 200 `{"Count": n, "Index": i}` with `X-Nomad-Index: i`; a filter matching nothing is `{"Count": 0, "Index": 0}` with `X-Nomad-Index: 0`. The broker is paused with `PauseEvalBroker` in the scheduler configuration. A body that is no object is 400 `json: cannot unmarshal <kind> into Go value of type structs.EvalDeleteRequest`; a wrong-typed `EvalIDs` element is 400 `json: cannot unmarshal <kind> into .EvalIDs.<i> of type string` (zero-based). A delete by ID moves the evaluations' index and the status of the affected jobs (a pending job left with nothing turns `dead`), not their summaries; a delete by filter takes an index of its own but moves no table index and no job status (controller black-box probe of 2.0.7, 2026-12-19).
- **`GET /v1/agent/schedulers`.** `{"schedulers": [{enabled_schedulers, id, started, status, workload_status}], "server_id": "<node name>.<region>"}`, no index headers, oldest worker first. Of two workers the oldest is `Paused`/`Paused` and the other `Started`/`WaitingToDequeue`. `POST` is 405 `Invalid method`, and `HEAD` is 405 with an empty body.
- **`GET`/`PUT`/`POST /v1/agent/schedulers/config`.** `{enabled_schedulers, num_schedulers, server_id}`. A write with `{"num_schedulers", "enabled_schedulers"}` answers the configuration after the update. The same count with the same names in another order changes nothing: the same workers and the stored order. Any other valid update replaces the workers (new IDs), even at the same count. A missing `enabled_schedulers`, `{}`, a negative or too large count, a list without `_core`, an unknown or wrongly cased name and the camel-case keys are 400 `Invalid request`. A string count is 400 `Invalid request: json: cannot unmarshal string into Go struct field .num_schedulers of type int`, bad JSON `Invalid request: <decoder text>`, an empty body `Invalid request: Request body is empty`. `DELETE` is 405. The default `enabled_schedulers` of a fresh agent comes in a different order on each start, so the recording does not read it.
  - Observed on the 2.0.7 reference (server-only agent, `PUT`), 2026-12-19, controller black-box probe:
    - A body that is no object is 400 `Invalid request: json: cannot unmarshal <kind> into Go value of type api.AgentSchedulerWorkerConfigRequest` (`[]`, `"x"`, `1`, `true`). A `null` body is 400 `Invalid request`.
    - A count that is no integer is 400 `Invalid request: json: cannot unmarshal <kind> into Go struct field .num_schedulers of type int`, where a number names its literal (`number 2.5`, `number 99999999999999999999`) and other kinds are bare (`bool`).
    - An `enabled_schedulers` that is no array is 400 `Invalid request: json: cannot unmarshal <kind> into Go struct field .enabled_schedulers of type []string`. A wrong-typed element is 400 `Invalid request: json: cannot unmarshal <kind> into .enabled_schedulers.<i> of type string` (zero-based, no "Go struct field"). A `null` element is 400 `Invalid request`.
    - A missing or `null` count is 0 and accepted (`{"enabled_schedulers":["service","_core"]}` answers `num_schedulers: 0`). Keys match without case (`NUM_SCHEDULERS`, `Enabled_Schedulers`), and of a repeated key the later one wins.
    - `{"num_schedulers":0,"enabled_schedulers":["_core"]}` is accepted; afterwards the config reads `num_schedulers: 0` and the worker list is `{"schedulers": [], "server_id": …}`.

### Backlog (`backlog.toml`, `backlog-client.toml`)

Recorded 2026-12-19 (plan H21, Task 104, Q130–Q134), against the dev reference. Routes: https://developer.hashicorp.com/nomad/api-docs/jobs, https://developer.hashicorp.com/nomad/api-docs/evaluations, https://developer.hashicorp.com/nomad/api-docs/deployments, https://developer.hashicorp.com/nomad/api-docs/allocations, https://developer.hashicorp.com/nomad/api-docs/nodes and https://developer.hashicorp.com/nomad/api-docs/operator/scheduler. `backlog` is client-free, with every job in the pool `empty` (or `p2`). `backlog-client` places allocations on the dev client in the pool `default`, and is recorded only. Step names are given in parentheses.

How the scenarios avoid the reference's races:
- Each write in `backlog` waits until its evaluation is `complete`, read by ID.
- A new blocked evaluation makes the leader cancel the older one in a write of its own, and that write comes before or after the completion from run to run. No step reads the canceled evaluation, so its index is never ranked.
- `/v1/job/:id/evaluations` and `/v1/job/:id/allocations` list in an order that varies between runs. The scenarios read `/v1/evaluations?filter=…` instead, which is in index order, and keep one allocation per job.
- The dispatched children sort by their IDs, whose random suffix the recording masks, so `/v1/jobs` is read with `ParentID == ""`.
- The dev client's node is created (index 8), `ready` one write later (9), then registers again (10) about a second later; the second registration changes only `ModifyIndex` and `StatusUpdatedAt` (observed 2026-12-20). `backlog-client` waits until the node's `ModifyIndex` is two above its `CreateIndex`, not for an absolute index: the list's index and a `ModifyIndex` that merely differs from `CreateIndex` are both already past `CreateIndex` at the first `ready`. The wait assumes that no other write to the node lands between its creation and its `ready`; one would put the first `ready` two writes past `CreateIndex` already, and end the wait before the second registration.

- **Boolean query parameters.** `diffs` on `/v1/job/:id/versions` and `meta` on `/v1/jobs` read as Go's `strconv.ParseBool`:
  - `true`, `1`, `T` and `True` give the diffs (`diffs-true`, `diffs-1`, `diffs-T`, `diffs-True`);
  - `0`, `F`, `false` and the empty value give `"Diffs": null` (`diffs-0`, `diffs-F`, `diffs-false`, `diffs-empty`);
  - `meta=1` adds `Meta` to the stubs (`meta-1`);
  - anything else is 500 `Failed to parse value of "diffs" (yes) as a bool: strconv.ParseBool: parsing "yes": invalid syntax`, with no index headers (`diffs-yes`, `diffs-x`, and `meta-yes` with its own name).
  - `all` on `/v1/job/:id/allocations` is not parsed. `true`, `1`, `yes`, `T`, `x`, `0`, `false` and the empty value all answer 200 with the same list (`backlog-client` `pa-all-*`). Allocations of an earlier job with the same ID, which `all` is documented to add, could not be produced: a purge removes the job's allocations at once (`allocations-after-purge`).
- **A filter naming an unknown field** is 400 `failed to read result page: error finding value in datum: /Bogus at part 0: couldn't find key: struct field with name "Bogus"`, with the selector's name as written (`filter-jobs-unknown`, `filter-evaluations-unknown`). The filter runs over the whole object, not the stub the list answers: on `/v1/allocations`, the stub's `JobVersion` is unknown (the allocation has `Job.Version`) and gets the same 400 (`backlog-client` `allocations-filter-stub-key`). A known field filters as before (`filter-jobs-match`).
- **A job without `Name`** reads back with `Name` equal to its `ID` (`noname-read`).
- **Dispatch payloads.**
  - `Payload` `aGVsbG8=` is stored snappy-encoded. The event stream shows `BRBoZWxsbw==` (`payload-events`), and so does `GET /v1/job/:child/versions` (`child-hello-versions`).
  - `GET /v1/job/:child` shows the decoded `aGVsbG8=` (`child-hello`).
  - Without a payload, or with `""` or `null`, the stream shows `AA==` and the job reads `"Payload": null` (`child-none`, `child-empty`, `child-null`).
- **An unchanged registration** of a service job whose status moved it to `running` answers `JobModifyIndex` equal to the job's `ModifyIndex` (the status write), not its `JobModifyIndex` (`ur-again`), and `EvalCreateIndex` = `Index` for its new evaluation. The job and its only version keep both indexes (`ur-read`, `ur-versions`). The evaluation names no `JobModifyIndex` (0, omitted: `ur-again-done`), which revises the earlier reading that it names the job's; its blocked follow-ups inherit the 0 (provisional).
- **Scale.**
  - `POST /v1/job/:id/scale` writes a new version even at the current count (`scale-same`, `sc-versions`).
  - The answer has three ranks: `JobModifyIndex` (the job and its version), then `EvalCreateIndex`, then `Index`, with `X-Nomad-Index` the last. A changed count answers the same way (`scale-two`). The body has `KnownLeader: true`, where registrations and deregistrations answer `false`.
  - A scale of a job with an active deployment is 400 `job scaling blocked due to active deployment` (`scale-deploying`).
- **Deregister evaluations.** The purge of a batch job and the stops of a system and a sysbatch job each write a `job-deregister` evaluation of type `service` (`deregister-evaluations`).
- **Job status.**
  - A service job with `Update.MaxParallel` 0 that cannot be placed stays `pending` with its blocked evaluation (`mp0-read`).
  - A job whose deployment is paused stays `running`. The pause answers `EvalCreateIndex: 0` and `EvalID: ""` (`pd-pause`, `pd-read`, `pd-deployment-paused`).
  - With the broker paused (`PauseEvalBroker`), a job registered and then stopped keeps its status, `pending` here, with `Stop: true` and version 1 (`nj-stopped`). It is `dead` once the broker resumes (`nj-dead`). Meanwhile:
    - `DELETE /v1/namespace/ns2` is 500 `1 error occurred:\n\t* namespace "ns2" has non-terminal jobs in regions: [global]\n\n` (`ns2-delete`);
    - `DELETE /v1/node/pool/p2` is 500 with `node pool "p2" has non-terminal jobs in regions: [global]` in the same frame (`p2-delete`).
  - `PUT /v1/deployment/fail/:id` answers `{DeploymentModifyIndex, EvalCreateIndex, EvalID, Index, RevertedJobVersion: null}`, all at one index (`fd-fail`). The deployment gets `ModifyTime` stamped and `StatusDescription` `Deployment marked as failed` (`fd-deployment-failed`). One later write then does three things (`fd-evaluations`, `fd-dead`):
    - completes the watcher's evaluation (`deployment-watcher`, with `CreateTime` and `ModifyTime` set and no `JobModifyIndex`);
    - cancels the job's blocked evaluation, with `StatusDescription` `evaluation "<watcher's>" successful`;
    - turns the job `dead`.
- **Evaluation delete by ID** (broker paused). Deleting a pending dispatched child's only evaluation (`delete-child-eval`):
  - turns the child `dead` at the delete's index (`child-after-delete`);
  - moves the parent's summary `Children` from `{Pending: 5}` to `{Pending: 4, Dead: 1}` at that index (`pj-summary-before-delete`, `pj-summary-after-delete`);
  - leaves the parent `running` at its `ModifyIndex` (`pj-after-delete`);
  - sends no event: the stream from the dispatch has the dispatch's two frames only (`delete-events`).
- **Single reads answer the object's own index:**
  - `GET /v1/deployment/:id` (`da-deployment-read`) and `GET /v1/job/:id/summary` (`da-summary`) answer at the object's `ModifyIndex`, while `/v1/deployments` and `/v1/jobs` answer at their tables' later index (`deployments`, `jobs`);
  - so do `GET /v1/allocation/:id` and `GET /v1/node/:id` (`backlog-client` `pa-allocation`, `node`), against `/v1/allocations` and `/v1/nodes` (`allocations`, `nodes`);
  - `GET /v1/job/:id/deployment` keeps the deployments table's index (`da-deployment`);
  - `GET /v1/job/:id/versions` answers at the job's `ModifyIndex` (`diffs-true`, `ur-versions`).
- **Job IDs with `/`.** A dispatched child's ID (`pj/dispatch-<time>-<suffix>`) is sent unencoded in the path, and the reference serves it: `GET /v1/job/pj/dispatch-…` and `…/versions` (`child-hello`, `child-hello-versions`), while `POST /v1/job/pj/dispatch` dispatches `pj` (`dispatch-hello`). So a path under `/v1/job/` that ends in a sub-route's name after a non-empty ID is that sub-route of the ID, and any other rest is the job ID as a whole (plan Q136; the cases the recording does not show, such as `GET /v1/job/pj/dispatch` or a job named `a/versions`, are ronin's provisional reading of that rule).
- **What the replay against ronin's dev agent showed** (plan Q137, Task 107; read from the steps above):
  - a scale with a `Count` and neither `Message` nor `Error` is accepted (`scale-same`);
  - after a deployment is failed by hand, the watcher's evaluation places nothing (`Place` 0, `QueuedAllocations` `{"g": 0}`) and makes no blocked evaluation (`fd-evaluations`);
  - the stopped system job `sy` is `dead` at its stop's index 41, while the sysbatch job `sb` turns `dead` at its stop's completion, 44 (`jobs`);
  - the `job-deregister` evaluations of the system and sysbatch stops annotate the group with zeros and queue 0, as the service scheduler does for a stopped job (`sy-stop-done`, `sb-stop-done`);
  - a job `Update` of `{"MaxParallel": 0}` reads back with `Stagger` 0, while its group's update has the defaults, `Stagger` 30 s included (`mp0-read`); `{"MaxParallel": 1}` gets `Stagger` 30 s (`system` `svc-dead`).
- **System jobs and their stops** (observed with `curl` on the 2.0.7 dev reference, 2026-12-20, black-box; not in a recording):
  - A system job in the empty pool `empty`, before any stop: its `job-register` evaluation is `complete` with `QueuedAllocations {"g": 0}` and no blocked evaluation, and the job is `running`. So `sy` was `running` before its stop (`jobs`: `dead` at the stop's index 41).
  - A system job in the pool `default` with one allocation running on the dev client, stopped with the broker paused: the job is `dead` at once (`Stop: true`) while its allocation is still `ClientStatus` `running`, `DesiredStatus` `run`, and the `job-deregister` evaluation is pending. Once the broker resumes, the allocation goes `complete`/`stop`. A stopped system job is `dead` at once, live allocations or not.
  - A system job stopped and registered again before its `service`-typed `job-deregister` evaluation runs (broker paused): after the resume every evaluation completes, and the job is `running` with one allocation of version 2. With one node this cannot show which scheduler ran the deregister evaluation.

### Search (`search.toml`)

Recorded 2026-12-20 (plan H22, Task 108, Q138–Q141), against the dev reference, with every job in the pool `empty`. Routes and bodies: https://developer.hashicorp.com/nomad/api-docs/search; the server's `search` defaults (`fuzzy_enabled` true, `limit_query` 20, `limit_results` 100, `min_term_length` 2): https://developer.hashicorp.com/nomad/docs/configuration/search. The scenario is client-free. Prefixes that are runs of hex digits (`ab`, the empty one, whole IDs captured in the run) are safe only because they never search `nodes` or `all`; the `all` searches use the non-hex `g`, `zz`, `x` and `t`. No fuzzy text matches the node's name, and no answer names the node. The `all` searches come right after the last write, so that the dev client's node registration cannot become the highest index between them. Three recordings on fresh agents were byte-identical. The answers' `Matches` and `Truncations` come in Go's random map order; the recorder parses them into sorted maps, so the order is not part of the recording. Step names are given in parentheses.

- **Routes.** `PUT` and `POST /v1/search` and `/v1/search/fuzzy` (`prefix-post`, `fuzzy-post`). `GET` is 405 `Invalid method` (`prefix-get`, `fuzzy-get`). An empty body is 400 `Request body is empty`, a truncated one 400 `unexpected EOF`, on both routes (`prefix-no-body`, `prefix-broken-body`, `fuzzy-no-body`, `fuzzy-broken-body`). Errors are `text/plain; charset=utf-8` with `Vary: Accept-Encoding` and no index headers. Every answer, errors included, carries `X-Nomad-Protocol: HTTP/1.1`.
- **Bodies** (observed on the 2.0.7 reference, 2026-12-20, black-box with `curl`, not recorded). Go decodes them into `structs.SearchRequest` (prefix) and `structs.FuzzySearchRequest` (fuzzy):
  - A body that is no object is 400 `json: cannot unmarshal <array|string|number> into Go value of type structs.SearchRequest` (`structs.FuzzySearchRequest` for fuzzy).
  - A field of the wrong type is 400 `json: cannot unmarshal <kind> into Go struct field .<Field> of type <type>`: `.Prefix`, `.Namespace` (and fuzzy `.Text`) of type `string`, `.Context` of type `structs.Context` (a number or an array).
  - The fuzzy body also decodes `Prefix`: `{"Prefix":1}` is the same 400 on `/v1/search/fuzzy`. The prefix body has no `Text`: `{"Text":1,...}` is ignored there (200).
  - A `null` body is an empty request: prefix search answers the context 500 with `got ""`, fuzzy search `fuzzy search query must be at least 2 characters, got 0`.
- **Namespaces** (observed on the 2.0.7 reference, 2026-12-20, with a job `bonly` only in `apps` and `alpaca` in both `default` and `apps`):
  - The query's `namespace` wins over the body's `Namespace`, on both routes: `?namespace=default` with body `Namespace: apps` finds nothing of `apps` (`null`, fuzzy `{}`); `?namespace=apps` with body `Namespace: default` finds `bonly`; the body alone (`Namespace: apps`) finds `bonly`.
  - Under `?namespace=*` an ID in two namespaces is listed twice: prefix `al` answers `["alpaca", "alpaca"]`; fuzzy `alp` answers two matches, Scope `["apps", "alpaca"]` then `["default", "alpaca"]`.
- **Answers.** 200 `{"Index", "KnownLeader": true, "LastContact": 0, "Matches", "NextToken": "", "Truncations"}` with `Content-Type: application/json`, `Vary: Accept-Encoding`, `X-Nomad-Index` (the body's `Index`), `X-Nomad-Knownleader: true` and `X-Nomad-Lastcontact: 0`.
- **Registration warning.** The scenario's one job with services answers its registration with `Warnings` `1 warning:\n\n* task "t" in group "g" defines services, but has no shutdown_delay set`: task `t` of group `g` has a nomad service and no `ShutdownDelay` (`runner`). No other recorded registration has services, task or group.
  - **Observed on the 2.0.7 reference, 2026-12-20** (black-box with `curl`, not recorded), with a service job of group `grp` and raw_exec task `tk`, registered with `PUT /v1/jobs`:
    - a group service only, no delays: `1 warning:\n\n* group "grp" defines services, but neither the group nor any of its tasks have shutdown_delay set`;
    - a task service only: `1 warning:\n\n* task "tk" in group "grp" defines services, but has no shutdown_delay set`;
    - both: `2 warnings:\n\n* task "tk" in group "grp" defines services, but has no shutdown_delay set\n* group "grp" defines services, but neither the group nor any of its tasks have shutdown_delay set`, the task's item first, the plural `warnings`, `\n* ` between items;
    - a task service with an explicit task `ShutdownDelay: 0`: the task's warning (0 counts as unset);
    - a task service with a task `ShutdownDelay` of 1 s (`1000000000`): `Warnings` `""`;
    - a group service with a group `ShutdownDelay` of 1 s: `""`;
    - a task `ShutdownDelay` of `-1`: 500 `1 error occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task tk validation failed: 1 error occurred:\n\t* ShutdownDelay must be a positive value\n\n\n\n\n\n` (the trailing newlines as returned).
  - Not probed: a group service with a task's `ShutdownDelay` set, the order across several groups, and the order against the oversized-source warning.
- **Contexts.** `Context` is one of `allocs jobs nodes node_pools evals deployment plugins volumes scaling_policy vars namespaces host_volumes`, or `all`. Anything else is 500 `context must be one of [allocs jobs nodes node_pools evals deployment plugins volumes scaling_policy vars namespaces host_volumes] or 'all' for all contexts; got "<ctx>"`, on both routes (`context-bogus`, `fuzzy-context-bogus`), also for `variables` (`context-variables`) and a missing `Context` (`got ""`, `context-missing`).
- **Index.** The searched context's table index: the jobs' (`prefix-al`), the evaluations' (`prefix-eval-id`), the deployments' (`prefix-deployment-id`), the namespaces' (`prefix-empty-namespaces`), the node pools' (`prefix-empty-node-pools`), the variables' (`prefix-empty-vars`). A context dropped from the answer still answers its table's index (`prefix-zz-deployment`). `plugins` answers `Index: 0` and `X-Nomad-Index: 0` (`fuzzy-alp-plugins`). `all` answers the highest: the variables' right after the variable write (`prefix-g-all`), the evaluations' after the last evaluation, above the jobs' (`prefix-g-all-late`).
- **Prefix search** (`{"Prefix", "Context"}`):
  - `Matches` maps the context to its matching IDs in byte order (`ab`, `abxxx`, `abz`: `prefix-ab`), or to `null` when none match (`prefix-al-nope`). `Truncations` maps it to a boolean. A single context's maps hold that context only. Under `all` both maps hold all twelve contexts (`prefix-g-all`).
  - An empty prefix matches everything: `apps` and `default` (`prefix-empty-namespaces`), `all`, `default` and `empty` (`prefix-empty-node-pools`), `app/db` (`prefix-empty-vars`). Variables match by path (`prefix-app-vars`).
  - Namespaces: without a namespace, `default` (`prefix-al`); `?namespace=apps` (`prefix-al-apps`) or a body `Namespace` (`prefix-al-body-apps`) selects one; `?namespace=*` searches all (`alpaca`, `alpha`, `alpine`: `prefix-al-any`; `alpaca` is in `apps`, which sorts before `default`, so this cannot tell ID order from namespace-then-ID order: that the IDs are sorted by ID across namespaces, and the limit takes the first 20 of that order, is provisional); an unknown namespace answers `null` (`prefix-al-nope`).
  - `.*` and `[` match literally, which is nothing: `null`, no 500 (`prefix-dot-star`, `prefix-bracket`).
  - At most 20 IDs per context: prefix `t` over the jobs `t01`–`t25` answers `t01`–`t20` with `"jobs": true` (`prefix-t`).
  - UUID contexts: a whole evaluation or deployment ID matches itself (`prefix-eval-id`, `prefix-deployment-id`). The one-character non-hex prefix `g` answers `null` (`prefix-g-all`). The two-character non-hex prefix `zz` drops the context from both maps: a single context answers `{}` and `{}` (`prefix-zz-deployment`), and `all` leaves the eight non-UUID contexts (`prefix-zz-all`).
  - **Under `all`, each context looks at its first 20 objects in ID order** and keeps those with the prefix. Its truncation is `true` when it holds more than 20 objects, whether or not anything matched. With 33 jobs in `default` (`ab`, `abxxx`, `abz`, `alpha`, `alpine`, `beta`, `runner`, `t01`–`t25`, `xab`) and more than 20 evaluations:
    - `t` gives `t01`–`t13` with `"jobs": true` (`prefix-t-all-late`), where the `jobs` context alone gives `t01`–`t20` (`prefix-t`);
    - `x` misses `xab`, the 33rd job: `null` with `true` (`prefix-x-all-late`);
    - `g` gives `null` everywhere, with `"jobs": true` and `"evals": true` (`prefix-g-all-late`); while each table held 20 objects or fewer, all truncations were `false` (`prefix-g-all`).
  - A non-hex prefix in a single UUID context is truncated the same way: `g` over `evals` is `null` with `true` once there are more than 20 evaluations (`prefix-g-evals-late`), while `g` over `jobs` is `null` with `false` (`prefix-g-jobs-late`).
- **Fuzzy search** (`{"Text", "Context"}`):
  - A `Text` shorter than 2 characters is 500 `fuzzy search query must be at least 2 characters, got 1` (`fuzzy-short`, and `[` in `fuzzy-bracket`).
  - Matching is case-insensitive (`fuzzy-ALP`) and finds a substring anywhere (`fuzzy-lph`). `.*` and `a[` match literally, which is nothing (`fuzzy-dot-star`, `fuzzy-bracket-a`).
  - A match is `{"ID", "Scope"}`: jobs `[namespace, job]` (`fuzzy-alp`), groups `[namespace, job]` (`fuzzy-grp`), tasks `[namespace, job, group]` (`fuzzy-task`), task services `[namespace, job, group, task]` (`fuzzy-svc-run`), commands from a task's `Config.command` `[namespace, job, group, task]` (`fuzzy-sleep`), node pools `[name]` (`fuzzy-emp-node-pools`), variables `[namespace, path]` (`fuzzy-app-vars`); a namespace has no `Scope` (`{"ID": "apps"}`: `fuzzy-app-namespaces`).
  - The `jobs` context yields the keys `jobs`, `groups`, `tasks`, `services` and `commands`, and `images` (observed on the 2.0.7 reference, not recorded: see below). `Matches` holds only the keys with matches, `{}` when none (`fuzzy-t2`, `fuzzy-alp-plugins`). `Truncations` holds the searched context, plus a derived key when it is truncated (`fuzzy-true`); `{"jobs": false}` when only derived keys matched untruncated (`fuzzy-grp`).
  - Order within a key: an exact match first, then a match at the start before one further in, then the shorter ID, then by ID (`ab`, `abz`, `abxxx`, `xab`: `fuzzy-ab`). Under `?namespace=*` the same order spans the namespaces (`alpha`, `alpaca`, `alpine`: `fuzzy-alp-any`). Equal IDs keep the jobs' order (`/bin/sleep` for `alpha`, `alpine`, `runner`: `fuzzy-sleep`).
  - `evals` and `deployment` answer `{"<ctx>": []}` with `false` (`fuzzy-alp-evals`, `fuzzy-alp-deployment`); `plugins` answers `{}` with `{"plugins": false}` (`fuzzy-alp-plugins`). Under `all`, `Matches` holds `deployment`, `evals`, `host_volumes`, `scaling_policy` and `volumes` as `[]` even with no match, and `Truncations` all twelve contexts (`fuzzy-zzzz-all`).
  - The scan: a context looks at no more than 20 objects in ID order, and a key's truncation is `true` when the 21st would have matched under that key. Over the jobs of `default` (`ab`, `abxxx`, `abz`, `alpha`, `alpine`, `beta`, `runner`, then `t01`–`t25`, then `xab`) the scan ends at `t13`:
    - `t1` matches `t10`–`t13` with `true`, as `t14` would have matched (`fuzzy-t1`);
    - `t0` matches `t01`–`t09` with `false` (`fuzzy-t0`);
    - `t2` matches nothing (`fuzzy-t2`);
    - `true` matches the 17 `/bin/true` commands of the scanned jobs, with `{"commands": true, "jobs": false}`: `t14`'s command would have matched, its ID would not (`fuzzy-true`).
  - **Observed on the 2.0.7 reference, 2026-12-20** (black-box with `curl`, not recorded), with a service job `gs`: group `grp` with the group service `groupsvc`, task `tk` with driver `docker`, `Config` `{image: "redis:7", command: "redis-server"}` and the task service `tasksvc`, its evaluation `b6ac7817-…` and deployment `994d8db8-…`:
    - Evaluations and deployments match by an ID prefix, under `all` and alone. Each match is `{"ID": "<uuid>"}`, with no `Scope`. Under `all`, `b6ac` (and `b6ac7817`) answers `"evals": [{"ID": "b6ac7817-…"}]` beside `"deployment": []`, `"volumes": []`, `"scaling_policy": []`, `"host_volumes": []`, all twelve truncations `false`. `994d` answers `"deployment": [{"ID": "994d8db8-…"}]` with `"evals": []`. `b6ac` over `evals` alone answers `{"evals": [{"ID": "b6ac7817-…"}]}` with `{"evals": false}`. Only hex texts were probed; a non-hex text answers `[]` (`fuzzy-alp-evals`, `fuzzy-zzzz-all`).
    - Group services are searched, with Scope `[namespace, job, group]`: `groupsvc` answers `{"services": [{"ID": "groupsvc", "Scope": ["default", "gs", "grp"]}]}`. `svc` answers `tasksvc` (Scope `[namespace, job, group, task]`, match position 4) before `groupsvc` (position 5).
    - A docker task's `Config.image` is searched under the key `images`, with Scope `[namespace, job, group, task]`: `redis` answers `{"images": [{"ID": "redis:7", "Scope": ["default", "gs", "grp", "tk"]}]}`. A raw_exec task's `Config.image` is not searched (`redis` matched nothing there).

### Job validation (`validation.toml`)

Recorded 2026-12-20 (plan H23, Task 112, Q143–Q146), against a 2.0.7 server without `-dev` (`reference-server`), client-free: every job is refused or only validated. Routes: https://developer.hashicorp.com/nomad/api-docs/jobs and https://developer.hashicorp.com/nomad/api-docs/validate. Three recordings on fresh servers were byte-identical. Each job is a service job with group `grp` and task `tk` unless named otherwise. Step names are given in parentheses.

- **Refusals.** `PUT /v1/jobs` refuses an invalid job with 500, `text/plain; charset=utf-8`, no index headers, and the error list as the body. `PUT /v1/job/:id/plan` refuses the same job with the same status, headers and bytes (`no-driver`, `plan-no-driver`). Nothing is written: `GET /v1/jobs` answers `[]` with `X-Nomad-Index: 0` after every refusal (`nothing-registered`).
- **The frame.** A list of n errors prints `1 error occurred:` (or `<n> errors occurred:`), then `\n\t* <item>` for each item, then `\n\n`. Nested lists use the same frame, with no further indentation. Errors form a tree, job → groups → tasks:
  - a group's items are wrapped as one job-level item, `Task group <g> validation failed: <the group's list>`;
  - a task's items are wrapped as one group-level item, `Task <t> validation failed: <the task's list>`.
  - So a driverless task answers `1 error occurred:\n\t* Task group grp validation failed: 1 error occurred:\n\t* Task tk validation failed: 1 error occurred:\n\t* Missing task driver\n\n\n\n\n\n` (`no-driver`).
- **Order.**
  - Within a task, `Missing task driver` comes before `ShutdownDelay must be a positive value` (`no-driver-delay`).
  - Within a group, the group's own errors come before its tasks' items (`Task group count can't be negative`, then `Task tk validation failed: …`: `count-and-task`), and tasks come in declaration order, not name order (`tz` before `ta`: `two-bad-tasks`).
  - Groups come in job order (`a`, then `b`: `two-groups`), and the group items come before job-level items (`Task group grp validation failed: …`, then `job priority must be between [1, 100]`: `priority-count`).
- **Texts.**
  - A group `Count` of -1: `Task group count can't be negative`, a group item (`count-negative`).
  - Two tasks named `tk`: `Task 2 redefines 'tk' from task 1`, a group item (`duplicate-task`).
  - No task groups: `Missing job task groups`, a job item (`no-groups`).
  - A task `ShutdownDelay` of -1: `ShutdownDelay must be a positive value`, a task item (`task-delay`).
  - A group `ShutdownDelay` of -1: the same text as a job item, not nested under the group: `1 error occurred:\n\t* ShutdownDelay must be a positive value\n\n` (`group-delay`).
- **`PUT /v1/validate/job`** answers 200 `application/json`, without index headers, for valid and invalid jobs alike:
  - a valid job: `{"DriverConfigValidated": true, "Error": "", "ValidationErrors": null, "Warnings": ""}` (`validate-valid`);
  - an invalid job: `Error` is register's text, and `ValidationErrors` holds the text of each job-level item, nested frames included: `["Missing job task groups"]` (`validate-no-groups`); for groups `a` and `b`, two strings, `Task group a validation failed: 1 error occurred:\n\t* Task tk validation failed: 1 error occurred:\n\t* Missing task driver\n\n\n\n` and the same for `b` (`validate-two-groups`). `DriverConfigValidated` stays `true` and `Warnings` `""`.
- **Replay.** ronin's dev agent answers every step as recorded: `validation` is a `compat-api` default since 2026-12-20 (plan H23, Task 116), with 0 violations on each of five runs. `nothing-registered` reads `[]` at index 0 only from an agent nothing has written to; `compat-api` starts a fresh agent for each scenario, so the step holds there.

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
| Operator (`operator.toml`) | `GET`/`PUT`/`POST /v1/operator/scheduler/configuration` (+`cas`, blocking, the errors, `DELETE`), `GET /v1/regions` |
| Agent (`agent.toml`, shape only) | `GET /v1/agent/health` (+`type`), `/v1/agent/servers`, `/v1/agent/members`, `/v1/agent/self` |
| Snapshot (`snapshot.toml`, against a server without `-dev`) | `GET /v1/operator/snapshot` (+`stale`, gzip, `DELETE`), `PUT`/`POST /v1/operator/snapshot` (the errors, the 2.0.7 capture snapshot) and the reads after it |
| Raft and autopilot (`raft.toml`) | `GET /v1/operator/raft/configuration` (+`PUT`), `DELETE /v1/operator/raft/peer`, `PUT`/`POST /v1/operator/raft/transfer-leadership` (and their errors), `GET`/`PUT /v1/operator/autopilot/configuration` (+`cas`, the errors), `GET /v1/operator/autopilot/health`, `/v1/operator/autopilot/state` |
| Metrics (`metrics.toml`, shape and server gauges) | `GET /v1/metrics` (+`pretty`, `format=prometheus`, other formats, a repeated `format`, `index`/`wait`), `PUT`, `POST` |
| Event stream (`events.toml`, frames sorted per line) | `GET /v1/event/stream` (`index`, `topic` with keys and `*`, `namespace`, the errors), `PUT`, `POST`, `DELETE` |
| System and housekeeping (`system.toml`) | `PUT /v1/system/gc`, `PUT /v1/system/reconcile/summaries` (+`GET`, `POST`, `DELETE`), `GET /v1/job/:id/submission` (+the errors, `PUT`), `DELETE /v1/evaluations` (+the errors), `GET /v1/agent/schedulers` (+`POST`, `HEAD`), `GET`/`PUT`/`POST /v1/agent/schedulers/config` (+the errors, `DELETE`) |
| Variables (`variables.toml`) | `GET /v1/vars` (+`prefix`, `per_page`, `next_token`, `namespace=*`, `filter`), `GET /v1/var/:path` (+missing, no path), `PUT /v1/var/:path` (+`cas`, the body and path errors, `lock-acquire`, `lock-renew`, `lock-release` and their errors, the expiry), `DELETE /v1/var/:path` (+`cas`), namespace deletes with variables |
| Node pools (`node_pools.toml`) | `GET /v1/node/pools` (+`prefix`, `per_page`), `GET /v1/node/pool/:name` (+missing), `/jobs`, `/nodes`, upserts by both routes, the write errors, deletes and their errors |
| Node drain (`node_drain.toml`) | `POST /v1/node/:id/drain` (deadline, none, `{}`, `MarkEligible`, errors), eligibility with a short ID, `PUT /v1/node/:id/purge` (+errors) |
| Deployments (`deployments.toml`) | `GET /v1/deployments` (+`per_page`, `next_token`, `reverse`), `GET /v1/deployment/:id` (+missing), `/v1/deployment/allocations/:id` (+missing), `POST /v1/deployment/pause`, `promote`, `fail`, `allocation-health`, `unblock` (and their errors) |
| Backlog (`backlog.toml`, `backlog-client.toml`) | `GET /v1/job/:id/versions` (`diffs`), `GET /v1/jobs` (`meta`, `filter`), `GET /v1/evaluations` (`filter`), `GET /v1/allocations` (`filter`), `GET /v1/job/:id/allocations` (`all`), `POST /v1/job/:id/dispatch` (payloads), `POST /v1/job/:id/scale` (+active deployment), `PUT /v1/jobs` (unchanged, without `Name`), `DELETE /v1/job/:id` (system, sysbatch, purge), `POST /v1/deployment/pause/:id`, `PUT /v1/deployment/fail/:id`, `DELETE /v1/evaluations` (a child's), `DELETE /v1/namespace/:name` and `/v1/node/pool/:name` (pending stop), single reads of deployments, summaries, allocations and nodes |
| Search (`search.toml`) | `PUT /v1/search` (+`POST`, `namespace`, the errors, `GET`), `PUT /v1/search/fuzzy` (+`POST`, the errors, `GET`), every context and `all`, special characters, the 20-object limits and scans |
| Job validation (`validation.toml`, against a server without `-dev`) | `PUT /v1/jobs` (invalid jobs: the nested frame, the order, `ShutdownDelay`), `PUT /v1/job/:id/plan` (invalid), `PUT /v1/validate/job` (valid, invalid) |

## Open items (Phase 1)

- Blocking queries (`index`, `wait`), ACL tokens with ACLs enabled, namespaces, and the order of a job's evaluations and allocations.
- The remaining route groups (services, ACL, operator, agent, client FS/logs/exec); multiregion deployments.
