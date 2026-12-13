# 04 — Compatibility

Compatibility is **proven by tests, not claimed**. Every surface below has a differential or conformance suite (see [08](08-testing.md)).

## 1. HTTP API (`/v1/*`)

| ID | Requirement |
|---|---|
| API-001 | Every OSS route in Nomad 2.0.7 exists with the same method(s), path params and query params. Enterprise-only routes return the same status/body Go OSS returns. |
| API-002 | JSON field names, casing (PascalCase), nesting, `null` vs omitted vs zero value, and number encoding (int64 as JSON number; nanosecond durations; RFC3339Nano or unix-nanos where Nomad uses them) match the fixtures exactly after normalisation. |
| API-003 | Unknown request fields are ignored, as in Nomad. Validation error texts SHOULD match. Status codes MUST match. |
| API-004 | Headers: `X-Nomad-Token` and `Authorization: Bearer`, `X-Nomad-Index`, `X-Nomad-KnownLeader`, `X-Nomad-LastContact`, `X-Nomad-Index` on writes where applicable. Query params `region`, `namespace` (incl. `*`), `stale`, `index`, `wait`, `prefix`, `filter` (go-bexpr syntax), `per_page`, `next_token`, `reverse`, `pretty`. |
| API-005 | **Filter expressions**: implement the bexpr grammar and selector semantics (`ronin-structs::filter`). Conformance comes from fixtures of filter→result pairs. |
| API-006 | **Pagination** tokens are opaque but MUST round-trip and keep the same ordering semantics. |
| API-007 | Streaming endpoints: `/v1/event/stream` (NDJSON, heartbeats `{}`), `/v1/client/fs/logs` and `/stream` (framed JSON with base64 data, `origin`/`offset`, `follow`), `/v1/agent/monitor`, `/v1/client/allocation/:id/exec` (websocket, same frame JSON). |
| API-008 | gzip response compression as in Nomad. CORS/`http_api_response_headers` config honoured. |
| API-009 | `/v1/agent/self`, `/v1/agent/members`, `/v1/status/leader`, `/v1/status/peers`, `/v1/metrics` (JSON + `format=prometheus`) return the same shape. Version-reporting fields are discussed in OQ-03. |
| API-010 | OpenAPI 3.1 document generated (`utoipa`) and published at `/v1/openapi.json` (an ronin addition, disabled by default). |

### Blocking queries
- **BQ-1** `?index=N&wait=D`: return immediately if the result index > N, otherwise block until the watched data changes or `wait` (default 5 min, max 10 min, plus jitter of `wait/16`) elapses. Return the current index.
- **BQ-2** The returned index never goes backwards for the same query. A read of tables never written answers 0, as Nomad 2.0.7 does (recorded: `fixtures/api/recorded/followups.json`, step `empty-jobs`; decided 2026-12-13).
- **BQ-3** Stale reads (`stale`) are served by followers. `X-Nomad-LastContact` is set.

## 2. Jobspec

| ID | Requirement |
|---|---|
| JS-001 | Parse HCL2 jobspecs with `variable`, `locals`, `dynamic` blocks, the full function library, `-var`/`-var-file`/`NOMAD_VAR_*`, and `${NOMAD_*}`/`${attr.*}`/`${meta.*}`/`${node.*}` runtime interpolation (left verbatim for the client). |
| JS-002 | `POST /v1/jobs/parse` produces the same JSON `Job` as Nomad for every corpus file. |
| JS-003 | JSON jobspec (API `Job` struct) is accepted everywhere HCL is. |
| JS-004 | Defaults canonicalisation (`Job.Canonicalize`-equivalent) matches. Validation errors list the same problems (wording SHOULD match). |
| JS-005 | Corpus: ≥ 300 jobspecs from public docs/examples/nomad-pack registry plus generated ones (property-based). See [08 §5](08-testing.md). |

The HCL engine is `hcl-rs` (+ `hcl-edit` for `job validate` diagnostics with positions). Nomad-specific functions are implemented in `ronin-jobspec::funcs`, one test file per function.

## 3. CLI

| ID | Requirement |
|---|---|
| CLI-001 | All OSS `nomad` commands exist as `ronin <same args>`: job, alloc, node, eval, deployment, namespace, node pool, var, acl, operator, server, system, service, volume, plugin, quota (stub error), agent, agent-info, ui, monitor, status, version, fmt, login, setup, license (stub error), recommendation (stub error), var, action, … The protocol team enumerates the full list in `protocol/cli.md`. |
| CLI-002 | Flags, defaults, env vars (`NOMAD_ADDR`, `NOMAD_TOKEN`, `NOMAD_REGION`, `NOMAD_NAMESPACE`, `NOMAD_CACERT`, `NOMAD_CLIENT_CERT`, `NOMAD_CLIENT_KEY`, `NOMAD_TLS_SERVER_NAME`, `NOMAD_SKIP_VERIFY`, `NOMAD_CLI_NO_COLOR`, `NOMAD_CLI_SHOW_HINTS`, …) and exit codes match. |
| CLI-003 | Output: `-json` and `-t <go-template>` output are **byte-identical** to Nomad (`-t` uses `ronin-gotemplate`). Human table output matches column names/order and alignment rules. Golden files in `fixtures/cli/`. |
| CLI-004 | `ronin job run` monitor output (eval/deployment progress) matches the documented format. |
| CLI-005 | Built with `clap` 4 (derive). Help text is written fresh (CR-6). Flag *names* and *semantics* are identical, including single-dash long flags (`-address`), handled by a custom pre-parser. |

## 4. Wire protocol (client↔server, server↔server RPC, gossip)

| ID | Requirement |
|---|---|
| WIRE-001 | ronin servers accept connections from Go Nomad 2.0.x clients, which can then register, heartbeat, receive allocations, update alloc status, stream logs/exec through server forwarding, and use variables/identity/service registration RPCs. |
| WIRE-002 | ronin clients connect to Go Nomad 2.0.x servers with the same capabilities. |
| WIRE-003 | ronin and Go regions federate: Serf WAN membership, cross-region forwarding, ACL replication in both directions (the authoritative region may be either). |
| WIRE-004 | RPC forwarding between ronin servers inside a region uses the same protocol (one codec path). |
| WIRE-005 | Server↔server **Raft** traffic is ronin-internal (openraft over an ronin-rpc stream type that Go Nomad does not use). A Go server that tries to join a ronin Raft group MUST be rejected with a clear error, and the reverse MUST fail just as safely (D-03). |
| WIRE-006 | Gossip encryption keys and the TLS configuration (mTLS, `verify_server_hostname` with `server.<region>.nomad` SANs) are interoperable. |
| WIRE-007 | The msgpack codec is verified against `fixtures/wire/` golden captures for every RPC request/response type, in both directions. Decode-then-re-encode is byte-stable, except for the entry order of Go maps, which Go randomises; ronin's own encoding is deterministic (ADR-0013). |
| WIRE-008 | Protocol/version negotiation: ronin advertises a Nomad-compatible build version in gossip tags so Go peers enable the right feature flags. The exact value is OQ-03. |

**Implementation notes.** Gossip is a fresh Serf/memberlist implementation in `ronin-gossip`. The `memberlist` crate (0.8) MAY be evaluated in a spike, but our conformance suite against Go members gates it (ADR-004). Multiplexing uses the `yamux` crate, which implements the same spec as hashicorp/yamux. This is verified by interop tests.

## 5. Snapshots

| ID | Requirement |
|---|---|
| SNAP-001 | `ronin operator snapshot restore` accepts snapshots saved by Go Nomad 2.0.x. This is the **server migration path**. |
| SNAP-002 | `ronin operator snapshot save` produces snapshots Go Nomad 2.0.x can restore (rollback path). |
| SNAP-003 | `operator snapshot inspect` output matches. |
| SNAP-004 | Round-trip test: Go save → ronin restore → ronin save → Go restore → API state diff = ∅. |

## 6. Plugins

| ID | Requirement |
|---|---|
| PLG-001 | Host external task-driver and device plugins built with the go-plugin SDK (handshake, magic cookie, `PLUGIN_PROTOCOL_VERSIONS`, gRPC broker, stdio forwarding, reattach after agent restart). |
| PLG-002 | Conformance: podman, exec2 and nvidia device plugins (current releases) pass the driver lifecycle suite under ronin. |
| PLG-003 | CSI plugins work through the standard CSI gRPC spec (Apache-2.0, no clean-room concern). |
| PLG-004 | Nomad Autoscaler, nomad-pack, Levant and the Terraform provider work unchanged against ronin. Their own test suites are part of CI (nightly). |

## 7. Migration playbook (deliverable for Phase 4)

1. Upgrade the Go cluster to 2.0.x.
2. Take a snapshot.
3. Build a new ronin server group and restore the snapshot.
4. Point clients at the new servers (`server_join`). Go clients keep working (WIRE-001).
5. Roll clients to ronin one node pool at a time (drain → replace binary → restart, with alloc restore).
6. Rollback at any point: `snapshot save` from ronin → restore into Go servers (SNAP-002).
