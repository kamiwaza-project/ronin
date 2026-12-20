# CLI

Status: Phase 1 baseline for the global options, errors, hints and the list commands (`status`, `job status`, `eval list`, `node status`). Later commands follow in the same form: scenario, recording, then this document.

## Sources (CR-1, CR-2)

| Source | Licence | Used for |
|---|---|---|
| Nomad CLI documentation, https://developer.hashicorp.com/nomad/commands | public docs | Command names, flag names and their meaning |
| Recordings of the `nomad` 2.0.7 CLI against the 2.0.7 reference agent: `fixtures/cli/recorded/*.json`, made by `fixtures/cli/record.sh` from `fixtures/cli/scenarios/*.toml` | observed | Everything under "Observed" |

Help and usage text is outside compatibility (CR-6): ronin writes its own. A recorded step marked `usage = true` keeps the reference's usage text only as evidence of flag names; a replay compares its stderr and exit code, not its stdout.

Citations name a recording step as `<scenario>/<step>`, e.g. `cli-lists/eval-list-json`.

## Recording procedure

- `record.sh` runs on the host. For each scenario it restarts the `reference` compose profile, waits for a ready node, and starts the recording proxy (`cargo xtask fixtures cli-proxy`) in the dev container with port 4747 published (`PUBLISH=4747:4747 ./dev …`).
- The reference CLI runs inside the reference container (`podman exec`, no tty) with `NOMAD_ADDR=http://host.containers.internal:4747`, so every request passes the proxy, which forwards it unchanged to the agent on `:4646` and logs the exchange. Steps with `address_override = true` bring their own address instead.
- Before a step, the proxy runs the step's `setup` API calls (API scenario steps, with their `wait` rules) directly against the agent; they are not recorded. The list steps of `cli-lists` run only after the jobs' allocations run and their evaluations are complete; the two jobs are registered one after the other, because the second evaluation's `SnapshotIndex` otherwise races the first job's writes.
- `cargo xtask fixtures cli-assemble` joins the proxy log with each step's stdout, stderr and exit code and normalises them (`normalize_cli` in `xtask/src/cli_fixtures.rs`): UUIDs become `<uuid:N>` by first appearance and an 8-character prefix of a known UUID `<id8:N>` with the same N; RFC 3339 times (not Go's zero time) and Unix nanoseconds become `<time>`; `15s ago` forms become `<ago>`; IPv4 addresses with or without port become `<addr>`. JSON objects in bodies and in stdout get their members sorted by key, keeping the text of every key and value, because Go writes map keys in random order (see `-json` below). A scenario's `[normalize] volatile_keys` apply to JSON bodies (`stats` of `/v1/agent/self`).
- Each scenario was recorded twice on fresh agents, and the recordings compared equal (`cargo xtask fixtures diff`), on 2026-12-20.

## Observed (nomad 2.0.7)

### Global options and environment

The general options, as the reference's usage text lists them (`cli-basics/unknown-flag`, stdout): `-address`, `-region`, `-namespace`, `-no-color`, `-force-color`, `-ca-cert`, `-ca-path`, `-client-cert`, `-client-key`, `-tls-server-name`, `-tls-skip-verify`, `-token`. The environment variables it names: `NOMAD_ADDR`, `NOMAD_REGION`, `NOMAD_NAMESPACE`, `NOMAD_CLI_NO_COLOR`, `NOMAD_CLI_FORCE_COLOR`, `NOMAD_CACERT`, `NOMAD_CAPATH`, `NOMAD_CLIENT_CERT`, `NOMAD_CLIENT_KEY`, `NOMAD_TLS_SERVER_NAME`, `NOMAD_SKIP_VERIFY`, `NOMAD_TOKEN`. The usage text gives the default address as `http://127.0.0.1:4646` (normalised to `http://<addr>` in the recording). `status` adds `-verbose` and `-ui`.

- `NOMAD_ADDR` sets the address like `-address` (every recorded step reaches the proxy through it; `cli-basics/unsupported-scheme`).
- `NOMAD_CLI_SHOW_HINTS=0` turns hints off (`cli-basics/hints-off`).

### Exit codes and usage errors

| Invocation | Exit | Output | Step |
|---|---|---|---|
| `nomad` (no command) | 127 | usage on stdout, stderr empty | `cli-basics/no-command` |
| `nomad nope` (unknown command) | 127 | the same usage as with no command, stderr empty | `cli-basics/unknown-command` |
| `nomad job` (group, no subcommand) | 1 | the group's usage on stdout, stderr empty | `cli-basics/group-without-subcommand` |
| `nomad status -nope` | 1 | stderr `flag provided but not defined: -nope` then `Error parsing arguments: "flag provided but not defined: -nope"`; the command's usage on stdout | `cli-basics/unknown-flag` |
| runtime errors (below) | 1 | stderr | |

No request is sent for any of these.

### Go `flag` parsing

- `--verbose` is accepted like `-verbose` (`cli-basics/double-dash-flag`, `cli-lists/status-double-dash-verbose`: the same request and output as `status-verbose`).
- Flag parsing stops at the first positional argument: `nomad job status web -json` prints `This command takes either no arguments or one: <job>` and `For additional help try 'nomad status -help'` on stderr (sic: `status`, not `job status`), exit 1, and sends no request (`cli-basics/flag-after-positional`).
- `-status=bogus` is passed on as `status=bogus` without a check; the empty answer prints `No evals found`, exit 0 (`cli-lists/eval-list-bogus-status`).

### Transport errors

- Refused connection: `Error querying jobs: Get "http://127.0.0.1:1/v1/jobs": dial tcp 127.0.0.1:1: connect: connection refused` (addresses normalised to `<addr>` in the recording), exit 1 (`cli-basics/refused-address`).
- Unknown scheme: `Error querying jobs: Get "nope://x/v1/jobs": unsupported protocol scheme "nope"`, exit 1 (`cli-basics/unsupported-scheme`, set through `NOMAD_ADDR`).

### Requests

The client sends `User-Agent: Go-http-client/1.1` and `Accept-Encoding: gzip` (every exchange's `request_headers`).

| Command | Requests | Step |
|---|---|---|
| `status`, `job status` (no ID) | `GET /v1/jobs`, then `GET /v1/agent/self` when a hint is printed | `cli-lists/status`, `job-status` |
| `status -namespace=*` | `GET /v1/jobs?namespace=%2A` | `cli-lists/status-all-namespaces` |
| `eval list` | `GET /v1/evaluations`, then `GET /v1/agent/self` when a hint is printed | `cli-lists/eval-list` |
| `eval list -per-page 1` | `GET /v1/evaluations?per_page=1` | `cli-lists/eval-list-per-page` |
| `eval list -job web` | `GET /v1/evaluations?job=web` | `cli-lists/eval-list-job` |
| `node status` (no ID) | `GET /v1/nodes`, then `GET /v1/agent/self` when a hint is printed | `cli-lists/node-status` |

`eval list -json -t x` and `-t '{{.Nope'` send the request before they fail (`cli-lists/eval-list-json-and-template`, `eval-list-bad-template`).

### Hints

- A hint goes to stderr after the output: two newlines, then `==> <text>: <url>` and a newline. Texts: `View and manage Nomad jobs in the Web UI` (`/ui/jobs`, `status`, `job status`), `View evaluations in the Web UI` (`/ui/evaluations`, `eval list`), `View and manage Nomad clients in the Web UI` (`/ui/clients`, `node status`) (`cli-lists/status`, `eval-list`, `node-status`).
- **The URL's base is the CLI's address**, not anything from the agent (Q6): through the proxy it is `http://host.containers.internal:4747/ui/jobs`, while the agent itself listens on `127.0.0.1:4646` (`cli-basics/hints-on`). The CLI still reads `GET /v1/agent/self` before printing a hint.
- No hint, and no `/v1/agent/self` request, after `-json` or `-t` output (`cli-lists/eval-list-json`, `eval-list-template`, `node-status-json`, with hints on), after `No evals found` (`cli-lists/empty-eval-list`), or with `NOMAD_CLI_SHOW_HINTS=0`. `No running jobs` does get one (`cli-lists/empty-status`).

### Empty lists

`No running jobs` (`status`, `job status`; `cli-lists/empty-status`, `empty-job-status`), `No evals found` (`cli-lists/empty-eval-list`), and `[]` for `eval list -json` (`cli-lists/empty-eval-list-json`).

### Tables

- A header row, then one row per item; columns are left-aligned and padded to the widest cell plus two spaces; the last column has no padding (the recordings' raw stdout; normalised IDs shift the alignment in the recorded text).
- Columns:
  - `status`, `job status`: `ID  Type  Priority  Status  Submit Date`; with `-namespace=*` a `Namespace` column after `ID` (`cli-lists/status-all-namespaces`). `-verbose` changes nothing for job IDs (`cli-lists/status-verbose`). Jobs come in the order of the API body, which is by ID here. `Submit Date` is an RFC 3339 time.
  - `eval list`: `ID  Priority  Triggered By  Job ID  Namespace  Node ID  Status  Placement Failures` (`cli-lists/eval-list`).
  - `node status`: `ID  Node Pool  DC  Name  Class  Drain  Eligibility  Status`; `-verbose` adds `Address` and `Version` after `Class` (`cli-lists/node-status`, `node-status-verbose`).
- IDs are shortened to their first 8 characters; `-verbose` prints them whole (`cli-lists/eval-list-verbose`, `node-status-verbose`).
- `<none>` stands for an empty Node ID (`eval list`) or node Class (`node status`).
- **`eval list` prints evaluations newest first**, the reverse of the API body, which lists them by ascending index: the table, `-json` and `-t` all show the later job's evaluation first (`cli-lists/eval-list`, `eval-list-json`, `eval-list-template`). Whether the CLI sorts by `CreateIndex` or reverses the list cannot be told from two evaluations.

### `-json`

- An array indented by four spaces, with a newline at the end (`cli-lists/eval-list-json`, `node-status-json`).
- A struct's keys come in alphabetical order; a map's keys come in Go map order, which differs between runs (`Drivers` in `node-status-json`; the recordings sort them, see the procedure).
- Keys the API body leaves out are printed with their zero values, and a key the CLI's type lacks is dropped; both are listed per type in `docs/protocol/cli-json.toml`. For `Evaluation`, 16 keys are added (`cli-lists/eval-list-json`). For `NodeListStub`, `HostVolumes` (`{}` in the body) is dropped (`cli-lists/node-status-json`).
- `CreateTime` and `ModifyTime` stay integers (Unix nanoseconds).
- **No HTML escaping** (Q5): the job ID `a&b<c` prints as `"JobID": "a&b<c"`, not as `&` and `<` (raw stdout of `cli-lists/eval-list-json`). The agent's body has it unescaped too.

### `-t`

- Go `text/template` over the same data as `-json`: `{{range .}}{{.ID}} {{end}}` prints full IDs, newest evaluation first, with the trailing space and a newline (`cli-lists/eval-list-template`). `{{.JobID}}` prints `a&b<c` unescaped (`cli-lists/eval-list-template-job-ids`).
- `-json` with `-t`: `Both json and template formatting are not allowed`, exit 1 (`cli-lists/eval-list-json-and-template`).
- A bad template: `Error formatting the data: template: :1: unclosed action`, exit 1 (`cli-lists/eval-list-bad-template`).

### Pagination

`eval list -per-page 1` prints the table, a blank line, `Results have been paginated. To get the next page run:`, a blank line, and `nomad eval list -per-page 1 -page-token <token>`, where the token is the answer's `X-Nomad-NextToken` header (`<CreateIndex>.<ID>` of the next evaluation) (`cli-lists/eval-list-per-page`).

## Open

- How `eval list` orders evaluations beyond two (sort by `CreateIndex` or reversal).
- Whether a non-empty `HostVolumes` in a node list is printed by `node status -json`.
- Relative times (`<ago>`), colour and terminal width: no recorded step prints them.
