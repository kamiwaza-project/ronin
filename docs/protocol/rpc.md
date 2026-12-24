# RPC wire protocol

Status: draft from the Phase 0 codec spike (ADR-0013). Covers the framing and msgpack rules observed on a Nomad 2.0.7 client↔server connection. Method-level request/response shapes are Phase 1 work (*open*).

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Recording of a Nomad 2.0.7 client↔server connection through a TCP proxy (`spikes/codec-msgpack/capture/capture.sh`), stored in `fixtures/wire/rpc/nomad-2.0.7/conns/` | observed | All framing facts below; the msgpack corpus |
| `github.com/hashicorp/yamux` `spec.md` | MPL-2.0 | yamux header layout, cross-checked against the capture |
| Nomad 2.0.7 binary build info (`go version -m`) | observed | yamux v0.1.2, go-msgpack/v2 v2.1.5, net-rpc-msgpackrpc/v2 v2.0.1 |

## 1. Connection

- The client opens a TCP connection to the server's RPC port (4647) and sends a single **preamble byte**. Observed: `0x06` (multiplexed connection, version 2), sent by the 2.0.7 client agent. *Open:* the other preamble values (plain RPC, Raft, TLS upgrade, streaming), from MPL-2.0 Nomad ≤ 1.6 and further captures.
- **ronin:** `0x52` is ronin's Raft preamble byte, ronin-internal (WIRE-005, ADR-0017): a Nomad server does not speak it. After it the dialer writes the 16 bytes of its Raft group ID, all zero while it knows none, then one kiyome-raft frame (u32 big-endian length, then postcard: the tag byte 16, the Raft ID of the server it is for, the request). A server closes a frame for another ID unanswered, reporting `rpc: refused <peer>: raft request failed: frame for another node` once per peer IP. So a fresh server at an address that a leader still dials for its predecessor, or that a leader of another group dials, neither answers for the old ID nor takes that leader's log. A server that knows another non-zero ID closes the connection unanswered, reporting `rpc: refused <peer>: Raft group <hex> is not ours` once per peer IP; equal IDs, or an unknown one on either side, are served. For both lines the server remembers 1024 refusals; one more, and it forgets them all, so a peer refused again is reported again (provisional). The prefix alone binds nobody: a server that knows no group adopts the sender's non-zero ID (`raft: joined group <hex>`) only after it answered that connection's AppendEntries with `Success` or `PartialSuccess`, and only if the leader it then follows is another member of its own effective membership. A vote, a conflicting append, or the first heartbeat of a foreign leader, which always succeeds, adopts nothing. The ID is stored in `<data_dir>/server/raft-group`; if that fails, the server keeps it in memory, reports `raft: cannot store the Raft group: <error>` once and retries every second. The file counts only while `raft.db` holds a vote or a log. Beside an empty `raft.db` it is left of a bootstrap that crashed: it is deleted at the start, and a bootstrapper draws a new ID. Without `raft.db` the server does not start (`gossip.md`, Lost Raft state). A file that holds no ID, or all zeros, stops the start (raft safety plan Q1, Q2, provisional). The prefix carries no version: servers from before it (R2b) and after it cannot exchange Raft requests, nor can servers from before and after the frames that name their target (kiyome-raft 0.10), so such a group is upgraded by restarting all its servers together. `0x06` opens ronin's msgpack-RPC session (§2), which serves only ronin-internal methods between ronin servers (WIRE-004, ADR-0017): `Ronin.Http` forwards a whole HTTP request to the leader (`{body, group, headers, leader, method, path_and_query}` → `{body, headers, status}`, bodies as one raw value, at most 16 MiB a value) and `Ronin.Elect` (`nil` → `nil`) asks a server to start an election, which a leader or a learner ignores (`transfer-leadership`). Any other method is the error `unknown method <name>`. A session closes after 90 s without an open stream, and a reply that is not fully written within 30 s (flush and FIN included) is cut: its stream is reset and the session's other streams go on, so a peer that stops reading cannot pin reply buffers (both values provisional). ronin's RPC listener refuses every other byte.
- **ronin: who a forwarded request is for** (WIRE-004; raft liveness plan Q7). A follower dials the address of the leader it last knew. A server that lost its data directory and was started again there with `-bootstrap-expect=1` leads another group at that address at once.
  - **The fields.** `leader` is the Raft node ID of the leader the request is for, `group` the sender's Raft group ID (16 bytes, as an array of integers), nil while it knows none.
  - **The check.** A server answers a request, a read too, only if `leader` is its own node ID and the groups are equal or one side knows none. Otherwise it applies nothing and answers the error `No cluster leader` at once. The sender does not repeat the request: its client gets that text as a 500.
  - **What stays open.** A follower that has not learned its group yet names none, and the node ID can be equal too: a leader that was rebuilt with `-bootstrap-expect=1` under its kept `node-id` still answers it. Such a write is acknowledged by the new group and lost.
  - **Servers from before this check (2026-12-24)** name no leader and do not look for one. What such a server forwards to a newer one is refused with the error ``missing field `leader` ``, a 500 for its client, and nothing is applied. What a newer server forwards to such a leader is answered without the check, as before. So the check holds only once all servers of a group have it: upgrade by restarting them all together.
- **ronin: Raft timers** (RFT-002; raft liveness plan Q1, Q5, provisional).
  - **Heartbeats and elections.** A leader sends each follower a heartbeat every 90 ms, so in an idle group no contact gets older than about 95 ms. A follower calls an election 1.5 to 2.5 s after its leader's last contact: the leader's lease of 1 s, its own timeout of 500 to 1000 ms, then up to 450 ms until openraft looks at its timers. After a crash of the leader a group of three took writes again after 1.7 to 2.1 s (measured 2026-12-24).
  - **One AppendEntries** may take 300 ms, the follower's write to its disk included (raft liveness plan Q5). Until it is answered or given up, that follower gets no other request, no heartbeat either. So after one exchange without an answer, or while a large entry crosses, a contact is up to about 400 ms old, and older while the entry is sent again. That is over the default `LastContactThreshold` of 200 ms: `autopilot/health` shows the server unhealthy for that moment. It costs no election.
  - **Large entries** (raft liveness plan Q5).
    - **The limit.** An entry of the Raft log has at most 16 MiB and cannot be split. A larger write is refused before it is proposed (`http-api.md`, "Large writes"). A plan carries its job once, not in each allocation.
    - **An evaluation that cannot be written.** When its plan, or a worker's write of the evaluation itself, is over the limit, the log goes on. The evaluation is tried three times, 1 s and 20 s apart, and ends as `failed`. Its job stays unplaced until something evaluates it again (a new version of the job, `job eval`). stderr says once `raft: evaluation <id> cannot be written: <why>`; after 1024 such evaluations the server forgets which it named.
    - **What grows with the cluster** goes in several entries: each periodic launch in one of its own, a garbage collection in parts of at most 10,000 objects of a kind, evaluations that the leader cancels or fails 100 at a time. If the leader is lost between two of them, the rest is left to the next leader, as if nothing had been taken up yet; launches are not caught up.
    - **Drains and deployment writes** stay one entry each, since their marks and evaluations belong together. Over the limit they halt the log, and so does any other write of the leader's own.
    - **Requests.** Entries that wait together, as for a follower that is behind, go in requests of at most 16 MiB and 300 entries.
    - **The link.** A request of 16 MiB needs about 500 Mbit/s: it crossed a link of 560 Mbit/s at the first try, 500 to 540 took two and 460 took 13 to 27 (measured 2026-12-24, release build). **Limit:** on a slower link a request that 300 ms cannot carry never arrives. It is sent again for ever, later entries wait behind it, and the follower calls elections. Without another majority the group takes no writes.
    - **Limit: a log from before this limit (2026-12-24)** may hold a larger entry. Such an entry never reaches another server: the leader tries tens of thousands of times a second, which keeps about one core busy per server it is for, and sends that server nothing else, no heartbeat either. Nothing is logged. Tried 2026-12-24 with a lowered limit:
      - *A server that joins a single server* never catches up, so it never becomes a voter. The single server goes on. The way out is to let it write: once the entry is purged, after up to about 18,400 further entries (a snapshot every 8192, and 10,240 entries kept behind it), the joiner gets the snapshot and catches up at once. A restart does not help, nor does a snapshot by itself.
      - *A group of voters* can stop. A new leader, so also a restart of the group, first compares logs near the middle of its own. The middle is taken by index, not of the entries still kept. If the entry lies in the newer half by index, which in a purged log can be every entry it still holds, this concerns every follower, also one that holds the entry already: no write commits and an election follows every few seconds. No way out was found, as the entry is purged only after further writes. With 300 later entries the same group went on normally. So before an upgrade from an earlier build, let the group write until the entry is purged.
  - **Pauses.** After an exchange that ended without an answer (refused, reset, closed) the leader waits 50 ms before it dials that peer again, doubling to 500 ms; after a snapshot chunk 50 ms, then 500 ms. An exchange that timed out has waited already. After five failures of one chunk in a row the transfer starts again.
  - **Snapshots** go in chunks of 512 KiB, one exchange each. The leader sends no heartbeat to that peer meanwhile, but each arriving chunk counts as one. So a voter calls no election as long as a chunk arrives every 1.5 s, which needs a link of about 350 KiB/s. One chunk may take 30 s, the last one with the install.
  - **A long install costs no election.** While a server installs a snapshot (3.3 to 3.8 s were measured for an archive of 100 MB) it takes no heartbeat. So it calls no election from the last chunk until the install has ended, and then counts its timer anew (kiyome-raft 0.12). Two limits stay. A vote request or an append that arrives during the install is answered after it. And for up to 1 s after the install, the leader's lease, a voter refuses its vote to other candidates, also when the leader died meanwhile. The snapshot is not sent again as long as the install fits into the 30 s of its last chunk: an archive of up to about 800 MB, estimated from that measurement, not tried.
- **ronin: limits of the `0x06` sessions** (WIRE-004; all values provisional).
  - **Read budget.** All sessions of a listener share one budget of 256 MiB for the requests they read and serve. Reading a request takes up to twice its size; it then holds its size until it is answered, a write also when its caller has gone. A write answered because its leader lost its majority goes on without holding any. A read the budget cannot cover ends its stream at once, unanswered.
  - **Request header.** The whole header must arrive within 30 s of its first byte. A later one gets no answer, and its stream ends. A stream that is idle between requests has no such limit.
  - **Request body.** The whole body must arrive within 30 s of its header, however steadily it comes, so a stalled peer cannot hold the budget for ever. A later one is the error `no request body within 30s`, and its stream ends.
  - **What the caller sees.** A stream ended by one of these rules is not reset: the caller gets the error, or a closed stream. ronin's own caller reads while it writes, so a large request that is refused fails at once, also while more than the stream window (256 KiB) is still to be sent.
  - **Reply budget.** The encoded answers of `Ronin.Http` share a second budget of 256 MiB: each holds its size until it is written or cut. No answer waits for room, so one peer that does not read holds up nobody else's. While its unread answers fill the budget, though, the reads (`GET`) other followers forward are refused as well. Without room the answer to a `GET` is dropped at once and its caller gets the error `the leader is short of room for answers; repeat the read`. Any other method's answer is still sent, not counted: its write is already committed, and an error would invite a second one. Errors and `Ronin.Elect` hold nothing.
  - **Long-polls.** A server forwards `GET`s carrying `index` over a session of their own, everything else over another. A session holds at most 256 streams, so any number of long-polls leaves writes their streams; a long-poll above that waits for a stream.
  - **Timeouts.** A forwarded long-poll times out after 667.5 s, the longest wait with its jitter and 30 s more. Every other call, waiting for a stream included, times out after 90 s. A write that times out may still commit later. So may one whose session breaks before its answer came, and it may be committed already: the caller cannot tell. A write whose leader lost its majority does not time out: it is answered after 2 s, and one whose leader stepped down once that server has known no leader for 5 s (`http-api.md`, "A leader that lost its majority").
- After the preamble, both directions carry **yamux** frames. Each frame has a 12-byte header, all fields big-endian:

  | Field | Size | Values |
  |---|---|---|
  | version | 1 | 0 |
  | type | 1 | 0 data, 1 window update, 2 ping, 3 go away |
  | flags | 2 | 1 SYN, 2 ACK, 4 FIN, 8 RST |
  | stream ID | 4 | odd: client-opened, even: server-opened; 0 for session pings and go away |
  | length | 4 | data: payload bytes that follow; window update: window delta; ping: opaque value; go away: reason code |

- The server also opens streams on the same session to call client endpoints (observed: `FileSystem.Stat`, `Allocations.Stats`, `Allocations.Checks` for `nomad alloc fs/status`).

## 2. Streams

- The stream opener's first payload byte is the **stream RPC type**. Observed: `0x01` (msgpack RPC) on every stream. **ronin gap:** ronin's session neither sends nor expects this byte, so ronin servers talk to each other but a Nomad client cannot call ronin yet; it comes with the client RPC (Phase 2). *Open:* the streaming-RPC type used by logs, exec and event streams, which the capture did not exercise (the CLI read logs from the client's HTTP API directly).
- A msgpack-RPC stream carries consecutive msgpack values with no further length framing:
  - request: header `{Seq u64, ServiceMethod string}`, then the request body;
  - response: header `{Error string, Seq u64, ServiceMethod string}`, then the response body. `Error` is empty on success.
- Streams are reused for several sequential calls (observed: 32 calls over 7 streams). `Seq` increases per call.

## 3. msgpack encoding

Nomad encodes with go-msgpack v2. All rules below hold for 161 of 161 captured messages, including the snapshot records (`snapshot.md`). They re-encode byte-identically from a generic value tree:

- **Strings are old-spec raw:** fixraw `0xa0–0xbf`, raw16 `0xda`, raw32 `0xdb`. No `str8`, `bin` or ext values appeared (a 36-character token is `da 00 24 …`).
- **Unsigned integers** use the smallest unsigned form (`cc`/`cd`/`ce`/`cf`).
- **Signed integers** use a positive fixint up to 127. Otherwise they take the smallest signed form, even when positive: 300 is `d1 01 2c`. A decoder must keep "signed" separate from "unsigned" to re-encode identically.
- **Floats** keep their width. Only float64 (`cb`) was observed.
- **`time.Time`** values are 15 raw bytes, Go's binary time form: version `0x01`, seconds since year 1 (u64), nanoseconds (u32), zone offset in minutes (i16, `-1` for UTC). Other timestamps are `int64` Unix nanoseconds (`CreateTime`, `ModifyTime`). A `time.Duration` is a signed int64 of nanoseconds.
- **Embedded struct pointers:** when an embedded struct is a nil pointer, its promoted fields are still written, each as nil (observed on identity claims).
- **Duplicate keys:** when two embedded structs promote fields of the same name, both are written: the identity claims map in `ACL.WhoAmI` carries `NodePool` twice. Decoders must accept duplicate keys there.
- **Nil map values:** maps of pointers can hold nil values (allocated task lifecycles: `map[string]*TaskLifecycleConfig`).
- **Structs** are maps keyed by field name in **byte-wise sorted order** (426 of 426 struct maps). Nil pointers, slices and maps are msgpack nil.
- **Go maps** (`map[string]…`, e.g. node `Attributes`, `Drivers`, `Meta`, scoring metadata) are written in Go's **random iteration order** (16 maps observed unsorted, and the same node's drivers in different orders in two `Node.Register` calls). Byte-identical re-encoding of a decoded map therefore needs the original entry order. For values ronin creates, any order is accepted by Go decoders.

The `rmpv` crate re-encodes only 91 of 161 messages identically (it writes `str8` and unsigned forms).

## 4. Methods observed

`Status.Ping`, `Node.Register`, `Node.UpdateStatus`, `Node.GetClientAllocs`, `Node.UpdateAlloc`, `Alloc.GetAllocs`, `ACL.WhoAmI`, `Variables.Read`, `ServiceRegistration.Upsert`, `ServiceRegistration.DeleteByID`, and the server-to-client calls `FileSystem.Stat`, `Allocations.Stats` and `Allocations.Checks`.

Captures contain the throwaway dev cluster's node secret as `AuthToken`; it has no meaning outside the recording.

## 5. Open items (Phase 1)

- TLS upgrade preamble and mTLS (WIRE-006).
- Streaming RPC framing (logs, exec, event stream) and server-to-server forwarding.
- Per-method request/response schemas, in the fixture format of `fixtures/api`.
- Field-level types: `docs/protocol/schema/` (base from MPL v1.6.5, overlay for 2.0.7).
