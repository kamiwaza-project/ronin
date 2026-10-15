# Snapshot format

Status: draft from the Phase 0 codec spike (ADR-0013). Snapshots are the only on-disk format rsmad shares with Nomad (D-04, SNAP-001).

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `nomad operator snapshot save` from the Nomad 2.0.7 capture cluster: `fixtures/wire/rpc/nomad-2.0.7/snapshot.snap` | observed | Everything below |

## 1. Archive

A gzip-compressed tar archive with three files:

| File | Contents |
|---|---|
| `meta.json` | Raft snapshot metadata (example below) |
| `state.bin` | The FSM state, §2 |
| `SHA256SUMS` | `sha256sum` format (`<hex>␠␠<name>`) over `meta.json` and `state.bin` |

`meta.json` example:

```json
{"Version":1,"ID":"2-21-1792085205684","Index":21,"Term":2,
 "Peers":"kbAxMC44OS43Ny4xMDo0NjQ3",
 "Configuration":{"Servers":[{"Suffrage":0,"ID":"<uuid>","Address":"10.89.77.10:4647"}]},
 "ConfigurationIndex":1,"Size":25902}
```

- `ID` is `<term>-<index>-<unix millis>`. `Size` is the byte length of `state.bin`.
- `Peers` is base64 of a msgpack array of peer addresses (`91 b0 "10.89.77.10:4647"`), the legacy Raft peer encoding.

## 2. `state.bin`

One msgpack value (the header; observed as an empty map `0x80`), then records until end of file:

```
[record type u8][msgpack value]
```

Record values follow the msgpack rules in `rpc.md` §3. All 32 records of the capture round-trip byte-identically.

Observed record types and counts (empty cluster with one node, one job, one variable, one service registration): 0 ×1, 1 ×1, 2 ×13, 3 ×2, 4 ×1, 7 ×1, 9 ×2, 10 ×1, 13 ×1, 14 ×1, 22 ×1, 23 ×1, 28 ×2, 29 ×2, 30 ×1, 64 ×1.

- Type 2 is a table index: `{Key: <table name>, Value: <raft index>}` (`allocs`, `csi_plugins`, `deployment`, `evals`, …).
- Type 0 holds a node: the record contains the client's attribute map.

*Open:* the mapping of every record type to its table and value shape (Phase 1, from MPL-2.0 Nomad ≤ 1.6 sources and further captures), and how restore treats unknown types.
