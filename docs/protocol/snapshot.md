# Snapshot format

Status: draft from the Phase 0 codec spike (ADR-0013). Snapshots are the only on-disk format ronin shares with Nomad (D-04, SNAP-001).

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

Record values follow the msgpack rules in `rpc.md` §3. Every record of the capture round-trips byte-identically (`kiyome-codec` corpus test).

ronin decodes one `state.bin` within 2^28 decoded msgpack elements in all, header and records together (`ronin_state::MAX_RESTORE_ELEMENTS`, ten times a 10 000-job save, rounded up); more is refused with `snapshot exceeds <n> decoded elements`. This is ronin's own limit, not Nomad's; the capture takes 4 303.

Record types observed so far, with the stored type (checked by `cargo xtask schema-check`, `docs/protocol/schema/samples.toml`):

| Type | Stored value |
|---|---|
| 0 | Node |
| 1 | Job (current version) |
| 2 | Table index `{Key: <table name>, Value: <Raft index>}` (`allocs`, `csi_plugins`, `deployment`, `evals`, …) |
| 3 | Evaluation |
| 4 | Allocation |
| 7 | JobSummary |
| 9 | Job (each stored version) |
| 10 | Deployment |
| 13 | SchedulerConfiguration |
| 14 | ClusterMetadata |
| 22 | VariableEncrypted |
| 23 | Variable usage per namespace (`VariablesQuota`: `{Namespace, Size, CreateIndex, ModifyIndex}`) |
| 28 | NodePool |
| 29 | JobSubmission (the submitted job source) |
| 30 | RootKeyMeta |
| 64 | Namespace |

*Open:* the record types of tables the captures have not populated yet (ACL, CSI, deployments with canaries, …), and how restore treats unknown types.
