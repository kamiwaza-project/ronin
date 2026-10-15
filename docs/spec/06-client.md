# 06 — Client

## 1. Agent lifecycle

- **CLT-001** Start → load config → fingerprint → restore state DB → reattach running tasks → register node (with node identity, 2.0.x) → heartbeat → watch allocations (blocking RPC) → reconcile alloc runners.
- **CLT-002** Disconnected mode: keep tasks running, buffer alloc updates, and reconcile on reconnect per `disconnect` block semantics.
- **CLT-003** Restart safety: killing the agent with SIGKILL at any point MUST NOT orphan or duplicate tasks. Crash-injection tests at every persistence point enforce this.
- **CLT-004** `default_ineligible` (2.0.3), `drain_on_shutdown`, `node_pool`, `meta` and dynamic node metadata API.

## 2. Fingerprinting

CPU (model, cores, MHz, reservable cores, NUMA), memory, storage, network interfaces + host networks, kernel/OS/arch, cgroups v2 controllers, `unique.*` attributes, cloud environment (AWS/GCE/Azure/DigitalOcean IMDS with timeouts), Consul/Vault reachability, driver and plugin health. Every fingerprinter reads from an injected `HostProbe` trait, and fixtures for real hosts live in `fixtures/fingerprint/`.

## 3. Alloc & task runners

- **RUN-001** Alloc runner hooks: alloc dir, network (netns/CNI/bridge), group services, Consul/Connect sidecar bootstrap, CSI and host volumes, identity, upstream allocs (`ephemeral_disk.migrate`), health watcher, checks, `disconnect`, `max_run_duration`.
- **RUN-002** Task runner hooks: validate, identity, task dir, logmon, dispatch payload, artifacts, Vault/Consul tokens, templates, devices, volumes, services, scripts checks, stats, shutdown delay, `kill_timeout`/`kill_signal`, lifecycle ordering.
- **RUN-003** Restart policy (`mode = fail|delay`, attempts, interval, `render_templates`) and task events with Nomad-compatible types and messages.
- **RUN-004** Each runner is a state machine with explicit states. Transitions are pure and table-tested. I/O is injected.

## 4. Drivers

Common trait `TaskDriver` (fingerprint, start, wait, stop, destroy, inspect, stats, signal, exec, exec-streaming, recover handle). It is the same capability model as Nomad's driver plugin API, so built-in and external drivers are interchangeable.

| Driver | Implementation | Notes |
|---|---|---|
| `raw_exec` | `tokio::process` + cgroup v2 placement | `oom_score_adj`, `denied_host_uids/gids` |
| `exec` | youki `libcontainer` (`default-features = false`, features `v2` + `libseccomp`): namespaces (mount, pid, ipc, uts, net via netns), `pivot_root` into a root built from `chroot_env`, cgroup v2 limits, seccomp default profile, capabilities allow-list, `no_new_privs` | ADR-0006. The task runs under a small rsmad init as PID 1 that forwards signals and reaps children (a plain PID 1 ignores SIGTERM). |
| `docker` | `bollard` | Full config surface incl. auth helpers, `allowed_modes` (2.0.4), image GC, `pull_activity_timeout`, log collection, port maps, mounts (alloc logs **read-only**, 2.0.1), `pids_limit`, devices, `infra_image` for bridge networking. |
| `java` | exec isolation + JVM args | |
| `qemu` | process + QMP socket graceful shutdown | |
| external | `rsmad-plugin-host` (go-plugin gRPC, `tonic`) | PLG-001/002 |

## 5. Networking

`rsmad-network`: bridge mode (`nomad` bridge, `bridge_network_subnet`, iptables/nftables rules equivalent to the CNI chain Nomad generates), user CNI configs (`cni_path`, `cni_config_dir`), port mapping (static/dynamic, `host_network`), DNS config, hostname. Netlink is accessed via `rtnetlink`/`netlink-packet-route`. Integration tests run in privileged CI VMs (see [08](08-testing.md#ci)).

## 6. Consul / Connect / Vault

- Service registration and checks to Consul (agent API), with Consul workload identity tokens, token fallback (2.0.4), and Connect sidecar task injection (Envoy) with bootstrap via `consul connect envoy`-equivalent config. Gateways (ingress/terminating/mesh).
- Vault: JWT login with workload identity, lease renewal, `change_mode`. Thin in-house Consul and Vault clients on `reqwest` (ADR-007).

## 7. Templates

- **TPL-001** `rsmad-gotemplate` implements Go `text/template` (parse, actions, pipelines, range/with/define/block, whitespace trimming, the built-in functions, and identical error messages for `-t` output). It wraps `gotmpl` (ADR-0012); conformance is a differential test against goldens from Go 1.27 (`fixtures/gotemplate`).
- **TPL-002** `rsmad-template` implements the consul-template function set that Nomad exposes, including Nomad-specific functions (`nomadVar`, `nomadVarList`, `nomadService`, `nomadServices`), Consul (`key`, `keyOrDefault`, `ls`, `tree`, `service`, `services`, `connect`, `caRoots`, `caLeaf`), Vault (`secret`, `secrets`, `pkiCert`), and helpers (`env`, `file` with sandbox, `sockaddr`, `toJSON`, `parseJSON`, `split`, `join`, …).
- **TPL-003** Change modes (`noop`, `restart`, `signal`, `script`), `splay`, `wait`, `error_on_missing_key`, `once`, `run_on_first_render` (2.0.4) for `change_script`, and permissions/uid/gid.
- **TPL-004** A conformance corpus compares rendered output against consul-template (MPL-2.0, may be run as a black box) for ≥ 500 template cases.

## 8. Artifacts, logs, filesystem

- Artifacts: http(s), s3, gcs, git, hg, file. Archive extraction (tar.gz/bz2/xz/zst, zip). `checksum`. `mode = any|file|dir`. Sandboxed in a landlock-restricted subprocess (Nomad's `artifact` sandbox options are honoured). Limits (`decompression_*_limit`) apply.
- Logs: per-task stdout/stderr FIFO collector with rotation (`max_files`, `max_file_size`), `disabled` logging, and read-only bind mounts for isolated drivers. CVE-2026-6959-class symlink abuse is prevented by `openat2(RESOLVE_BENEATH)`.
- FS API: `ls`, `stat`, `cat`, `readat`, `stream`, `logs`. Every path resolves with `RESOLVE_BENEATH` semantics.

## 9. Volumes

Host volumes, dynamic host volumes (plugin protocol per Nomad docs, with plugin validation per CVE-2026-7474), CSI (node stage/publish, controller via servers), `ephemeral_disk` sticky/migrate.
