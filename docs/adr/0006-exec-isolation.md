# ADR-0006: exec driver isolation

- Status: Accepted (2026-10-15: link libseccomp dynamically; D-13, OQ-13)
- Date: 2026-10-15
- Spec: [06-client.md §4](../spec/06-client.md#4-drivers), [12-decisions.md](../spec/12-decisions.md)

## Context

The `exec` driver runs a task in its own namespaces (mount, PID, IPC, UTS, network), pivots into a root built from host directories (`chroot_env`), applies cgroups v2 limits, a seccomp filter, a capability allow-list and `no_new_privs`, and must support signals, exec into the running task, and reattaching after an agent restart. The options are youki's `libcontainer` crate or our own implementation in `ronin-sys`.

## Evidence (Phase 0 spike)

`spikes/exec-libcontainer` (test-only, run with `./dev --privileged spikes/exec-libcontainer/run.sh`) drives libcontainer 0.7.0 (`default-features = false`, features `v2` and `libseccomp`) on a real kernel. All 5 tests pass:

| Requirement | Result |
|---|---|
| PID, UTS, mount, IPC, network and cgroup namespaces | Task is PID 1, has its own hostname, sees only its pivoted root and its own cgroup |
| Root from read-only bind mounts of host directories | Works (`/bin`, `/usr`, `/lib`, `/lib64`) |
| cgroups v2 limits | `memory.max` and `pids.max` set; exceeding memory triggers the OOM killer (`memory.events: oom_kill`) |
| seccomp | Filter installed (`Seccomp: 2`); listed syscalls fail with `EPERM` |
| Capabilities, `no_new_privs`, non-root user | Exactly the configured set, also for a non-root user via ambient capabilities; `NoNewPrivs: 1` |
| Exec into a running task | Joins the task's namespaces |
| Reattach after agent restart | `Container::load` from the state directory finds the running task; it can be signalled and reaped |
| Cleanup | `delete` removes the task's cgroup |

Findings:

1. **seccomp needs the C `libseccomp`.** Without the `libseccomp` feature, libcontainer skips the seccomp profile with only a log warning; running tasks without their filter is unacceptable, so the feature is mandatory. libseccomp is LGPL-2.1: link it dynamically, which rules out a fully static musl build of the client.
2. **PID 1 ignores unhandled signals.** The task is PID 1 of its PID namespace, and the kernel drops signals PID 1 has no handler for, so a plain program ignores SIGTERM (Nomad's default `kill_signal`). This applies to any implementation: ronin needs a minimal init as PID 1 that forwards signals and reaps children (as Docker does with `--init`).
3. **Dependency cost:** 106 crates with `v2` and `libseccomp` (systemd/D-Bus and cgroups v1 support are disabled). It pulls in `nix` 0.29 next to our 0.31, and `rust-criu` (checkpoint/restore; MIT licence file, but no licence field in its manifest, so cargo-deny needs a clarification entry).

## Decision

Use libcontainer for the `exec` driver, with `default-features = false, features = ["v2", "libseccomp"]`, behind the `TaskDriver` trait so it stays replaceable.

- Client builds link libseccomp dynamically (glibc builds); the CLI and server can still ship fully static musl binaries.
- ronin ships a small init for PID 1 (signal forwarding, child reaping), used by `exec` and `java`.
- When libcontainer enters the workspace (Phase 2), add a cargo-deny clarification for `rust-criu` (MIT, per its LICENSE file) and `libseccomp-dev` to the dev image.

## Alternatives considered

- **Own implementation in `ronin-sys`** using `nix`, `caps`, `landlock` and `seccompiler` (pure Rust BPF): fully static builds possible and fewer dependencies, but namespace setup, `pivot_root`, mount propagation, device and `/proc` masking, and exec into a running task are subtle and security-critical code that libcontainer already gets right and tests against runc's behaviour.
- **Shell out to runc or crun:** an external runtime binary on every client.
