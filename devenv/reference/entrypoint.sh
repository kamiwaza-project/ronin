#!/bin/sh
# Entrypoint for the reference Nomad agent (devenv/compose.yaml, profile "reference").
# The Nomad client manages cgroups v2. In a private cgroup namespace the root cgroup holds
# this container's processes, which blocks enabling controllers; move them to a leaf first.
# Then enable the controllers here, so Nomad's own write is a no-op: a healthcheck
# `podman exec` can land in the root cgroup at any time, and enabling a controller
# while a process sits there fails with EBUSY.
set -eu
mkdir -p /sys/fs/cgroup/init
for _ in 1 2 3 4 5 6 7 8 9 10; do
    # Snapshot the PIDs first (moving processes changes cgroup.procs), and use a plain loop:
    # a pipeline would spawn new processes in the root cgroup.
    # shellcheck disable=SC2013 # one integer PID per line; word splitting is intended
    for pid in $(cat /sys/fs/cgroup/cgroup.procs); do
        echo "$pid" >/sys/fs/cgroup/init/cgroup.procs 2>/dev/null || true
    done
    enabled=true
    # shellcheck disable=SC2013 # space-separated controller names; word splitting is intended
    for controller in $(cat /sys/fs/cgroup/cgroup.controllers); do
        echo "+$controller" >/sys/fs/cgroup/cgroup.subtree_control 2>/dev/null || enabled=false
    done
    if $enabled; then
        break
    fi
    sleep 0.2
done
# A fixed client node ID (`reference-cluster`, `reference-sched`), where the agent keeps its own.
if [ -n "${CLIENT_ID:-}" ]; then
    mkdir -p /tmp/nomad/client
    printf %s "$CLIENT_ID" >/tmp/nomad/client/client-id
fi
exec nomad "$@"
