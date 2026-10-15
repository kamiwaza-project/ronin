#!/bin/sh
# Entrypoint for the reference Nomad agent (devenv/compose.yaml, profile "reference").
# The Nomad client manages cgroups v2. In a private cgroup namespace the root cgroup holds
# this container's processes, which blocks enabling controllers; move them to a leaf first.
set -eu
mkdir -p /sys/fs/cgroup/init
# Snapshot the PIDs first (moving processes changes cgroup.procs), and use a plain loop:
# a pipeline would spawn new processes in the root cgroup.
# shellcheck disable=SC2013 # one integer PID per line; word splitting is intended
for pid in $(cat /sys/fs/cgroup/cgroup.procs); do
    echo "$pid" >/sys/fs/cgroup/init/cgroup.procs 2>/dev/null || true
done
exec nomad "$@"
