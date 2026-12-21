# shellcheck shell=sh
# The egress-probe step of fixtures/cli/record.sh (fixtures/README.md,
# "Network isolation"), sourced by record.sh and egress-probe-test.sh.
# Needs ROOT (the repository) and RAW (where egress-probe.txt goes).

# The local probe targets, one per line, without comments and blanks; none
# without the untracked fixtures/cli/egress-targets.local.
egress_targets() {
    local_file="$ROOT/fixtures/cli/egress-targets.local"
    [ -f "$local_file" ] || return 0
    sed -e 's/#.*//' -e 's/[[:space:]]//g' "$local_file" | grep . || true
}

# The services `compose --profile $1 up -d` starts, the relay excepted (it
# has a second network by design and runs no agent), sorted, one per line.
agent_services() {
    all=$("$ROOT/dev" compose --profile "$1" config --services 2>/dev/null) || return 1
    echo "$all" | grep -vx 'nomad-cluster-cli' | grep . | sort || true
}

egress_abort() {
    [ ! -f "$RAW/egress-probe.txt" ] || cat "$RAW/egress-probe.txt" >&2
    echo "ABORT: $*; no agent was started" >&2
    exit 1
}

# Runs egress-probe.sh in place of each agent of profile $1, with the
# agent's own compose settings (network, DNS); every one must prove there
# is no way out. Then checks that the probed agents are exactly those
# `up -d` starts. Anything else aborts.
egress_probe() {
    probe=$(cat "$ROOT/fixtures/cli/egress-probe.sh") || egress_abort "no egress-probe.sh"
    targets=$(egress_targets)
    services=$(agent_services "$1") || egress_abort "cannot list the services of profile $1"
    probed=''
    for service in $services; do
        echo "== $service" >>"$RAW/egress-probe.txt"
        "$ROOT/dev" compose --profile "$1" run --rm --no-deps \
            -e EGRESS_TARGETS="$targets" --entrypoint /bin/sh "$service" -c "$probe" \
            >>"$RAW/egress-probe.txt" 2>&1 || egress_abort "$service would reach outside the host"
        probed="$probed$service
"
    done
    [ -n "$probed" ] || egress_abort "profile $1 has no agent to probe"
    starts=$(agent_services "$1") || egress_abort "cannot list the services of profile $1"
    [ "$(printf '%s' "$probed" | sort)" = "$starts" ] ||
        egress_abort "profile $1 starts agents that were not probed"
}
