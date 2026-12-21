# shellcheck shell=sh
# The egress-probe step of fixtures/cli/record.sh (fixtures/README.md,
# "Network isolation"), sourced by record.sh and egress-probe-test.sh.
# Needs ROOT (the repository) and RAW (where egress-probe.txt goes).

# The local probe targets, one per line, without comments and blanks; none
# without the untracked fixtures/cli/egress-targets.local. Fails when the
# file is there but cannot be read.
egress_targets() {
    local_file="$ROOT/fixtures/cli/egress-targets.local"
    [ -e "$local_file" ] || return 0
    content=$(cat "$local_file") || return 1
    echo "$content" | sed -e 's/#.*//' -e 's/[[:space:]]//g' | grep . || true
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
# is no way out: exit 0 and print the probe's success line. Then checks that
# the probed agents are exactly those `up -d` starts. Anything else aborts.
egress_probe() {
    probe=$(cat "$ROOT/fixtures/cli/egress-probe.sh") || egress_abort "no egress-probe.sh"
    targets=$(egress_targets) || egress_abort "cannot read fixtures/cli/egress-targets.local"
    services=$(agent_services "$1") || egress_abort "cannot list the services of profile $1"
    probed=''
    for service in $services; do
        echo "== $service" >>"$RAW/egress-probe.txt"
        out=$("$ROOT/dev" compose --profile "$1" run --rm --no-deps \
            -e EGRESS_TARGETS="$targets" --entrypoint /bin/sh "$service" -c "$probe" 2>&1) ||
            { echo "$out" >>"$RAW/egress-probe.txt"; egress_abort "$service would reach outside the host"; }
        echo "$out" >>"$RAW/egress-probe.txt"
        # An empty or broken probe exits 0 too; only the exact success line
        # proves it ran through (a tty's CR stripped).
        printf '%s\n' "$out" | tr -d '\r' | grep -qx 'egress probe: no way out' ||
            egress_abort "$service: the probe did not print its success line"
        probed="$probed$service
"
    done
    [ -n "$probed" ] || egress_abort "profile $1 has no agent to probe"
    starts=$(agent_services "$1") || egress_abort "cannot list the services of profile $1"
    [ "$(printf '%s' "$probed" | sort)" = "$starts" ] ||
        egress_abort "profile $1 starts agents that were not probed"
}
