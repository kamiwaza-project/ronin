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

# The relay of profile $1: no agent, a second network by design; it
# publishes the agent API on 127.0.0.1:4646 and is the probe's control.
egress_relay() {
    case $1 in
        reference-cluster | reference-sched) echo nomad-cluster-cli ;;
        *) echo nomad-reference-cli ;;
    esac
}

# Takes every reference profile down: they share addresses and :4646.
down_all() {
    for p in reference reference-server reference-gossip reference-cluster reference-sched; do
        "$ROOT/dev" compose --profile "$p" down >/dev/null 2>&1 || true
    done
}

# Waits until `curl $1` prints at least $2 matches of $3.
reference_wait_for() {
    tries=0
    until [ "$(curl -fsS "$1" 2>/dev/null | grep -o "$3" | wc -l)" -ge "$2" ]; do
        tries=$((tries + 1))
        [ "$tries" -lt 90 ] || { echo "reference: no $2 x $3 in $1" >&2; exit 1; }
        sleep 1
    done
}

# Waits until profile $1, started by egress_start, can be recorded: the
# dev agent's node ready; the server a leader; a cluster's leader, voters
# and ready nodes, then settled.
reference_wait() {
    api=http://localhost:4646
    case $1 in
        reference) reference_wait_for "$api/v1/nodes" 1 '"Status":"ready"' ;;
        reference-server | reference-gossip) reference_wait_for "$api/v1/status/leader" 1 ':4647' ;;
        reference-cluster | reference-sched)
            reference_wait_for "$api/v1/status/leader" 1 ':4647'
            nodes=3
            if [ "$1" = reference-cluster ]; then
                reference_wait_for "$api/v1/operator/raft/configuration" 3 '"Voter":true'
                nodes=2
            fi
            reference_wait_for "$api/v1/nodes" "$nodes" '"Status":"ready"'
            # Each client writes its node once more some seconds after it
            # is ready; settled means no node write for 30 s in a row.
            last='' quiet=0 tries=0
            while [ "$quiet" -lt 30 ]; do
                now=$(curl -fsS "$api/v1/nodes" | grep -o '"ModifyIndex":[0-9]*' | tr '\n' ' ')
                if [ "$now" = "$last" ]; then quiet=$((quiet + 1)); else quiet=0 last=$now; fi
                tries=$((tries + 1))
                [ "$tries" -lt 180 ] || { echo "$1: the nodes never settled" >&2; exit 1; }
                sleep 1
            done
            ;;
        *) echo "reference_wait: no such profile: $1" >&2; exit 1 ;;
    esac
}

# The services of profile $1, the relays excepted, sorted, one per line.
agent_services() {
    all=$("$ROOT/dev" compose --profile "$1" config --services 2>/dev/null) || return 1
    echo "$all" | grep -vx -e nomad-cluster-cli -e nomad-reference-cli | grep . | sort || true
}

egress_abort() {
    [ ! -f "$RAW/egress-probe.txt" ] || cat "$RAW/egress-probe.txt" >&2
    echo "ABORT: $*; no agent was started" >&2
    exit 1
}

# Runs egress-probe.sh in place of each agent of profile $1, with the
# agent's own compose settings (network, DNS); every one must prove there
# is no way out: exit 0 and print the probe's success line. Anything else
# aborts.
egress_probe() {
    probe=$(cat "$ROOT/fixtures/cli/egress-probe.sh") || egress_abort "no egress-probe.sh"
    targets=$(egress_targets) || egress_abort "cannot read fixtures/cli/egress-targets.local"
    services=$(agent_services "$1") || egress_abort "cannot list the services of profile $1"
    [ -n "$services" ] || egress_abort "profile $1 has no agent to probe"
    for service in $services; do
        egress_run "$service" "$ROOT/dev" compose --profile "$1" run --rm --no-deps -e EGRESS_TARGETS="$targets" \
            -e EGRESS_RELAY="$(egress_relay "$1")" --entrypoint /bin/sh "$service"
    done
}

# Runs the probe ($probe) as `"$@" -c "$probe"` in place of agent $1.
egress_run() {
    label=$1
    shift
    echo "== $label" >>"$RAW/egress-probe.txt"
    out=$("$@" -c "$probe" 2>&1) ||
        { echo "$out" >>"$RAW/egress-probe.txt"; egress_abort "$label would reach outside the host"; }
    echo "$out" >>"$RAW/egress-probe.txt"
    # An empty or broken probe exits 0 too; only the exact success line
    # proves it ran through (a tty's CR stripped).
    printf '%s\n' "$out" | tr -d '\r' | grep -qx 'egress probe: no way out' ||
        egress_abort "$label: the probe did not print its success line"
}

# The probe of the spike scripts, which start agents with a plain `podman
# run`: $1 names them, the rest is their own `podman run` network and DNS
# flags, EGRESS_RELAY (a control container on that network answering on
# 4646) and EGRESS_SUBNETS (the network's third octet), the image last.
egress_probe_podman() {
    probe=$(cat "$ROOT/fixtures/cli/egress-probe.sh") || egress_abort "no egress-probe.sh"
    targets=$(egress_targets) || egress_abort "cannot read fixtures/cli/egress-targets.local"
    label=$1
    shift
    egress_run "$label" podman run --rm -e EGRESS_TARGETS="$targets" --entrypoint /bin/sh "$@"
}

# Checks the created, not yet started, container of every agent of
# profile $1: one internal network alone, no search domain, no port.
egress_check_created() {
    services=$(agent_services "$1") || egress_abort "cannot list the services of profile $1"
    [ -n "$services" ] || egress_abort "profile $1 has no agent to check"
    for service in $services; do
        got=$(podman container inspect --format \
            '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}|{{.HostConfig.DnsSearch}}|{{.HostConfig.PortBindings}}' \
            "ronin_${service}_1") || egress_abort "$service: no container was created"
        case $got in
            'ronin_cluster |[.]|map[]' | 'ronin_reference |[.]|map[]') ;;
            *) egress_abort "$service was created with a way out: $got" ;;
        esac
    done
}

# Starts profile $1 (the only way record.sh starts an agent): the relay
# alone, the probe, then every container created but not started, checked,
# and only then started; --no-recreate starts exactly the checked ones.
egress_start() {
    "$ROOT/dev" compose --profile "$1" up -d "$(egress_relay "$1")" >/dev/null ||
        egress_abort "cannot start the relay of profile $1"
    egress_probe "$1"
    "$ROOT/dev" compose --profile "$1" up --no-start >/dev/null || egress_abort "cannot create profile $1"
    egress_check_created "$1"
    "$ROOT/dev" compose --profile "$1" up -d --no-recreate >/dev/null
}
