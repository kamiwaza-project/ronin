#!/bin/sh
# Records CLI scenarios: the reference `nomad` binary runs in the reference
# container and reaches its agent through the recording proxy
# (`cargo xtask fixtures cli-proxy`), which runs in the dev container.
# Each scenario gets a fresh reference agent, or with `profile =
# "reference-cluster"` a fresh cluster (three servers, two clients), whose
# CLI runs in its own container.
#   fixtures/cli/record.sh [OUTDIR] [SCENARIO.toml ...]
# OUTDIR defaults to fixtures/cli/recorded; scenarios default to all.
# Runs on the host; needs podman, curl and port 4747 free.
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-fixtures/cli/recorded}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- "$ROOT"/fixtures/cli/scenarios/*.toml
PROXY=http://localhost:4747
proxy_pid=

stop_proxy() {
    if [ -n "$proxy_pid" ]; then
        curl -fsS -X PUT "$PROXY/__stop" >/dev/null 2>&1 || true
        wait "$proxy_pid" 2>/dev/null || true
        proxy_pid=
    fi
}
trap stop_proxy EXIT
trap 'stop_proxy; exit 1' INT TERM

# Waits until `curl $1` prints at least $2 matches of $3.
wait_for() {
    tries=0
    until [ "$(curl -fsS "$1" 2>/dev/null | grep -o "$3" | wc -l)" -ge "$2" ]; do
        tries=$((tries + 1))
        [ "$tries" -lt 90 ] || { echo "reference: no $2 x $3 in $1" >&2; exit 1; }
        sleep 1
    done
}

# Network isolation (fixtures/README.md): before any cluster agent starts,
# a container on the cluster network must find no way out: no search
# domain, no default route, no DNS answer for an outside name, no TCP
# connection to an outside address. Anything else aborts the recording.
egress_probe() {
    image=$(podman container inspect --format '{{.Image}}' "$CONTAINER")
    if ! podman run --rm --network ronin_cluster --dns-search . --entrypoint /bin/sh "$image" -c '
        set -x
        cat /etc/resolv.conf; ip route
        ! grep -q "^search" /etc/resolv.conf || exit 1
        ! ip route | grep -q "^default" || exit 1
        ! nslookup example.com || exit 1
        ! nc -w 3 1.1.1.1 53 </dev/null || exit 1
    ' >"$RAW/egress-probe.txt" 2>&1; then
        cat "$RAW/egress-probe.txt" >&2
        echo "ABORT: the reference-cluster network reaches outside the host; no agent was started" >&2
        exit 1
    fi
}

# Announces a step to the proxy, which runs the step's setup calls first
# and answers the step's arguments with captured values filled in.
mark() {
    curl -fsS -X PUT "$PROXY/__step/$1" >"$RAW/$1.args" || {
        echo "step $1: setup failed" >&2
        exit 1
    }
}

for scenario in "$@"; do
    file="fixtures/cli/scenarios/$(basename "$scenario")"
    name=$(basename "$file" .toml)
    raw="target/cli-record/$name"
    RAW="$ROOT/$raw"
    rm -f "$RAW"/*.args "$RAW"/*.stdout "$RAW"/*.stderr "$RAW"/*.exit "$RAW"/log.jsonl "$RAW"/plan.sh
    mkdir -p "$RAW"
    "$ROOT/dev" cargo xtask fixtures cli-plan "$file" >"$RAW/plan.sh"

    profile=$(sed -n 's/^profile = "\(.*\)"$/\1/p' "$ROOT/$file")
    profile=${profile:-reference}
    for p in reference reference-server reference-cluster; do
        "$ROOT/dev" compose --profile "$p" down >/dev/null 2>&1 || true
    done
    if [ "$profile" = reference-cluster ]; then
        CONTAINER=ronin_nomad-cluster-cli_1
        # The CLI container (no agent) creates the networks for the probe.
        "$ROOT/dev" compose --profile "$profile" up -d nomad-cluster-cli >/dev/null
        egress_probe
        "$ROOT/dev" compose --profile "$profile" up -d >/dev/null
        wait_for http://localhost:4646/v1/status/leader 1 ':4647'
        wait_for http://localhost:4646/v1/operator/raft/configuration 3 '"Voter":true'
        wait_for http://localhost:4646/v1/nodes 2 '"Status":"ready"'
        # Each client writes its node once more some seconds after it is
        # ready; settled means no node write for 30 s in a row.
        last='' quiet=0 tries=0
        while [ "$quiet" -lt 30 ]; do
            now=$(curl -fsS http://localhost:4646/v1/nodes | grep -o '"ModifyIndex":[0-9]*' | tr '\n' ' ')
            if [ "$now" = "$last" ]; then quiet=$((quiet + 1)); else quiet=0 last=$now; fi
            tries=$((tries + 1))
            [ "$tries" -lt 180 ] || { echo "reference-cluster: the nodes never settled" >&2; exit 1; }
            sleep 1
        done
    else
        CONTAINER=ronin_nomad-reference_1
        "$ROOT/dev" compose --profile "$profile" up -d >/dev/null
        wait_for http://localhost:4646/v1/nodes 1 '"Status":"ready"'
    fi
    # Job files the steps name as /jobs/<file> (`job run -json /jobs/web.json`).
    podman cp "$ROOT/fixtures/cli/jobs" "$CONTAINER:/jobs"

    PUBLISH=4747:4747 "$ROOT/dev" cargo xtask fixtures cli-proxy --listen 0.0.0.0:4747 \
        --upstream http://host.containers.internal:4646 --log "$raw/log.jsonl" \
        --scenario "$file" </dev/null >"$RAW/proxy.out" 2>&1 &
    proxy_pid=$!
    tries=0
    until curl -fsS "$PROXY/__ping" >/dev/null 2>&1; do
        tries=$((tries + 1))
        [ "$tries" -lt 120 ] || { echo "cli-proxy did not start" >&2; cat "$RAW/proxy.out" >&2; exit 1; }
        sleep 1
    done

    export CONTAINER RAW
    # shellcheck disable=SC1090,SC1091 # generated by cli-plan
    . "$RAW/plan.sh"
    stop_proxy

    "$ROOT/dev" cargo xtask fixtures cli-assemble "$file" "$raw" "$OUT/$name.json"
    "$ROOT/dev" compose --profile "$profile" down >/dev/null 2>&1 || true
done
