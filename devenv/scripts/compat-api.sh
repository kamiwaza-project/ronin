#!/bin/sh
# compat-api against the dev agent (docs/spec/08-testing.md §2; jobs HTTP API
# plan Task 17). Starts `ronin agent -dev`, replays the scenarios against it
# with `cargo xtask fixtures record`, compares each with the reference
# recording, stops the agent, and runs the binary's own system test.
#
# Usage: devenv/scripts/compat-api.sh [scenario...]  (default: example-status,
# the only scenario a dev agent without writes can pass yet)
set -eu

[ $# -gt 0 ] || set -- example-status
target=${CARGO_TARGET_DIR:-target}
out="$target/compat-api"
addr=127.0.0.1:4646

cargo build --quiet --locked --package ronin
rm -rf "$out"
mkdir -p "$out"

"$target/debug/ronin" agent -dev 2>"$out/agent.log" &
agent=$!
# The agent never outlives the script, whatever fails.
trap 'kill -TERM "$agent" 2>/dev/null || true' EXIT

tries=0
until curl -fsS "http://$addr/v1/status/leader" >/dev/null 2>&1; do
    tries=$((tries + 1))
    if [ "$tries" -ge 100 ]; then
        echo "compat-api: the agent did not start" >&2
        cat "$out/agent.log" >&2
        exit 1
    fi
    sleep 0.1
done

scenarios=""
for name in "$@"; do
    scenarios="$scenarios fixtures/api/scenarios/$name.toml"
done
status=0
# shellcheck disable=SC2086 # one word per scenario file
cargo xtask fixtures record --target "http://$addr" --out "$out" $scenarios || status=1
for name in "$@"; do
    cargo xtask fixtures diff "fixtures/api/recorded/$name.json" "$out/$name.json" || status=1
done

kill -TERM "$agent"
agent_status=0
wait "$agent" || agent_status=$?
trap - EXIT
if [ "$agent_status" -ne 0 ]; then
    echo "compat-api: the agent exited with $agent_status" >&2
    cat "$out/agent.log" >&2
    status=1
fi

# The binary's own system test needs 4646 free, so it runs after the agent.
cargo test --quiet --locked --package ronin --test agent -- --ignored || status=1
exit "$status"
