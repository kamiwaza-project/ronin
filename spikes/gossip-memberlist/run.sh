#!/usr/bin/env bash
# Gossip interop matrix for ADR-0004. Runs in the dev container:
#   ./dev spikes/gossip-memberlist/run.sh
# Go side: hashicorp/memberlist v0.7.0 + serf v0.11.0 (the versions in Nomad
# 2.0.7). Rust side: the `memberlist` crate (expected to fail) and the
# in-house prototype in src/.
set -euo pipefail

cd "$(dirname "$0")"
export GOMODCACHE=/cache/target/gomod
export CARGO_TARGET_DIR=/cache/target/spike-gossip
GO_NODE=/cache/target/spike-go-node
RUST=$CARGO_TARGET_DIR/debug
KEY=$(head -c 32 /dev/urandom | base64)
LOGS=$(mktemp -d)

(cd go-node && go build -o "$GO_NODE" .)
cargo build --quiet
cargo test --quiet

pass=0
fail=0
report() { # name status
  if [ "$2" = 0 ]; then
    pass=$((pass + 1)); printf 'PASS  %s\n' "$1"
  else
    fail=$((fail + 1)); printf 'FAIL  %s (see %s)\n' "$1" "$LOGS"
  fi
}

port=18000
# go_seed MODE KEYARG: Go seed, Rust joins it; Go must still see rust1 alive
# after 6 s of probing.
rust_joins_go() {
  local mode=$1 key=$2 name="rust joins go: $1${2:+ encrypted}"
  local serf=() goport=$((port++)) rport=$((port++))
  [ "$mode" = serf ] && serf=(--serf)
  "$GO_NODE" -mode "$mode" -v -name go1 -bind "127.0.0.1:$goport" ${key:+-key "$key"} \
    -expect rust1 -hold 6s -timeout 20s >"$LOGS/$goport.go.out" 2>"$LOGS/$goport.go.err" &
  local go=$!
  sleep 1
  "$RUST/ronin_node" --name rust1 --bind "127.0.0.1:$rport" --join "127.0.0.1:$goport" \
    ${key:+--key "$key"} "${serf[@]}" --secs 9 >"$LOGS/$rport.rust.out" 2>&1 &
  local status=0
  wait "$go" || status=$?
  wait || true
  grep -q '"joined"' "$LOGS/$rport.rust.out" || status=1
  report "$name" "$status"
}

# Rust seed, Go joins it; Go must see rust1 alive and stay so.
go_joins_rust() {
  local mode=$1 key=$2 name="go joins rust: $1${2:+ encrypted}"
  local serf=() goport=$((port++)) rport=$((port++))
  [ "$mode" = serf ] && serf=(--serf)
  "$RUST/ronin_node" --name rust1 --bind "127.0.0.1:$rport" ${key:+--key "$key"} "${serf[@]}" \
    --secs 12 >"$LOGS/$rport.rust.out" 2>&1 &
  sleep 1
  local status=0
  "$GO_NODE" -mode "$mode" -v -name go1 -bind "127.0.0.1:$goport" ${key:+-key "$key"} \
    -join "127.0.0.1:$rport" -expect rust1 -hold 6s -timeout 15s \
    >"$LOGS/$goport.go.out" 2>"$LOGS/$goport.go.err" || status=$?
  wait || true
  grep -q 'join-error' "$LOGS/$goport.go.out" && status=1
  report "$name" "$status"
}

# The crate is not wire-compatible: Go must reject its join.
crate_is_rejected() {
  local goport=$((port++)) rport=$((port++))
  "$GO_NODE" -mode memberlist -v -name go1 -bind "127.0.0.1:$goport" -expect rust1 -timeout 6s \
    >"$LOGS/$goport.go.out" 2>"$LOGS/$goport.go.err" &
  local go=$!
  sleep 1
  "$RUST/crate_node" "127.0.0.1:$rport" "127.0.0.1:$goport" >"$LOGS/$rport.crate.out" 2>&1 || true
  local status=0
  wait "$go" && status=1 # Go must NOT see rust1
  grep -q 'msgpack decode error' "$LOGS/$goport.go.err" || status=1
  report "memberlist crate 0.8.5 is rejected by Go ($(grep -o 'msgpack decode error[^"]*' "$LOGS/$goport.go.err" | head -1))" "$status"
}

for mode in memberlist serf; do
  for key in "" "$KEY"; do
    rust_joins_go "$mode" "$key"
    go_joins_rust "$mode" "$key"
  done
done
crate_is_rejected

echo "passed: $pass, failed: $fail"
[ "$fail" = 0 ]
