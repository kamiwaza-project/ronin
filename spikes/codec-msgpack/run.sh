#!/bin/sh
# Codec spike (WIRE-007): split the recorded corpus and round-trip it.
#   ./dev spikes/codec-msgpack/run.sh
# Re-record the corpus on the host with spikes/codec-msgpack/capture/capture.sh.
set -eu
cd "$(dirname "$0")"
export CARGO_TARGET_DIR=/cache/target/spike-codec
cargo test --quiet
cargo run --quiet --bin report -- ../../fixtures/wire/rpc/nomad-2.0.7
