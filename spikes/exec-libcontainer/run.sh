#!/bin/sh
# Runs the libcontainer spike inside the privileged dev container (ADR-0006).
set -eu
cd "$(dirname "$0")"
if ! pkg-config --exists libseccomp 2>/dev/null; then
    apt-get update -qq >/dev/null
    apt-get install -y -qq --no-install-recommends libseccomp-dev >/dev/null
fi
exec cargo test -- --test-threads=1 "$@"
