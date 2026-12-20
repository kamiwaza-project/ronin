#!/bin/sh
# compat-cli (docs/spec/08-testing.md; CLI core plan C1 Task 3): replays the
# recorded reference CLI runs (fixtures/cli/recorded/*.json) against
# `ronin_cli::run`, each step's exchanges served by a fake agent, and
# compares stdout, stderr, exit code and requests. Steps listed in
# fixtures/cli/pending.toml wait for the milestone named there. Needs no
# agent and no network.
#
# Usage: devenv/scripts/compat-cli.sh [nextest args...]
set -eu

exec cargo nextest run --locked --package ronin-cli --test compat_cli "$@"
