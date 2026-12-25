#!/usr/bin/env bash
# The node process that tests start (crates/testkit), for a run of some packages' tests:
#   scripts/test-node.sh <package>...   # builds it if one of their tests starts it, and prints
#                                       # its path (LEADER0_NODE_BIN); prints nothing if none does
# A run of the whole workspace builds it beside the tests, where the testkit looks; a run of a few
# packages does not: nothing they are built from is the node.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -n "$(scripts/ci-paths.py starts-a-node "$@")" ] || exit 0
cargo build --locked -p leader0-node-agents --bin leader0-node-single-agents >&2
echo "$(realpath "${CARGO_TARGET_DIR:-target}")/debug/leader0-node-single-agents"
