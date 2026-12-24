#!/usr/bin/env bash
# The owned streams' simulation (crates/cluster/tests/sim_owned.rs), seeds <from> up to <to>, split
# over a process for each CPU: a process simulates one seed at a time. A failing seed is named, and
# the first of each process prints its trace.
# usage: scripts/sim.sh <from> <to>
set -euo pipefail
cd "$(dirname "$0")/.."
from=$1 to=$2 n=$(nproc)
((from < to)) || { echo "sim: no seed from $from up to $to" >&2; exit 2; }
((to - from >= n)) || n=$((to - from))
# (one seed replays only with turmoil's runtimes seeded: tokio_unstable)
export RUSTFLAGS="-D warnings --cfg tokio_unstable" CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 CARGO_PROFILE_RELEASE_OPT_LEVEL=1 CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS=true
bin=$(cargo test --release --locked -p leader0-cluster --features sim --test sim_owned --no-run --message-format=json |
    python3 -c 'import json, sys; print(*(m["executable"] for m in map(json.loads, sys.stdin) if m.get("executable") and m["target"]["name"] == "sim_owned"))')
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
pids=()
for ((k = 0; k < n; k++)); do
    a=$((from + (to - from) * k / n)) b=$((from + (to - from) * (k + 1) / n))
    LEADER0_SIM_SEEDS="$a..$b" "$bin" --test-threads 1 --show-output >"$out/$k" 2>&1 &
    pids+=($!)
done
failed=0
for k in "${!pids[@]}"; do
    wait "${pids[$k]}" || { failed=1; cat "$out/$k"; }
done
grep -hE '^test result|^[0-9]+ seeds' "$out"/*
exit $failed
