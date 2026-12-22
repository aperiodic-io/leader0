#!/usr/bin/env bash
# The session workload through the SDK, stored as sent and as extents:
# three `leader0-node-core-agents` processes on this machine (an fsync before every ack, 2 copies), 16
# sessions at a time, each request acknowledged before its session's next, then every session
# read back and compared. One JSON line per run.
# usage: bench/session/extents.sh <trace file> <plain|extents> [passes=1] [reset_events=64] [in_flight=16]
# Traces are `[u32 session][u32 len][body]`: bench/session/fetch_traces.py writes the public
# SWE-agent ones.
set -euo pipefail
cd "$(dirname "$0")/../.."
trace="$1"; mode="$2"; passes="${3:-1}"; reset="${4:-64}"; flight="${5:-16}"
cargo build --release -q -p leader0-cluster --features agents --bin leader0-node-core-agents
cargo build --release -q -p leader0-client-agents --example sessions
d=$(mktemp -d)
port=$((20000 + RANDOM % 20000))
target/release/leader0-node-core-agents init --nodes 3 --dir "$d" --base-port "$port" --segment-mb 256 > /dev/null
pids=()
for i in 0 1 2; do
  target/release/leader0-node-core-agents serve --config "$d/node-$i.json" > "$d/node-$i.log" 2>&1 &
  pids+=($!)
done
trap 'kill "${pids[@]}" 2> /dev/null; rm -rf "$d"' EXIT
token=$(sed -n 's/.*"token": "\([^"]*\)".*/\1/p' "$d/cluster.json" | head -1)
nodes=$(python3 -c "import json; print(','.join(json.load(open('$d/cluster.json'))['nodes']))")
sleep 1
target/release/examples/sessions --nodes "$nodes" --token "$token" --trace "$trace" --mode "$mode" \
  --passes "$passes" --reset-events "$reset" --in-flight "$flight" \
  --pids "$(IFS=,; echo "${pids[*]}")" --label "${LABEL:-run}"
