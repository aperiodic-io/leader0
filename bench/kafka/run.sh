#!/usr/bin/env bash
# The Kafka listener's client checks (docs/KAFKA-COMPATIBILITY.md, results/kafka.md): one Core
# node (`leader0-node`, release, 16 MiB segments, its defaults otherwise) on an empty directory,
# the listener in front of it on 127.0.0.1:9092, then each check named, in turn:
#   bench/kafka/run.sh smoke groups producer
# Run it where `python3` has confluent-kafka 2.16.2 (`python3 -m venv v && v/bin/pip install
# confluent-kafka==2.16.2 && PATH=$PWD/v/bin:$PATH bench/kafka/run.sh ...`). Each run starts
# from an empty directory: topics are made once (a second CreateTopics is refused).
# DATA_DIR: where the node keeps its log (default: a new directory under TMPDIR).
set -euo pipefail
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$repo"
cargo build --release --locked -p leader0-cluster --bin leader0-node
cargo build --release --locked -p leader0-kafka
dir=$(mktemp -d "${DATA_DIR:-${TMPDIR:-/tmp}}/leader0-kafka-bench.XXXXXX")
trap 'kill $(jobs -p) 2>/dev/null || true; wait; rm -rf "$dir"' EXIT
listening() { until (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; do sleep 0.1; done; }
target/release/leader0-node init --nodes 1 --dir "$dir" --segment-mb 16 > /dev/null
RUST_LOG=warn target/release/leader0-node serve --config "$dir/node-0.json" 2> "$dir/node.log" &
listening 7000
token=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["token"])' "$dir/cluster.json")
cat > "$dir/kafka.json" <<JSON
{"listen": "127.0.0.1:9092", "nodes": ["tcp://127.0.0.1:7000"], "node_token": "$token",
 "token": "dev-kafka-token", "prefix": "dev/"}
JSON
RUST_LOG=warn target/release/leader0-kafka "$dir/kafka.json" > /dev/null 2> "$dir/kafka.log" &
listening 9092
echo "load average: $(cut -d' ' -f1-3 /proc/loadavg)"
for check in "$@"; do
  echo "== $check"
  python3 "bench/kafka/$check.py" 127.0.0.1:9092
done
