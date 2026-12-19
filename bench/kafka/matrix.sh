#!/usr/bin/env bash
# The Kafka listener's numbers (franz-go, bench/kafka/franz): three Core nodes (RF 3, release,
# 64 MiB segments) and the listener in front of them, on one host, a fresh cluster for each run
# of each measure, then the median and range of RUNS (default 3):
#   bench/kafka/matrix.sh BIN_DIR [measure ...]
# BIN_DIR holds `leader0-node`, `leader0-kafka` and `franz` (go build in bench/kafka/franz).
# Measures: max1 max16 rate25k rate40k consume (default: all).
set -euo pipefail
bin=$(cd "$1" && pwd); shift
measures=${*:-max1 max16 rate25k rate40k consume}
runs=${RUNS:-3}
listening() { until (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; do sleep 0.1; done; }
one() { # one MEASURE: a fresh cluster, its franz line on stdout
  local dir; dir=$(mktemp -d "${TMPDIR:-/tmp}/leader0-matrix.XXXXXX")
  trap 'kill $(jobs -p) 2>/dev/null || true; wait 2>/dev/null; rm -rf "$dir"' RETURN
  "$bin/leader0-node" init --nodes 3 --dir "$dir" --segment-mb 64 > /dev/null
  for i in 0 1 2; do
    RUST_LOG=warn "$bin/leader0-node" serve --config "$dir/node-$i.json" 2> "$dir/node-$i.log" &
  done
  for p in 7000 7001 7002; do listening "$p"; done
  local token; token=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["token"])' "$dir/cluster.json")
  cat > "$dir/kafka.json" <<JSON
{"listen": "127.0.0.1:9092", "nodes": ["tcp://127.0.0.1:7000","tcp://127.0.0.1:7001","tcp://127.0.0.1:7002"],
 "node_token": "$token", "token": "dev-kafka-token", "prefix": "dev/"}
JSON
  RUST_LOG=warn "$bin/leader0-kafka" "$dir/kafka.json" > /dev/null 2> "$dir/kafka.log" &
  listening 9092
  sleep 1
  case $1 in
    max1) "$bin/franz" -mode max -parts 1 ;;
    max16) "$bin/franz" -mode max -parts 16 ;;
    rate25k) "$bin/franz" -mode rate -parts 16 -rate 25000 ;;
    rate40k) "$bin/franz" -mode rate -parts 16 -rate 40000 ;;
    consume) "$bin/franz" -mode consume -parts 16 -count 1000000 ;;
  esac
}
for m in $measures; do
  for r in $(seq "$runs"); do echo "$m $(one "$m")"; done
done
