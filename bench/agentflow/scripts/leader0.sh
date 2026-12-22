#!/usr/bin/env bash
# bench/agentflow/scripts/leader0.sh start|stop [dir] : a fresh native 3-node Leader0 cluster, node i
# on CPU i, as the agent benchmark configures it (target_copies 3, acks at 2, fsync before every
# ack, 64 MiB segments) plus what the platform uses: a dedup window (outcomes and dispatches
# carry ids), the orchestrator's compacted state stream, and a stream class for sessions.
set -e
CMD=$1 D=${2:-${WORK:-/tmp/agentflow}/leader0} BIN=${LEADER0_BIN:-$(dirname "$0")/../../../target/release/leader0-node}
case $CMD in
start)
  pkill -f "serve --config $D" 2>/dev/null || true; sleep 0.5; rm -rf $D; mkdir -p $D
  $BIN init --dir $D --nodes 3 --base-port 7100 --segment-mb 64 >/dev/null
  python3 - $D <<'PY'
import json,os,sys
d=sys.argv[1]
for i in range(3):
    p=f"{d}/node-{i}.json"; c=json.load(open(p))
    c.update(data_dir=f"{d}/data{i}", target_copies=3, flush_delay_ms=0, dedup_window_ms=300000,
             listen_metrics=f"127.0.0.1:{9100+i}",
             streams={"acme/orch/state": {"compacted": True},
                      "acme/sessions/*": {"retention_ms": 30*86400*1000}})
    c.update(json.loads(os.environ.get("LEADER0_EXTRA") or "{}"))
    json.dump(c,open(p,"w"),indent=1)
PY
  for i in 0 1 2; do taskset -c ${NODE_CPUS:-$i} $BIN serve --config $D/node-$i.json > $D/n$i.log 2>&1 & done
  sleep 2; python3 -c "import json;print(json.load(open('$D/cluster.json'))['token'])" > $D/token ;;
stop) pkill -f "serve --config $D" || true ;;
esac
