#!/usr/bin/env bash
# bench/agentflow/scripts/one.sh <postgres|leader0> <label> [agentflow args...] : a fresh backend, one
# run (client on CPU 3), its JSON appended to $OUT.
set -e
B=$1 L=$2; shift 2
H=$(cd $(dirname $0)/.. && pwd); W=${WORK:-/tmp/agentflow}; OUT=${OUT:-$W/results.jsonl}
A=$H/target/release/agentflow
case $B in
postgres) $H/scripts/leader0.sh stop; $H/scripts/pg.sh start
  ARGS=(--procs "postgres: ,bin/postgres") ;;
leader0) $H/scripts/pg.sh stop; $H/scripts/leader0.sh start
  ARGS=(--leader0-token $(cat $W/leader0/token) --leader0-data $W/leader0/data0,$W/leader0/data1,$W/leader0/data2
        --procs "serve --config $W/leader0") ;;
esac
sync; echo 3 > /proc/sys/vm/drop_caches 2>/dev/null || true
cd $H && taskset -c ${CLIENT_CPUS:-3} $A --backend $B --label $L --out $OUT "${ARGS[@]}" "$@" > $W/$L.$B.json 2> $W/$L.$B.log
python3 - $W/$L.$B.json <<'PY'
import json,sys
d=json.load(open(sys.argv[1])); s=d["stats"]; r=d["resources"]; l=s["latency"]
st=d["storage"]; disk=st.get("database_bytes") or sum(x[1] for x in st.get("stored_by_node") or [] if x)/3
print(f'{d["label"]:>14} {d["backend"]:>8} agents {s["agents"]:>7} in {d["elapsed_s"]:7.1f}s = {d["throughput"]["agents_per_s"]:7.0f}/s '
      f'{d["throughput"]["events_per_s"]:7.0f} ev/s | append p50 {l["append"]["p50_ms"]:.2f} p99 {l["append"]["p99_ms"]:.2f} ms | '
      f'handoff p50 {l["handoff"]["p50_ms"]:.1f} p99 {l["handoff"]["p99_ms"]:.1f} | cpu {r["backend_cpu_us_per_event"]:.0f} us/ev '
      f'{r["backend_cores_busy"]:.2f} cores | stored/copy {disk/1e9:.2f} GB written {r["disk_written_bytes"]/1e9:.2f} GB | pss {r["backend_peak_pss_bytes"]/1e9:.2f} GB | client {r["client_cpu_s"]/d["elapsed_s"]:.2f} cores | err {s["errors"]}')
PY
