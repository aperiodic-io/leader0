#!/usr/bin/env bash
# bench/agentflow/scripts/fault.sh <postgres|leader0> : the live workload with the backend failing at 60 s
# for 30 s. Leader0: one of the three nodes SIGKILLed, then started again (it repairs from its peers).
# PostgreSQL: the primary crashes (immediate stop, as a kernel panic or an OOM kill), then starts
# again 30 s later, which is about what a Multi-AZ failover takes.
set -e
B=$1; H=$(cd $(dirname $0) && pwd); W=${WORK:-/tmp/agentflow}
export PG_CPUS=${PG_CPUS:-0-1} NODE_CPUS=${NODE_CPUS:-0-1} CLIENT_CPUS=${CLIENT_CPUS:-2-3}
ARGS="--workflows ${FAULT_WORKFLOWS:-3000} --rate 25 --time-scale 1 --concurrency 10000 --inflight 1000000 --stall-s 300"
(
  sleep 62
  case $B in
  leader0) pkill -9 -f "serve --config $W/leader0/node-1.json"; echo "fault: node 1 killed at $(date +%T)"
          sleep 30; taskset -c ${NODE_CPUS} ${LEADER0_BIN:-$(dirname "$0")/../../../target/release/leader0-node} serve --config $W/leader0/node-1.json >> $W/leader0/n1.log 2>&1 &
          echo "fault: node 1 back at $(date +%T)" ;;
  postgres) su postgres -c "${PG_BIN:-/usr/lib/postgresql/16/bin}/pg_ctl -D $W/pg -m immediate stop" >/dev/null; echo "fault: primary crashed at $(date +%T)"
          sleep 30; su postgres -c "taskset -c $PG_CPUS ${PG_BIN:-/usr/lib/postgresql/16/bin}/pg_ctl -D $W/pg -l $W/pg/log -w start" >/dev/null
          echo "fault: primary back at $(date +%T)" ;;
  esac
) &
fault=$!
trap 'kill $fault 2>/dev/null || true' EXIT # (a run that failed early leaves no fault for the next)
$H/one.sh $B fault $ARGS
wait
