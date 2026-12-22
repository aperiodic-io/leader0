#!/usr/bin/env bash
# bench/agentflow/scripts/suite.sh : every run, in order. Backends get CPUs 0-1
# (PostgreSQL and its standby, or Leader0's three nodes), the platform's workers CPUs 2-3.
set -e
H=$(cd $(dirname $0) && pwd)
export PG_CPUS=0-1 NODE_CPUS=0-1 CLIENT_CPUS=2-3 OUT=${OUT:-${WORK:-/tmp/agentflow}/results.jsonl}
N=${SCALE_WORKFLOWS:-19000}
# A. 300k agents as fast as the backend takes them
$H/one.sh postgres scale --workflows $N
PG_REPLICA=1 $H/one.sh postgres scale-sync --workflows $N
$H/one.sh leader0 scale --workflows $N
# B. wall-clock agents (LLM latencies x2: long coding agents), an open-loop webhook rate,
#    tens of thousands of sessions open at once, 500 of them followed live
RT="--workflows ${RT_WORKFLOWS:-4000} --rate 25 --time-scale 2 --concurrency 10000 --inflight 1000000 --watchers 500"
$H/one.sh postgres live $RT
PG_REPLICA=1 $H/one.sh postgres live-sync $RT
$H/one.sh leader0 live $RT
# C. every LLM request logged with its whole context (checkpoint-the-state frameworks)
$H/one.sh postgres fullctx --workflows 1000 --full-context
$H/one.sh leader0 fullctx --workflows 1000 --full-context
