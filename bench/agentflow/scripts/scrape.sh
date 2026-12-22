#!/usr/bin/env bash
# scrape.sh <out> : every 10 s, the nodes' stream-cache and request counters (one line per node)
while true; do
  for i in 0 1 2; do
    echo "$(date +%s) n$i $(curl -s 127.0.0.1:910$i/metrics | grep -E '^leader0_(streams_hot|streams_dormant|stream_loads_total|stream_evictions_total|stream_load_microseconds_total) ' | awk '{printf "%s=%s ",$1,$2}')"
  done >> $1; sleep 10
done
