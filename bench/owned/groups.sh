#!/bin/sh
set -eu
cd "$(dirname "$0")"
cargo build --release --locked --bin groups
echo groups,rss_bytes,append_rpc_per_s,heartbeat_ms,p50_ns,p99_ns,failover_ms
for run in 1 2 3; do
    for n in 1 16 256; do
        timeout 60 target/release/groups "$n"
    done
done
