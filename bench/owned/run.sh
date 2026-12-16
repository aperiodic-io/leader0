#!/bin/sh
set -eu
cd "$(dirname "$0")"
cargo build --release --locked --bin owned-bench
bin=target/release/owned-bench
echo kind,count,rss_bytes,creation_ns
for run in 1 2 3; do
    "$bin" leadership >&2
    for n in 10000 100000 1000000; do
        "$bin" owner "$n"
        "$bin" op "$n"
    done
done
