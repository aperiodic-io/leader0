#!/bin/sh
set -eu
cd "$(dirname "$0")"
cargo build --release --locked --bins
echo kind,count,rss_bytes,creation_ns
for run in 1 2 3; do
    target/release/alternatives >&2
    for n in 10000 100000 1000000; do
        for kind in owner op raft pnyx open que; do
            case "$kind" in
                owner|op) bin=owned-bench ;;
                *) bin=alternatives ;;
            esac
            target/release/"$bin" "$kind" "$n"
        done
    done
done
