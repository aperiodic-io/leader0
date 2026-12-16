#!/bin/sh
# Use each published crate's own test dependencies and lockfile.
set -eu
cd "$(dirname "$0")"
cargo fetch --locked
export CARGO_TARGET_DIR="$PWD/target/upstream"
for pair in openpaxos-testing:sim quepaxa:membership_api pnyx:model; do
    manifest=$(cargo metadata --locked --format-version 1 | python3 -c '
import json,sys
print(next(p["manifest_path"] for p in json.load(sys.stdin)["packages"] if p["name"]==sys.argv[1]))' "${pair%:*}")
    cargo test -j 4 --release --locked --manifest-path "$manifest" --test "${pair#*:}" -- --include-ignored --nocapture
done
