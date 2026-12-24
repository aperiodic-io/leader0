#!/usr/bin/env bash
# Every workspace's Cargo.lock is current: `cargo --locked` in each says so. No other job of a pull
# request asks it of `fuzz/`, whose lock went stale unseen when a crate gained a dependency.
#   scripts/locks.sh
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
bad=0
for l in $(git ls-files '*Cargo.lock'); do
  cargo metadata --locked --format-version 1 --manifest-path "${l%.lock}.toml" > /dev/null || {
    echo "::error::$l is stale: cargo update --workspace --manifest-path ${l%.lock}.toml"
    bad=1
  }
done
exit "$bad"
