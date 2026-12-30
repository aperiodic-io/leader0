#!/usr/bin/env bash
# The binaries a release ships, built as release.yml builds them (from the workspace's root, by
# `--bin`), carry no test hook: no package of theirs is built with `test-util`, `test-sizes` or `sim`. A member
# that takes leader0-node's `test-util` as a normal dependency (the acceptance suite's World)
# would lend it to them by feature unification.
#   scripts/shipped-features.sh
set -euo pipefail
cd "$(dirname "$0")/.."
cargo check --locked --bin leader0-node --bin leader0-node-single --message-format=json |
  python3 -c '
import json, sys
bad = set()
for line in sys.stdin:
    m = json.loads(line)
    if m.get("reason") != "compiler-artifact" or not m["package_id"].startswith("path+"):
        continue
    hooks = {"test-util", "test-sizes", "sim"} & set(m.get("features", []))
    if hooks:
        bad.add(m["target"]["name"] + ": " + ", ".join(sorted(hooks)))
for b in sorted(bad):
    print("::error::a shipped binary is built with a test hook: " + b)
sys.exit(1 if bad else 0)
'
