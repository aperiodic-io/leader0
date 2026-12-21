#!/usr/bin/env bash
# The binaries a release ships, built as release.yml builds them (from the workspace's root, by
# `--bin`), carry no test hook: no package of theirs is built with `test-util` or `sim`. A member
# that takes leader0-node's `test-util` as a normal dependency (the acceptance suite's World)
# would lend it to them by feature unification. And the node has the Parquet export (`export`),
# which only its own default features give it.
#   scripts/shipped-features.sh
set -euo pipefail
cd "$(dirname "$0")/.."
cargo check --locked --bin leader0-node --message-format=json |
  python3 -c '
import json, sys
bad = set()
export = False
for line in sys.stdin:
    m = json.loads(line)
    if m.get("reason") != "compiler-artifact" or not m["package_id"].startswith("path+"):
        continue
    if m["target"]["name"] == "leader0-node" and "bin" in m["target"]["kind"]:
        export = "export" in m["features"]
    hooks = {"test-util", "sim"} & set(m.get("features", []))
    if hooks:
        bad.add(m["target"]["name"] + ": " + ", ".join(sorted(hooks)))
for b in sorted(bad):
    print("::error::a shipped binary is built with a test hook: " + b)
if not export:
    print("::error::leader0-node ships without the export (its `export` feature)")
sys.exit(1 if bad or not export else 0)
'
