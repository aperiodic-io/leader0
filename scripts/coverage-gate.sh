#!/usr/bin/env bash
# Line-coverage gates over lcov reports of the unit, property and integration tests
# (the acceptance scenarios run separately and are not counted).
#   scripts/coverage-gate.sh <lcov>...   # several: the test job's shards, read as one run
#   scripts/coverage-gate.sh --workspace apps <lcov>...   # the adapters' workspace's gates
#   scripts/coverage-gate.sh test        # its own check (the coverage job runs it first)
# A line is counted once, covered if any report ran it (its `DA:` records, as `lcov -a` merges):
# the shards each report every file, so their LF/LH summaries do not add up.
# A gate that finds no instrumented lines fails: a moved path must not silently disable it.
set -euo pipefail
gate() { # <path regex> <name> <minimum %> <lcov>...
  local re=$1 name=$2 min=$3
  shift 3
  awk -F'[:,]' -v re="$re" -v name="$name" -v min="$min" '
    /^SF:/ { mine = ($2 ~ re); file = $2 }
    mine && /^DA:/ { k = file ":" $2; seen[k] = 1; if ($3 > 0) hit[k] = 1 }
    END {
      lf = length(seen); lh = length(hit)
      if (lf == 0) { print name ": no instrumented lines under " re; exit 1 }
      pct = 100 * lh / lf
      printf "%s line coverage: %.2f%% (%d/%d), gate %s%%\n", name, pct, lh, lf, min
      if (pct < min) { print name ": below the gate"; exit 1 }
    }' "$@"
}

if [ "${1:-}" = test ]; then
  d=$(mktemp -d)
  trap 'rm -rf "$d"' EXIT
  # two shards, each running one of a file's two lines: covered whole, not half
  printf 'SF:/w/crates/storage/src/a.rs\nDA:1,1\nDA:2,0\nend_of_record\n' > "$d/1"
  printf 'SF:/w/crates/storage/src/a.rs\nDA:1,0\nDA:2,3\nend_of_record\n' > "$d/2"
  gate 'crates/storage/src/' t 100 "$d/1" "$d/2" > /dev/null
  # one alone is half, under the gate; no lines under the path fails
  # (`if`, not `!`: errexit ignores a negated command)
  if gate 'crates/storage/src/' t 100 "$d/1" > /dev/null; then echo "FAIL half passed"; exit 1; fi
  if gate 'crates/none/src/' t 0 "$d/1" > /dev/null; then echo "FAIL no lines passed"; exit 1; fi
  # a workspace is judged by its own gates alone: the root's are of no apps line, and the apps'
  # are not written until its crates move there
  if "$0" --workspace apps "$d/1" > "$d/out" 2>&1; then echo "FAIL apps passed with no gates"; exit 1; fi
  grep -q "no gates for the apps workspace" "$d/out" || { echo "FAIL $(cat "$d/out")"; exit 1; }
  if "$0" --workspace nowhere "$d/1" > /dev/null 2>&1; then echo "FAIL unknown workspace passed"; exit 1; fi
  echo "coverage-gate: ok"
  exit 0
fi

workspace=
if [ "${1:-}" = --workspace ]; then
  workspace=${2:?--workspace apps}
  shift 2
fi
case $workspace in
  "") ;;
  # (its gates come with its crates, docs/proposals/one-node-binary.md PR 9)
  apps) echo "coverage-gate: there are no gates for the apps workspace yet"; exit 1 ;;
  *) echo "coverage-gate: no such workspace: $workspace"; exit 1 ;;
esac

[ "$#" -gt 0 ] || set -- lcov.info
# measured at 96.5% when the gate was set; raise it as tests grow
gate 'crates/storage/src/' leader0-storage 95 "$@"
# the CLI binary is exercised by the acceptance suite only (85% overall when set)
gate 'crates/cluster/src/' leader0-cluster 83 "$@"
# the local node, out of the mesh (crates/node): at the mesh's level, which it was part of
gate 'crates/node/src/' leader0-node 83 "$@"
gate 'crates/cell/src/' leader0-cell 83 "$@"
# the trace codec (crates/wire/src/codec.rs) and the SDKs' C ABI over it (clients/codec)
gate '(crates/wire/src/codec\.rs|clients/codec/src/)' leader0-codec 83 "$@"
# the agents' wire, their addon to the node and the Rust SDK's agent features
gate '(crates/(wire|node)-agents|clients/rust-agents)/src/' leader0-node-agents 98 "$@"
# the gateway (crates/gateway), its products and the trace router
gate 'crates/(gateway|otlp|proxy|durable|agents|router)/src/' leader0-gateway 98 "$@"
# the gateway's process and the `leader0` command: argument parsing, which the scenarios run
gate 'crates/(gateway-community|cli)/src/' leader0-gateway-community 80 "$@"
# the Rust SDK (clients/rust): its lib, property and model tests reached 85.5% when the gate was
# set (its testkit suites, against nodes in containers, add to it where they run)
gate 'clients/rust/src/' leader0-client 85 "$@"
# the experimental Kafka listener (crates/kafka): its props and model tests, against a node,
# reached 99.2% when the gate was set (its main, the binary's, is the rest)
gate 'crates/kafka/src/' leader0-kafka 97 "$@"
