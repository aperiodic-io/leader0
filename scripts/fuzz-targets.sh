#!/usr/bin/env bash
# Every fuzz target in the current directory's cargo-fuzz workspace, built once then run two at a
# time (a runner's 4 CPUs are 2 cores), each for its whole FUZZ_SECONDS. A target's corpus is
# corpus/<target>, its seeds seeds/<target> if it exists; each target's log is a group in the
# job's log, under its exit status. A target that crashes fails the job, and so does one an input
# hangs in: -timeout=10 s the input (libFuzzer's default 1200 s would still be running at the job's
# 30-minute limit, which cancels the job and names nothing), orders of magnitude above the slowest
# target's ordinary inputs (wal averages 18 ms an input on CI).
#   scripts/fuzz-targets.sh    # from a cargo-fuzz workspace (fuzz/, crates/cell/fuzz/)
# Environment: FUZZ_SECONDS (per target), RUNNER_TEMP (for the logs and the lock)
set -euo pipefail

fuzz() { env -u RUSTFLAGS cargo +nightly fuzz "$1" --codegen-units 16 --target x86_64-unknown-linux-gnu "${@:2}"; }
one() {
  mkdir -p "corpus/$1"
  max_len=4096
  case "$1" in delta_log|iceberg_manifest|iceberg_metadata) max_len=16384 ;; esac
  ok=0
  fuzz run "$1" "corpus/$1" $(ls -d "seeds/$1" 2>/dev/null) -- -max_total_time="$FUZZ_SECONDS" -rss_limit_mb=2048 -max_len="$max_len" -timeout=10 > "$RUNNER_TEMP/fuzz-$1.log" 2>&1 || ok=$?
  { echo "::group::$1: exit $ok"; cat "$RUNNER_TEMP/fuzz-$1.log"; echo "::endgroup::"; } | flock "$RUNNER_TEMP/fuzz.lock" cat
  return "$ok"
}
export -f fuzz one

fuzz build
targets=$(cargo fuzz list)
[ -n "$targets" ]
xargs -P 2 -I{} bash -c 'one {}' <<< "$targets"
