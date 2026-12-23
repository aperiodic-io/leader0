#!/usr/bin/env bash
# An acceptance job's node data on a tmpfs, where an fsync costs nothing: on the shared
# runners an fsync took seconds under the other jobs' disk traffic (p99 1.7 s, 20 s commits in
# CI), and scenarios that check logic timed out on the disk instead. `TMPDIR` (which `tempfile` and the acceptance
# nodes' data directories follow) goes to a tmpfs while the runner has the memory; otherwise the
# job stays on disk and says so. What tests real fsyncs or memory stays on disk (the job's own steps).
# The tmpfs is the job's own: a runner's /dev/shm has a quota a user, which `df` does not show
# (Ubuntu 26.04: `Disk quota exceeded` with 7.8 GB shown free).
#   scripts/tmpdir.sh set <name> <MiB>  # TMPDIR in $GITHUB_ENV, on a new tmpfs of <MiB>
#   scripts/tmpdir.sh clean <name>      # says what it holds, and unmounts it
set -euo pipefail
dir=${RUNNER_TEMP:-/tmp}/leader0-${2:?a name}
case "${1:-}" in
  set)
    free -m
    # (<MiB>: what the job's data peaks at, measured, and a margin; the runner keeps 2 GiB
    # more of its memory for the build and the tests themselves)
    need=${3:?the MiB the job needs}
    avail=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
    mkdir -p "$dir"
    if [ "$avail" -ge $((need + 2048)) ] && sudo -n mount -t tmpfs -o "size=${need}m,mode=1777" leader0 "$dir"; then
      echo "TMPDIR=$dir" >> "$GITHUB_ENV"
      echo "test data on tmpfs: $dir"
    else
      echo "test data on disk: no tmpfs of $need MiB, the runner has $avail MiB available"
    fi
    ;;
  # (and TMPDIR back on disk for what runs after: the actions' own post steps)
  clean)
    if mountpoint -q "$dir"; then df -m "$dir"; sudo -n umount -l "$dir"; fi
    if [ -n "${GITHUB_ENV:-}" ]; then echo "TMPDIR=${RUNNER_TEMP:-/tmp}" >> "$GITHUB_ENV"; fi
    ;;
  *) echo "usage: $0 set|clean <name>" >&2; exit 2 ;;
esac
