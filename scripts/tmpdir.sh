#!/usr/bin/env bash
# An acceptance job's node data on a tmpfs, where an fsync costs nothing: on the shared
# runners an fsync took seconds under the other jobs' disk traffic (p99 1.7 s, 20 s commits in
# CI), and scenarios that check logic timed out on the disk instead. `TMPDIR` (which `tempfile` and the acceptance
# nodes' data directories follow) goes to /dev/shm while it has room; otherwise the job stays on
# disk and says so. What tests real fsyncs or memory stays on disk (the job's own steps).
#   scripts/tmpdir.sh set <name> <MiB>  # TMPDIR in $GITHUB_ENV if /dev/shm has <MiB> free
#   scripts/tmpdir.sh clean <name>      # removes it (/dev/shm outlives a self-hosted job)
set -euo pipefail
dir=/dev/shm/leader0-${2:?a name}
case "${1:-}" in
  set)
    free -m
    df -m /dev/shm
    # (<MiB>: what the job's data peaks at, measured, and a margin; the runner keeps 2 GiB
    # more of its memory for the build and the tests themselves)
    need=${3:?the MiB the job needs}
    room=$(df -m --output=avail /dev/shm | tail -1)
    avail=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
    if [ "$room" -ge "$need" ] && [ "$avail" -ge $((need + 2048)) ]; then
      rm -rf "$dir" && mkdir -p "$dir"
      echo "TMPDIR=$dir" >> "$GITHUB_ENV"
      echo "test data on tmpfs: $dir"
    else
      echo "test data on disk: /dev/shm has $room MiB, the runner $avail MiB available"
    fi
    ;;
  # (and TMPDIR back on disk for what runs after: the actions' own post steps)
  clean)
    rm -rf "$dir"
    if [ -n "${GITHUB_ENV:-}" ]; then echo "TMPDIR=${RUNNER_TEMP:-/tmp}" >> "$GITHUB_ENV"; fi
    ;;
  *) echo "usage: $0 set|clean <name>" >&2; exit 2 ;;
esac
