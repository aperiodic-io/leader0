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
#   scripts/tmpdir.sh test              # its own check
set -euo pipefail
self=$(realpath "$0")

if [ "${1:-}" = test ]; then
  t=$(mktemp -d)
  trap 'rm -rf "$t"' EXIT
  mkdir -p "$t/bin" "$t/runner"
  # A sudo that mounts and unmounts as the control file says (ok, or fails), and says so.
  cat > "$t/bin/sudo" <<'STUB'
#!/usr/bin/env bash
[ -e "$STUB/sudo-ok" ] || exit 1
echo "sudo $*" >> "$STUB/ran"
STUB
  # A mountpoint that answers as the control file says.
  cat > "$t/bin/mountpoint" <<'STUB'
#!/usr/bin/env bash
[ -e "$STUB/mounted" ]
STUB
  cat > "$t/bin/free" <<'STUB'
#!/usr/bin/env bash
echo "               total        used        free"
echo "Mem:           16000        1000       15000"
STUB
  cat > "$t/bin/df" <<'STUB'
#!/usr/bin/env bash
echo "Filesystem     1M-blocks  Used Available Use% Mounted on"
echo "leader0            11264     0     11264   0% $2"
STUB
  chmod +x "$t"/bin/*
  fail() { echo "tmpdir.sh test: $*" >&2; exit 1; }
  run() { STUB="$t" RUNNER_TEMP="$t/runner" GITHUB_ENV="$t/env" PATH="$t/bin:$PATH" "$t/tmpdir.sh" "$@"; }
  cp "$self" "$t/tmpdir.sh"
  # (no name: a usage error)
  if run set 2> /dev/null; then fail "a set with no name did not fail"; fi
  # (a need past the runner's memory: disk, and no TMPDIR in the env)
  : > "$t/env"; touch "$t/sudo-ok"
  out=$(run set formal 999999999)
  case "$out" in *"on disk"*) ;; *) fail "a need past memory did not fall back to disk: $out";; esac
  [ ! -s "$t/env" ] || fail "the disk fallback wrote TMPDIR: $(cat "$t/env")"
  # (room, and a mount that answers: tmpfs, and TMPDIR in the env)
  : > "$t/env"; : > "$t/ran"
  out=$(run set formal 1)
  case "$out" in *"on tmpfs"*) ;; *) fail "room and a mount did not give a tmpfs: $out";; esac
  grep -q "TMPDIR=$t/runner/leader0-formal" "$t/env" || fail "no TMPDIR in the env: $(cat "$t/env")"
  grep -q "mount -t tmpfs" "$t/ran" || fail "no mount ran: $(cat "$t/ran")"
  # (a mount that refuses: disk, and no TMPDIR)
  : > "$t/env"; rm "$t/sudo-ok"
  out=$(run set formal 1)
  case "$out" in *"on disk"*) ;; *) fail "a refused mount did not fall back to disk: $out";; esac
  [ ! -s "$t/env" ] || fail "a refused mount wrote TMPDIR: $(cat "$t/env")"
  # (clean of a mounted tmpfs: unmounted, and TMPDIR back on disk)
  : > "$t/env"; : > "$t/ran"; touch "$t/sudo-ok" "$t/mounted"
  run clean formal
  grep -q "umount" "$t/ran" || fail "clean did not unmount: $(cat "$t/ran")"
  grep -q "TMPDIR=$t/runner" "$t/env" || fail "clean did not reset TMPDIR: $(cat "$t/env")"
  # (clean of what is not mounted: no unmount, and TMPDIR still reset)
  : > "$t/env"; : > "$t/ran"; rm "$t/mounted"
  run clean formal
  [ ! -s "$t/ran" ] || fail "clean of a plain directory ran sudo: $(cat "$t/ran")"
  grep -q "TMPDIR=$t/runner" "$t/env" || fail "clean did not reset TMPDIR: $(cat "$t/env")"
  echo "tmpdir.sh test: ok"
  exit 0
fi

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
