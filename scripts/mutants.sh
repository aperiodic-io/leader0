#!/usr/bin/env bash
# The mutants of a branch's diff (AGENTS.md, Formal verification 6), a run for each workspace
# the diff touches (the root's, and apps/: its results' merged lists name it), cleaned up after and with
# its build kept for the next run:
#   scripts/mutants.sh [base] [-- <cargo mutants args>]   # base: origin/main; result in ./mutants.out
#     (its lists, and each of its two runs' groups' whole result: mutants.out/{node,rest}/<group>)
#   scripts/mutants.sh test                               # its own check
# - The committed HEAD, in a `git worktree` of the run's own (nothing else touches it), mutated in
#   place: one copy of the tree, not one a job.
# - `TMPDIR` the run's own directory: the `mutants` nextest profile kills a test at its first
#   failure (`terminate = "immediate"`), so no `TempDir` is dropped, and every mutant left its
#   tests' directories behind (44 GB in /tmp on one run of an earlier change's 52 mutants, until the disk
#   was full). Each mutant's tests in a directory of their own in it, removed as the next mutant's
#   tests start (`$run/tests`), and the whole emptied after each group: a run's scratch is one
#   mutant's, not 12 minutes' of them (22 GB on a mid-sized diff's leader0-node mutants).
#   The worktree and that directory go when the run ends, failed or interrupted too.
# - A group's result holds its own mutants only: cargo-mutants 27.1 runs every `delete field` mutant
#   of a struct expression in every group (`-F` is not asked of them), and the tests of a group
#   that never run one reported it missed.
# - Each mutant against the tests that ran its lines, and against every test of its package if
#   none did or they missed it: mutate(), below.
# - One target directory kept between runs (`LEADER0_MUTANTS_TARGET`, default
#   ~/.cache/leader0/mutants-target), built as nightly.yml's mutants job builds (line tables only,
#   dependencies at opt-level 2): dependencies are built once, and a run rebuilds what changed.
#   Its incremental cache serves the run's mutants and is dropped after: a run's alone, it grew
#   by gigabytes a run. The coverage run and the mutants build with the same RUSTFLAGS (cargo
#   keys a dependency by them: they differed, and every dependency was built twice).
# - fsync and its kin are no-ops in the tests (`mutants-nosync.c`, LD_PRELOAD, when `cc` exists;
#   LEADER0_MUTANTS_SYNC=1 keeps them): the node's suite waited on the disk, 265 s against 139 s.
set -euo pipefail
self=$(realpath "$0")

if [ "${1:-}" = test ]; then
  # A stub cargo that leaks a file in TMPDIR, writes a result and fails as a missed mutant does:
  # the result is copied out and the exit code kept, the worktree and TMPDIR are gone, the
  # target directory is kept, and the run was in a worktree at HEAD.
  t=$(mktemp -d)
  trap 'rm -rf "$t"' EXIT
  mkdir -p "$t/bin" "$t/out"
  # (the list: one mutant; the coverage run: one test whose coverage holds the mutant's line and
  # did not run it, so the mutant gets every test)
  cat > "$t/bin/cargo" <<'EOF'
#!/usr/bin/env bash
all="$*"
echo "$all" >> "$STUB_ARGS"
a=("$@"); for i in "${!a[@]}"; do [ "${a[$i]}" = --in-diff ] && [ -n "${STUB_DIFF:-}" ] && cp "${a[$((i+1))]}" "$STUB_DIFF" && cp "${a[$((i+1))]}" "$STUB_DIFF.$(basename "$PWD")"; done
case "$*" in
  "mutants --list"*)
    # (STUB_REST_EMPTY: the rest's run lists nothing, as cargo-mutants prints for a diff with no
    # mutants outside leader0-node: not even `[]`)
    [[ -n "${STUB_REST_EMPTY:-}" && "$*" == *"crates/node/src/**"* ]] && exit 0
    echo '[{"name": "src/x.rs:1:1: replace f with ()", "file": "src/x.rs", "package": "'"${STUB_PACKAGE:-x}"'",
      "function": {"function_name": "f"}, "span": {"start": {"line": 1}, "end": {"line": 1}}}]'
    exit 0 ;;
  "nextest list"*) echo '{"rust-suites": {"x": {"binary-path": "x"}}}'; exit 0 ;;
  # (the node process of some packages' tests: scripts/test-node.sh)
  "build "*"--bin leader0-node-single-agents"*)
    mkdir -p "$CARGO_TARGET_DIR/debug" && touch "$CARGO_TARGET_DIR/debug/leader0-node-single-agents"
    exit 0 ;;
  "nextest run"*)
    [ ! -f "${LEADER0_NODE_BIN:-}" ] || echo "node process" >> "$STUB_ARGS"
    echo "cov ${RUSTC_WORKSPACE_WRAPPER:-} ${CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER:-}" >> "$STUB_ARGS"
    echo "flags cov ${RUSTFLAGS:-}" >> "$STUB_ARGS"
    # (an fsync of a closed descriptor is refused by the kernel: the run's shim makes it succeed)
    python3 -c 'import os; os.fsync(999)' 2> /dev/null && echo "nosync" >> "$STUB_ARGS"
    # (what cargo sets for rustc and the tests, `CARGO_BIN_EXE_<bin>` with a bin's `-`, through
    # the wrapper and the runner: an env! of it failed to build under the wrapper)
    for w in "$RUSTC_WORKSPACE_WRAPPER" "$CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER"; do
      env 'CARGO_BIN_EXE_x-y=1' "$w" bash -c 'printenv CARGO_BIN_EXE_x-y >/dev/null' \
        || echo "drops CARGO_BIN_EXE_x-y: $w" >> "$STUB_ARGS"
    done
    mkdir -p "$LEADER0_COV/t" && echo "x t" > "$LEADER0_COV/t/name"
    # (STUB_BLIND: the test leaves no profile; STUB_BLIND=rest, in the rest's run alone, which
    # builds without `export`)
    case "${STUB_BLIND:-}:$*" in
      :* | rest:*export*) touch "$LEADER0_COV/t/1.profraw" ;;
    esac
    echo "        PASS [ 100.000s] (1/1) x t" >&2 # (nextest's status lines are on stderr)
    exit 0 ;;
esac
while [ $# -gt 0 ]; do [ "$1" = -o ] && out=$2; shift; done
# (cargo-mutants adds `--cap-lints=warn` to the RUSTFLAGS it is given, as its `cap_lints` does)
echo "flags mutants ${RUSTFLAGS:+$RUSTFLAGS }--cap-lints=warn" >> "$STUB_ARGS"
# (STUB_RUNS: what a group finds in TMPDIR when it starts, then two nextest runs of its mutants
# through the runner it is given, the first's killed test leaving its directory behind)
if [ -n "${STUB_RUNS:-}" ]; then
  r=${CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER:-env}
  { echo "start $(ls -A "$TMPDIR" | tr '\n' ' ')"
    NEXTEST_RUN_ID=a "$r" bash -c 'mkdir -p "$TMPDIR/left" && echo "a $TMPDIR" && echo "$TMPDIR" > "$0"' "$STUB_RUNS.a"
    NEXTEST_RUN_ID=b "$r" bash -c 'echo "b $TMPDIR"; [ ! -e "$(cat "$0")/left" ] || echo "a kept"' "$STUB_RUNS.a"
  } >> "$STUB_RUNS"
fi
touch "$TMPDIR/leaked"
# (STUB_SWEEP: an earlier mutant's killed test left an hour-old directory, a running one a fresh
# one; what is left of each once the sweep has run)
if [ -n "${STUB_SWEEP:-}" ]; then
  mkdir -p "$TMPDIR/old" "$TMPDIR/fresh" && touch -d '1 hour ago' "$TMPDIR/old"
  sleep 3
  { [ -e "$TMPDIR/old" ] && echo old; [ -e "$TMPDIR/fresh" ] && echo fresh; true; } > "$STUB_SWEEP"
fi
# (STUB_DIES: cargo-mutants dies before it writes a result, as on a build that fails)
[ -n "${STUB_DIES:-}" ] && exit 4
mkdir -p "$out/mutants.out" "$CARGO_TARGET_DIR/debug/incremental" "$CARGO_TARGET_DIR/debug/deps"
# (a run against every test in the scenario of a narrowed group catches it)
if [[ "$all" == *--cargo-test-arg=whole* ]]; then
  echo "src/x.rs:1:1: replace f with ()" > "$out/mutants.out/caught.txt"; exit 0
fi
echo "src/x.rs:1:1: replace f with ()" > "$out/mutants.out/missed.txt"
# (STUB_STRAY: a mutant of no group's, which cargo-mutants runs in every group: its `delete field`
# of a struct expression, whatever `-F` says)
[ -n "${STUB_STRAY:-}" ] && echo "src/y.rs:9:9: delete field z from struct Y expression in g" >> "$out/mutants.out/missed.txt"
{ pwd; git rev-parse HEAD; echo "$TMPDIR"; } > "$STUB_SAW"
exit 2
EOF
  printf '#!/bin/sh\n[ "$*" = "--print sysroot" ] && echo "%s" && exit\necho "host: x86_64-unknown-linux-gnu"\n' \
    "$t/sysroot" > "$t/bin/rustc"
  # (the toolchain's llvm tools, mutants-select.py's: src/x.rs's line 1, not run)
  llvm=$t/sysroot/lib/rustlib/x86_64-unknown-linux-gnu/bin
  mkdir -p "$llvm"
  printf '#!/bin/sh\nwhile [ "$1" != -o ]; do shift; done\n: > "$2"\n' > "$llvm/llvm-profdata"
  printf '#!/bin/sh\nprintf "SF:%%s/src/x.rs\\nDA:1,0\\nend_of_record\\n" "$(pwd -P)"\n' > "$llvm/llvm-cov"
  chmod +x "$t/bin/cargo" "$t/bin/rustc" "$llvm/llvm-profdata" "$llvm/llvm-cov"
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) || c=$?
  { read -r ran; read -r at; read -r tmp; } < "$t/saw"
  fail() { echo "mutants.sh test: $*" >&2; exit 1; }
  [ "$c" = 2 ] || fail "exit $c, not cargo-mutants' 2"
  [ -s "$t/out/mutants.out/missed.txt" ] || fail "no mutants.out copied out"
  [ "$at" = "$(git rev-parse HEAD)" ] || fail "ran at $at, not HEAD"
  [ "$ran" != "$(git rev-parse --show-toplevel)" ] || fail "ran in the checkout, not a worktree"
  [ ! -e "$ran" ] || fail "left the worktree $ran"
  [ ! -e "$tmp" ] || fail "left TMPDIR $tmp"
  ! git worktree list | grep -qF "$ran" || fail "left the worktree registered"
  [ -d "$t/target/debug/deps" ] || fail "dropped the target directory"
  [ ! -e "$t/target/debug/incremental" ] || fail "kept the incremental cache"
  # leader0-node's mutants built with `export` (export.rs compiles only with it), the rest apart
  ! grep -- 'drops CARGO_BIN_EXE_x-y' "$t/args" || fail "the coverage run's wrapper or runner drops an env var with a -"
  grep -q -- '-p leader0-node -p leader0-export --features export' "$t/args" || fail "node's run without export"
  grep -qF -- "-e crates/node/src/**" "$t/args" || fail "the rest's run took node's mutants too"
  grep -qF -- "-e crates/export/src/**" "$t/args" || fail "the rest's run took the export crate's mutants"
  # (the acceptance suite's World and steps: test support the scenarios run, which no unit test kills)
  grep -qF -- "-e crates/acceptance/**" "$t/args" || fail "the rest's run took the acceptance suite's mutants"
  [ -s "$t/out/mutants.out/node/missed.txt" ] && [ -s "$t/out/mutants.out/rest/missed.txt" ] \
    || fail "each run's result not kept"
  # each mutant against the tests that ran its lines (scripts/mutants-select.py): a coverage
  # run with only the workspace's crates instrumented and a runner that keeps each test's
  # profiles apart, then cargo-mutants of each group with its own tests and timeout
  python3 "$(dirname "$self")/mutants-select.py" test > /dev/null || fail "mutants-select.py test"
  grep -qE '^cov \S+ \S+$' "$t/args" || fail "no coverage run with a wrapper and a runner"
  # one set of flags: cargo keys a dependency's build by them, and a run whose coverage run and
  # mutants differ builds every dependency twice (270 crates, 4 minutes, before its first mutant)
  [ "$(grep '^flags cov ' "$t/args" | head -1 | cut -d' ' -f3-)" = \
    "$(grep '^flags mutants ' "$t/args" | head -1 | cut -d' ' -f3-)" ] \
    || fail "the coverage run's RUSTFLAGS and the mutants' differ: $(grep '^flags ' "$t/args" | head -2 | tr '\n' '|')"
  # fsync is a no-op in the run's tests (they wait on the disk: leader0-node's suite, 265 s to 139 s)
  ! command -v cc > /dev/null || grep -qx nosync "$t/args" || fail "the tests' fsync waits for the disk"
  # (three times the test's 100 s in the coverage run)
  grep -F -- '--in-place' "$t/args" | grep -F -- '--baseline=skip' | grep -qF -- '--timeout=300' \
    || fail "a group's run did not skip the baseline for its own timeout"
  grep -F -- '--in-place' "$t/args" | grep -qF -- '-F ^src/x\.rs:1:1: replace f with \(\)$' \
    || fail "a group's run did not name its mutants"
  # a run that dies before its result keeps the last one and cargo's exit code
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_DIES=1 STUB_ARGS="$t/args" \
    LEADER0_MUTANTS_TARGET="$t/target" \
    TMPDIR="$t" "$self" HEAD) || c=$?
  [ "$c" = 4 ] || fail "a run that died exited $c, not cargo's 4"
  [ -s "$t/out/mutants.out/missed.txt" ] || fail "a run that died dropped the last result"
  # coverage that says nothing of the diff's files fails the run, rather than every mutant run
  # against every test
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_BLIND=1 \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) 2> "$t/err" || c=$?
  [ "$c" != 0 ] && grep -q "no test's coverage holds any of src/x.rs" "$t/err" \
    || fail "a blind coverage run exited $c: $(tail -3 "$t/err")"
  # ... and in the second run alone, the first run's results are still copied out, and the run
  # says it failed
  rm -rf "${t:?}/out/mutants.out"
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_BLIND=rest \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) 2> "$t/err" || c=$?
  [ "$c" = 4 ] || fail "a blind second run exited $c, not 4"
  [ -s "$t/out/mutants.out/node/missed.txt" ] || fail "a blind second run dropped the first's results"
  # a mutant the tests that ran it miss is run against every test, and is missed only if they
  # all miss it (scripts/mutants-select.py confirm)
  cat > "$t/select" <<EOF
#!/usr/bin/env bash
[ "\$1" = confirm ] && exec python3 "$(dirname "$self")/mutants-select.py" "\$@"
mkdir -p "\$4" && cd "\$4"
echo '^src/x\.rs:1:1: replace f with \(\)\$' > n0.re
printf -- '-E\nnarrow\n' > n0.args; echo --lib > n0.targets
for p in x leader0-node; do printf -- 'whole\n' > all-\$p.args; echo 60 > all-\$p.timeout; : > all-\$p.targets; done
echo 60 > n0.timeout
EOF
  chmod +x "$t/select"
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" LEADER0_MUTANTS_SELECT="$t/select" \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) || c=$?
  [ "$c" = 0 ] || fail "a mutant every test catches exited $c"
  grep -F -- '--cargo-test-arg=narrow' "$t/args" | grep -qF -- '--cargo-arg=--lib' \
    || fail "a narrowed group built more than its tests' targets"
  [ ! -s "$t/out/mutants.out/missed.txt" ] || fail "a mutant every test catches was reported missed"
  grep -qF 'replace f with ()' "$t/out/mutants.out/caught.txt" || fail "nor reported caught"
  # ... unless nightly.yml (dispatched by hand) runs it against every test: then it is missed as
  # the tests that ran it say, and a dispatch of nightly says whether another catches it
  c=0
  : > "$t/args"
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" LEADER0_MUTANTS_SELECT="$t/select" \
    STUB_PACKAGE=leader0-node LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) || c=$?
  [ "$c" = 2 ] || fail "a nightly package's narrowed miss exited $c"
  grep -qF 'replace f with ()' "$t/out/mutants.out/missed.txt" || fail "nor was reported missed"
  ! grep -qF -- '--cargo-test-arg=whole' "$t/args" || fail "and was run against every test"
  # a package whose tests start a node process (scripts/test-node.sh) is given its binary, in each
  # of the two runs (the first's directory had the name of the copy: the second's tests found none)
  : > "$t/args"
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_PACKAGE=leader0-kafka \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) || true
  [ "$(grep -cx 'node process' "$t/args")" = 2 ] || fail "tests that start a node were given no binary"
  # a file moved or copied is not new code: its diff names the move, not every line (a split of a
  # 2,000-line module was 176 mutants of lines it only moved, and hours of them)
  g=$t/repo
  mkdir -p "$g/scripts"
  cp "$self" "$(dirname "$self")/mutants-select.py" "$g/scripts/"
  git -C "$g" init -q
  git -C "$g" config user.email t@t && git -C "$g" config user.name t
  seq 1 40 > "$g/a.rs"
  git -C "$g" add -A && git -C "$g" commit -qm base
  git -C "$g" mv a.rs b.rs && cp "$g/b.rs" "$g/c.rs" && echo extra >> "$g/c.rs"
  git -C "$g" add -A && git -C "$g" commit -qm move
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_DIFF="$t/diff" \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$g/scripts/mutants.sh" HEAD~1) || true
  grep -q '^rename from a.rs' "$t/diff" || fail "a rename's diff does not say rename"
  [ "$(grep -c '^+[^+]' "$t/diff")" -le 2 ] || fail "a moved file's diff holds its lines as new"
  # a diff with no mutants outside leader0-node: the rest's run has none to do, and says
  # nothing of it (it read its empty list as JSON, a traceback); the node's run's code stands
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_REST_EMPTY=1 \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) 2> "$t/err" || c=$?
  [ "$c" = 2 ] || fail "a diff with no mutants outside leader0-node exited $c, not the node run's 2"
  ! grep -q Traceback "$t/err" || fail "an empty list of the rest's mutants printed a traceback"
  # a mutant's killed tests leave their directories in the run's TMPDIR, and a group's mutants
  # theirs one after another (~30 of 1.1 GB in 3 minutes, an earlier change's group of 8): swept while the
  # group runs once older than any of its runs can be, a running test's kept
  rm -rf "${t:?}/out" "$t/target" && mkdir -p "$t/out"
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_SWEEP="$t/swept" \
    LEADER0_MUTANTS_SWEEP_S=1 LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) || true
  [ "$(cat "$t/swept")" = fresh ] || fail "the sweep left: $(tr '\n' ' ' < "$t/swept")"
  # each nextest run of a mutant's tests in a TMPDIR of its own in the run's, and the earlier
  # run's (its killed tests' directories) removed when the next starts: the age sweep let them
  # pile up for its 12 minutes, 22 GB of leader0-node's mutants on a mid-sized diff, until the
  # disk was full; and a group's TMPDIR emptied when it ends, before the next group starts
  rm -rf "${t:?}/out" "$t/target" && mkdir -p "$t/out"
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_RUNS="$t/runs" \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) || true
  { read -r _; read -r _; read -r tmp; } < "$t/saw"
  ra=$(sed -n 's/^a //p' "$t/runs" | head -1)
  rb=$(sed -n 's/^b //p' "$t/runs" | head -1)
  [ -n "$ra" ] && [ "$ra" != "$tmp" ] && [ "${ra#"$tmp"/}" != "$ra" ] \
    || fail "a mutant's tests ran in $ra, not a directory of their own in the run's $tmp"
  [ -n "$rb" ] && [ "$rb" != "$ra" ] || fail "two nextest runs shared the TMPDIR $ra"
  ! grep -qx 'a kept' "$t/runs" || fail "an earlier nextest run's directory was kept: $ra"
  [ "$(grep -c '^start ' "$t/runs")" = 2 ] || fail "not two groups: $(tr '\n' '|' < "$t/runs")"
  [ "$(grep '^start ' "$t/runs" | tail -1)" = "start " ] \
    || fail "a group found the last one's files: $(grep '^start ' "$t/runs" | tail -1)"
  # cargo-mutants 27.1 runs every `delete field` mutant of a struct expression in every group,
  # `-F` or not (its visit_expr_struct does not ask the options): missed against tests that never
  # run it (a group of one test: 7 of #53's 8 missed, one mutant), and again against every test
  # when the package is not nightly's. A group's result holds its own mutants only.
  rm -rf "${t:?}/out" "$t/target" && mkdir -p "$t/out"
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args" STUB_STRAY=1 \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$self" HEAD) || c=$?
  [ "$c" = 2 ] || fail "a run with a stray mutant exited $c"
  ! grep -rq 'src/y.rs' "$t/out/mutants.out" || fail "a mutant of no group's was kept: $(grep -rl 'src/y.rs' "$t/out/mutants.out" | head -3 | tr '\n' ' ')"
  [ "$(sort -u "$t/out/mutants.out/missed.txt")" = "src/x.rs:1:1: replace f with ()" ] \
    || fail "the group's own mutant lost: $(sort -u "$t/out/mutants.out/missed.txt")"
  # a second workspace (apps/, docs/proposals/one-node-binary.md): one diff of the whole
  # repository, and each workspace it touches gets a run of its own, in its directory, with its
  # part of the diff, its paths relative to it; a result of the apps' is named under apps/
  w=$t/two
  mkdir -p "$w/scripts" "$w/crates/x/src" "$w/apps/y/src"
  cp "$self" "$(dirname "$self")"/mutants-select.py "$w/scripts/"
  printf '[workspace]\n' > "$w/apps/Cargo.toml"
  printf 'fn a() {}\n' > "$w/crates/x/src/a.rs"
  printf 'fn b() {}\n' > "$w/apps/y/src/b.rs"
  g() { git -C "$w" -c user.name=t -c user.email=t@t "$@"; }
  g init -q && g add -A && g commit -q -m base
  printf 'fn a() { one() }\n' > "$w/crates/x/src/a.rs"
  printf 'fn b() { two() }\n' > "$w/apps/y/src/b.rs"
  g commit -q -am head
  # (a developer's own diff settings, which the split must not read)
  g config diff.noprefix true && g config color.ui always
  rm -rf "${t:?}/out" "$t/target" && mkdir -p "$t/out"
  c=0
  (cd "$t/out" && PATH="$t/bin:$PATH" STUB_SAW="$t/saw" STUB_ARGS="$t/args.two" STUB_DIFF="$t/diff" \
    LEADER0_MUTANTS_TARGET="$t/target" TMPDIR="$t" "$w/scripts/mutants.sh" HEAD~1) || c=$?
  [ "$c" = 2 ] || fail "two workspaces exited $c"
  grep -qx 'b/crates/x/src/a.rs' <(sed -n 's/^+++ //p' "$t/diff.tree") || fail "the root's diff lacks its file"
  ! grep -q apps "$t/diff.tree" || fail "the root's diff holds the apps' file"
  [ "$(sed -n 's/^+++ //p' "$t/diff.apps")" = b/y/src/b.rs ] \
    || fail "the apps' diff is not its own, relative to apps/: $(cat "$t/diff.apps")"
  grep -qx 'apps/src/x.rs:1:1: replace f with ()' "$t/out/mutants.out/missed.txt" \
    || fail "an apps mutant not named under apps/: $(cat "$t/out/mutants.out/missed.txt")"
  [ -s "$t/out/mutants.out/apps/missed.txt" ] || fail "no result of the apps' run"
  echo "mutants.sh test: ok"
  exit 0
fi

base=${1:-origin/main}
shift || true
[ "${1:-}" = -- ] && shift
repo=$(git -C "$(dirname "$self")" rev-parse --show-toplevel)
out=$PWD
target=${LEADER0_MUTANTS_TARGET:-${XDG_CACHE_HOME:-$HOME/.cache}/leader0/mutants-target}
run=$(mktemp -d "${TMPDIR:-/tmp}/leader0-mutants.XXXXXX")
cleanup() {
  git -C "$repo" worktree remove --force "$run/tree" 2>/dev/null || true
  # (`:?`: an empty name is refused, never taken for /)
  rm -rf "${run:?}" "${target:?}"/*/incremental
}
trap cleanup EXIT
trap 'exit 130' INT TERM
git -C "$repo" worktree add -q --detach "$run/tree" HEAD
# (-M -C: a file moved or copied is not new code, and its lines are not mutated as if they were)
# (none of the developer's diff settings: the split below, and cargo-mutants, read these headers)
git -C "$repo" -c core.quotePath=false diff --no-color --no-ext-diff --src-prefix=a/ --dst-prefix=b/ \
  -M -C "$base"... -- '*.rs' > "$run/pr.diff"
# The one diff, split by workspace (the root's, and apps/ once it is there): a file's part goes
# where its new path is, the apps' with paths relative to apps/. (One diff of the whole
# repository, so that a file moved between them is still a move.)
python3 -c 'import re, sys
whole, root, apps = sys.argv[1:]
parts = {root: [], apps: []}
for part in re.split(r"(?m)^(?=diff --git )", open(whole).read()):
    m = re.match(r"diff --git a/\S+ b/(\S+)", part)
    if not m:
        if part:
            sys.exit("mutants.sh: a part of the diff with no path to read: " + part.splitlines()[0])
        continue
    if not m[1].startswith("apps/"):
        parts[root].append(part)
        continue
    head, sep, body = part.partition("\n@@")
    head = re.sub(r"(?m)^(diff --git |--- |\+\+\+ |rename to |copy to )(.*)$",
                  lambda l: l[1] + re.sub(r"(^|b/|a/)apps/", r"\1", l[2]), head)
    parts[apps].append(head + sep + body)
for path, p in parts.items():
    open(path, "w").write("".join(p))' "$run/pr.diff" "$run/root.diff" "$run/apps.diff"
mkdir -p "$run/tmp"
# Two runs, each its result in $run/<name>: `node`, leader0-node's mutants with the
# features nightly.yml's node shard builds (`export`: crates/export/src/export.rs compiles only
# with it, so its mutants were never built and all went missed), and `rest`, every other one.
# A feature named per package (`--features leader0-node/export`) is refused by the others.
c=0
host=$(rustc -vV | sed -n 's/^host: //p')
runner=CARGO_TARGET_$(echo "$host" | tr a-z- A-Z_)_RUNNER
# A test's profiles in a directory of its own (the processes it starts write there too), named
# in it; nextest's listing of a binary's tests, in one nothing reads.
# (bash, not sh: dash drops from the environment it passes on a name with a `-`, as cargo's
# `CARGO_BIN_EXE_leader0-models`, and `env!` of it then fails to build)
cat > "$run/runner" <<'RUNNER'
#!/usr/bin/env bash
if [ -n "${NEXTEST_TEST_NAME:-}" ]; then
  d=$LEADER0_COV/$(printf '%s %s' "$NEXTEST_BINARY_ID" "$NEXTEST_TEST_NAME" | cksum | tr ' ' -)
  mkdir -p "$d" && printf '%s %s\n' "$NEXTEST_BINARY_ID" "$NEXTEST_TEST_NAME" > "$d/name"
else
  d=$LEADER0_COV/list
fi
LLVM_PROFILE_FILE="$d/%p-%m.profraw" exec "$@"
RUNNER
# The mutants' tests: each nextest run's (one a mutant) in a TMPDIR of its own, and the earlier
# runs' removed as the next one's first test starts. cargo-mutants runs one mutant at a time, so
# they are a mutant's that ended, whose killed tests (`terminate = "immediate"`) dropped no
# `TempDir`: 22 GB of them within the 12 minutes the age sweep (group(), below) waits, on a
# mid-sized diff's leader0-node mutants, until the disk was full.
cat > "$run/tests" <<'TESTS'
#!/usr/bin/env bash
if [ -n "${NEXTEST_RUN_ID:-}" ]; then
  d=$LEADER0_TESTS/$NEXTEST_RUN_ID
  if [ ! -d "$d" ]; then
    for o in "$LEADER0_TESTS"/*; do [ "$o" = "$d" ] || rm -rf "$o" 2> /dev/null || true; done
    mkdir -p "$d"
  fi
  export TMPDIR=$d
fi
exec "$@"
TESTS
# only the workspace's crates instrumented: the dependencies are the mutants' build's
printf '#!/usr/bin/env bash\nexec "$@" -C instrument-coverage\n' > "$run/wrap"
chmod +x "$run/runner" "$run/wrap" "$run/tests"
# (as cargo-mutants builds: `cap_lints`, deps at opt-level 2; and the models' checks at
# opt-level 2, 5x faster (their suite: 1,290 s to 260 s), overflow checks and debug assertions
# on all the same)
build=(--config='profile.dev.package."*".opt-level=2' --config=profile.dev.package.leader0-models.opt-level=2
  --config=profile.dev.package.leader0-models-private.opt-level=2)
mapfile -t testargs < <(cd "$run/tree" && python3 -c 'import tomllib, pathlib
p = pathlib.Path(".cargo/mutants.toml")
for a in tomllib.loads(p.read_text()).get("additional_cargo_test_args", []) if p.exists() else []:
    print(a)')
select=${LEADER0_MUTANTS_SELECT:-$(dirname "$self")/mutants-select.py}
# fsync and its kin do nothing in the tests (scripts/mutants-nosync.c), if there is a C compiler
# (LEADER0_MUTANTS_SYNC=1: real ones)
nosync=
if [ -z "${LEADER0_MUTANTS_SYNC:-}" ] \
   && cc -shared -fPIC -O2 -o "$run/nosync.so" "$(dirname "$self")/mutants-nosync.c" 2> /dev/null; then
  nosync=$run/nosync.so
fi
# One set of RUSTFLAGS in every build: cargo builds a dependency once a set of them, and
# cargo-mutants adds `--cap-lints=warn` to the ones it is given. The coverage run's are the same
# (`caps`): with `--cap-lints=warn` here too the mutants' were `--cap-lints=warn
# --cap-lints=warn`, and a run built every dependency twice (270 crates, 4 minutes, before its
# first mutant).
caps="${RUSTFLAGS:+$RUSTFLAGS }--cap-lints=warn"
cargo_() {
  (cd "$run/tree/$ws"
    [ -z "$nosync" ] || export LD_PRELOAD="$nosync${LD_PRELOAD:+ $LD_PRELOAD}"
    TMPDIR=$run/tmp CARGO_TARGET_DIR=$target CARGO_INCREMENTAL=1 \
      CARGO_PROFILE_TEST_DEBUG=line-tables-only NEXTEST_PROFILE=mutants "$@")
}
# One run, its result in $run/<name>: <name> <features> <cargo-mutants args>. Each mutant runs
# against the tests of its package that ran a line of it (scripts/mutants-select.py), or every
# test of it if none did: what a test never runs cannot fail it, and a whole suite a mutant
# (leader0-node's: 390 s on 4 threads, where its codec's mutants need one test) was most of a
# run's time.
# - its mutants (`--list`), with .cargo/mutants.toml's exclusions;
# - a coverage run of their packages' tests (the baseline: a test that fails ends the run), each
#   test's profiles apart (`runner`), only the workspace's crates instrumented (`wrap`);
# - cargo-mutants once a group of mutants with the same tests, named by `-F`, with those tests
#   and a timeout of three times theirs (`--baseline=skip`: the coverage run was it);
# - then the mutants no test ran, and those a group's tests missed, against every test of their
#   package: a mutant is missed only if the whole suite misses it, as before. A caught mutant is
#   caught either way. A miss of leader0-{storage,node} is not run again: nightly.yml,
#   dispatched by hand, runs every mutant of theirs against every test, and a miss against the
#   whole suite costs it whole (on an earlier change's diff, 33 missed of 151: 3.6 hours more, and the 23 of
#   them re-run so far were all missed by the whole suite too).
# cargo-mutants of a group: <group> <cargo-mutants args>, its result in $d/<group>
group() {
  local k=$1 fa=() ta=() r a
  shift
  while read -r r; do fa+=(-F "$r"); done < "$d/groups/$k.re"
  while read -r a; do ta+=("--cargo-test-arg=$a"); done < "$d/groups/$k.args"
  # (only the targets the group's tests are in, built and run)
  while read -r a; do ta+=("--cargo-arg=$a"); done < "$d/groups/$k.targets"
  # (the package whose tests they are, where it is not the mutants' own)
  while read -r a; do ta+=("$a"); done < "$d/groups/$k.package"
  mkdir -p "$d/$k"
  # A mutant's killed tests leave their directories in TMPDIR (above), and the group's mutants
  # theirs one after another: an earlier change's group of 8 left ~30 of 1.1 GB in 3 minutes, until the disk
  # was full. Swept while the group runs, those older than any of its runs can be: its timeout,
  # or 10 minutes for a build's temporary files, and 2 more (a directory's mtime is no earlier
  # than its making, so one a running test holds is younger).
  local t age sweeper y=0
  t=$(cat "$d/groups/$k.timeout")
  age=$(((t > 600 ? t : 600) / 60 + 2))
  # (it ends with the group, or with the run's directory: a run killed takes it along)
  while sleep "${LEADER0_MUTANTS_SWEEP_S:-30}" && [ -d "$run/tmp" ]; do
    find "$run/tmp" -mindepth 1 -maxdepth 1 -mmin +"$age" -exec rm -rf {} + 2>/dev/null || true
  done &
  sweeper=$!
  cargo_ env "$runner=$run/tests" LEADER0_TESTS="$run/tmp/tests" \
    cargo mutants --no-config --test-tool=nextest --cap-lints=true --in-place \
    --in-diff "$diff" --no-shuffle --baseline=skip \
    --timeout="$t" "${build[@]/#/--cargo-arg=}" -o "$d/$k" \
    "${fa[@]}" "${ta[@]}" "$@" || y=$?
  kill "$sweeper" 2>/dev/null || true
  wait "$sweeper" 2>/dev/null || true
  emptied
  # (cargo-mutants runs every `delete field` mutant of a struct expression in every group: the
  # group's result holds its own mutants only)
  python3 -c 'import re, sys
mine = [re.compile(r.rstrip("\n")) for r in open(sys.argv[1])]
for f in sys.argv[2:]:
    try:
        rows = open(f).read().splitlines()
    except OSError:
        continue
    open(f, "w").write("".join(r + "\n" for r in rows if any(m.search(r) for m in mine)))' \
    "$d/groups/$k.re" "$d/$k"/mutants.out/{caught,missed,timeout,unviable}.txt
  return "$y"
}
# The run's TMPDIR emptied: nothing runs once a group or the coverage run has ended, and what its
# tests left (the last mutant's, a build's) is no next one's
emptied() { find "$run/tmp" -mindepth 1 -maxdepth 1 -exec rm -rf {} + 2> /dev/null || true; }
mutate() {
  local name=$1 features=$2 d=$run/$1 x=0 y k node pk=() ps=()
  shift 2
  mkdir -p "$d/cov"
  cargo_ cargo mutants --list --json --in-diff "$diff" "$@" > "$d/list.json" || x=$?
  [ "$x" = 0 ] || { [ "$x" -le "$c" ] || c=$x; return; }
  # (no mutants: cargo-mutants lists nothing, not `[]`)
  mapfile -t pk < <(python3 -c 'import json, sys
ms = json.loads(open(sys.argv[1]).read() or "[]")
for p in sorted({m["package"] for m in ms}): print("-p\n" + p)' \
    "$d/list.json")
  [ "${#pk[@]}" -gt 0 ] || return 0
  # (what leader0-node shares with the cell, crates/export, is tested by both: the node's models of
  # the archive and the object store go through it)
  [ "$name" != node ] || pk+=(-p leader0-node -p leader0-export)
  # (it has no tests of its own: mutants-select.py's TESTED_BY)
  [[ " ${pk[*]} " != *" leader0-export-agents "* ]] || pk+=(-p leader0-node-agents)
  mapfile -t ps < <(printf '%s\n' "${pk[@]}" | grep -vx -- -p)
  # (the node process that some of their tests start, built before any mutant is: a copy, since a
  # mutant of the node's own crates would be built in its place)
  # (the apps' tests find their node themselves)
  if [ -z "$ws" ] && [ -x "$run/tree/scripts/test-node.sh" ]; then
    node=$(cargo_ env RUSTFLAGS="$caps" scripts/test-node.sh "${ps[@]}" -- "${build[@]}") || { c=4; return; }
    unset LEADER0_NODE_BIN
    if [ -n "$node" ]; then
      cp "$node" "$run/node-process" || { c=4; return; }
      export LEADER0_NODE_BIN=$run/node-process
    fi
  fi
  [ -z "$features" ] || pk+=(--features "$features")
  if ! cargo_ env RUSTFLAGS="$caps" RUSTC_WORKSPACE_WRAPPER="$run/wrap" "$runner=$run/runner" LEADER0_COV="$d/cov" \
      cargo nextest run --no-fail-fast "${pk[@]}" "${build[@]}" "${testargs[@]}" \
      --status-level pass --final-status-level none > "$d/tests.txt" 2>&1; then
    emptied
    cp "$d/tests.txt" "$out/mutants-$name-baseline.txt"
    echo "mutants.sh: $name: tests fail unmutated (the baseline): mutants-$name-baseline.txt" >&2
    [ 4 -le "$c" ] || c=4
    return
  fi
  emptied
  { cargo_ env RUSTFLAGS="$caps" RUSTC_WORKSPACE_WRAPPER="$run/wrap" cargo nextest list "${pk[@]}" "${build[@]}" \
      --message-format json | python3 -c 'import json, sys
print("\n".join(s["binary-path"] for s in json.load(sys.stdin)["rust-suites"].values()))'
    # (the binaries its tests start, whose profiles they hold too)
    find "$target/debug" -maxdepth 1 -type f -executable 2>/dev/null || true; } > "$d/cov/objects"
  # (one that fails, on blind coverage, ends this run alone: the other's results are kept)
  if ! (cd "$run/tree/$ws" && "$select" "$d/list.json" "$d/cov" "$d/tests.txt" "$d/groups"); then
    [ 4 -le "$c" ] || c=4
    return
  fi
  rm -rf "$d/cov"
  # the narrowed groups; then each package's mutants no test ran, and those the narrowed groups
  # missed (but nightly.yml's: mutants-select.py confirm), against every test. (Missed and
  # timeouts, exits 2 and 3, are the merged lists' to say, below.)
  for k in $(cd "$d/groups" && ls -- n*.re 2>/dev/null | sed 's/\.re$//' | sort -V); do
    y=0
    group "$k" "$@" || y=$?
    [ "$y" = 2 ] || [ "$y" = 3 ] || [ "$y" -le "$x" ] || x=$y
  done
  if compgen -G "$d/n*/mutants.out/missed.txt" > /dev/null; then
    "$select" confirm "$d/list.json" "$d/groups" "$d"/n*/mutants.out/missed.txt
  fi
  for k in $(cd "$d/groups" && ls -- all-*.re 2>/dev/null | sed 's/\.re$//'); do
    y=0
    group "$k" "$@" || y=$?
    [ "$y" = 2 ] || [ "$y" = 3 ] || [ "$y" -le "$x" ] || x=$y
  done
  [ "$x" -le "$c" ] || c=$x
}
ws= diff=$run/root.diff
mutate node export -p leader0-node -p leader0-export --features export "$@"
mutate rest '' -e 'crates/node/src/**' -e 'crates/export/src/**' -e 'crates/acceptance/**' "$@"
if [ -s "$run/apps.diff" ]; then
  ws=apps diff=$run/apps.diff
  mutate apps '' -e 'acceptance/**' "$@"
fi
# mutants.out: each group's (mutants.out/<run>/<group>), and their lists together, a run's and
# all; of a narrowed group's missed, those not run again against every test (a run that died
# before its result keeps the last one)
if compgen -G "$run/*/*/mutants.out" > /dev/null; then
  rm -rf "${out:?}/mutants.out"
  mkdir -p "$out/mutants.out"
  for g in "$run"/*/*/mutants.out; do
    k=$(basename "$(dirname "$g")")
    name=$(basename "$(dirname "$(dirname "$g")")")
    mkdir -p "$out/mutants.out/$name"
    cp -r "$g" "$out/mutants.out/$name/$k"
    cat "$run/$name"/all-*/mutants.out/{caught,missed,timeout,unviable}.txt > "$run/$name/again" \
      2>/dev/null || true
    for f in caught missed timeout unviable; do
      [ -f "$g/$f.txt" ] || continue
      if [ "$f" = missed ] && [ "${k#all-}" = "$k" ]; then
        grep -vxFf "$run/$name/again" "$g/$f.txt" || true
      else
        cat "$g/$f.txt"
      fi | tee -a "$out/mutants.out/$name/$f.txt" |
        if [ "$name" = apps ]; then sed 's|^|apps/|'; else cat; fi >> "$out/mutants.out/$f.txt"
    done
  done
  [ ! -s "$out/mutants.out/missed.txt" ] || [ 2 -le "$c" ] || c=2
  [ ! -s "$out/mutants.out/timeout.txt" ] || [ 3 -le "$c" ] || c=3
fi
exit "$c"
