#!/usr/bin/env bash
# What CI would run for this branch, here, before CI does: the jobs that the branch's diff calls
# for (scripts/ci-paths.py), over the crates and the scenarios that it reaches.
#   scripts/ci-local.sh [--full] [<job>...]   # every job, or these; --full: every crate and scenario
#   scripts/ci-local.sh test                  # its own check
# Jobs: names lint tests gates shuttle acceptance models. The summary at the end, for the pull
# request's description, names the head and the merge base it is of, and says of every CI job
# whether it ran: kani, fuzz, the SDKs in other languages, config-suite and perf-gate are CI's.
# Exit 0: everything that ran passed.
#
# It checks the committed HEAD, so it refuses a tree with changes, and against the merge base with
# origin/main: CI checks the merge with main's newest commit, so merge main first if it moved.
# Each job's output: target/ci-local/<job>.log. Needs cargo-nextest and cargo-llvm-cov,
# and up to 50 GB of disk (the tests' coverage builds are half of it: `cargo llvm-cov clean`).
#
# The differences from CI: `tests` runs the crates whose build holds a change (the crate, and what
# depends on it), and fsync is a no-op in the formal tests that are not of the disk (CI has them on
# a tmpfs); the line-coverage gate is of every crate's tests, so it runs with --full alone.
set -euo pipefail
self=$(realpath "$0")
JOBS="names lint tests gates shuttle acceptance models"

die() { echo "ci-local: $1" >&2; exit 2; }
# (`touches <directory or file>...`: whether the diff changes anything there)
touches() { [ "$full" = 1 ] || ! git diff --quiet "$base" HEAD -- "$@"; }
# A setting of ci.yml's `test` job: the filters are CI's own
of_ci() { sed -nE "s/^ +$1: \"(.*)\"\$/\\1/p" .github/workflows/ci.yml | head -n 1; }

# Each job says why it is left out, on one line in $out/skip, or runs.
names() {
  local bad=0 c refused
  scripts/ci-paths.py test || bad=1
  refused=$(sed -nE "s/^ +if git grep -inE '([^']+)'; then$/\\1/p" .github/workflows/pr.yml)
  [ -n "$refused" ] || { echo "error: pr.yml has no list of names"; return 1; }
  if git grep -inE "$refused"; then echo "error: stale internal reference (see above)"; bad=1; fi
  for c in $(git rev-list --no-merges "$base..HEAD"); do
    git log -1 --format=%B "$c" | grep -qiE '^Signed-off-by: .+ <.+>$' ||
      { echo "error: $(git log -1 --format='%h %s' "$c"): no Signed-off-by (git commit -s)"; bad=1; }
  done
  return "$bad"
}

lint() {
  cargo fmt --all --check &&
    scripts/locks.sh &&
    cargo clippy --locked --workspace --all-targets -- -D warnings &&
    cargo clippy --locked -p leader0-acceptance -p leader0-acceptance-agents --test acceptance -- -D warnings &&
    scripts/shipped-features.sh &&
    if command -v cargo-deny > /dev/null; then cargo deny check advisories bans licenses sources; else echo "note: no cargo-deny, CI runs it"; fi
}

tests() {
  local formal disk packages=() p node nosync=$out/nosync.so rc=0
  unset LEADER0_NODE_BIN # (an acceptance run's: the tests are of this commit's node)
  formal=$(of_ci FORMAL) disk=$(of_ci DISK)
  if [ -z "$formal" ] || [ -z "$disk" ]; then echo "error: ci.yml has no FORMAL or DISK filter"; return 1; fi
  if [ "$full" = 1 ]; then packages=(--workspace --exclude leader0-models)
  else
    for p in $(scripts/ci-paths.py packages "$base...HEAD"); do packages+=(-p "$p"); done
    [ "${#packages[@]}" -gt 0 ] || { echo "no crate's build holds a change" > "$out/skip"; return 0; }
    # (the node process that some of their tests start: the whole workspace's run builds it)
    node=$(scripts/test-node.sh $(scripts/ci-paths.py packages "$base...HEAD")) || return 1
    [ -z "$node" ] || export LEADER0_NODE_BIN=$node
  fi
  cc -shared -fPIC -o "$nosync" scripts/mutants-nosync.c -ldl 2> /dev/null || nosync=
  run() { cargo llvm-cov nextest --locked "${packages[@]}" --no-report --no-fail-fast --no-tests=pass "$@"; }
  cargo llvm-cov clean --workspace
  run -E "($formal) and ($disk)" || rc=1
  LD_PRELOAD=$nosync run -E "($formal) and not ($disk)" || rc=1
  # (none of these crates has a test but its scenarios: no coverage to report, and none missed
  # unless a Rust source line the formal gate judges changed: scripts/formal-gate.py's)
  cargo llvm-cov report --lcov --output-path "$out/formal.lcov" ||
    if touches 'crates/*/src/*.rs' 'clients/*/src/*.rs' ':(exclude)crates/models/' ':(exclude)crates/models-private/' || compgen -G 'target/llvm-cov-target/*.profraw' > /dev/null; then rc=1; fi
  run -E "not ($formal)" || rc=1
  if [ "$full" = 1 ]; then cargo llvm-cov report --lcov --output-path "$out/all.lcov" || rc=1; fi
  return "$rc"
}

gates() {
  [ -s "$out/formal.lcov" ] || { echo "\`tests\` wrote no coverage" > "$out/skip"; return 0; }
  scripts/formal-gate.py "$out/formal.lcov" "$base" || return 1
  if [ -s "$out/all.lcov" ]; then scripts/coverage-gate.sh "$out/all.lcov"; fi
}

shuttle() {
  touches crates/storage crates/node crates/export crates/object crates/wire Cargo.lock || { echo "nothing of the node changed" > "$out/skip"; return 0; }
  RUSTFLAGS="-D warnings --cfg shuttle" SHUTTLE_ITERATIONS=1000 CARGO_TARGET_DIR=target/shuttle \
    cargo test --locked -p leader0-storage -p leader0-node --lib model_shuttle
}

acceptance() {
  local features=()
  if [ "$full" = 1 ]; then scripts/acceptance.py; return; fi
  mapfile -t features < <(scripts/acceptance.py reached "$base...HEAD" | sed '/^$/d')
  [ "${#features[@]}" -gt 0 ] || { echo "no scenario reached" > "$out/skip"; return 0; }
  scripts/acceptance.py "${features[@]}"
}

models() {
  if [ "$full" != 1 ] && [[ " $needs " != *" models "* ]]; then echo "nothing of the models changed" > "$out/skip"; return 0; fi
  export MODELS_CACHE_DIR=${MODELS_CACHE_DIR:-$PWD/target/models-passes}
  cargo run --release --locked -p leader0-models -- test &&
    cargo test --release --locked -p leader0-models &&
    cargo run --release --locked -p leader0-models -- pr
}

main() {
  local jobs=() j rc failed=0 t0 rows=() alone=
  full=0
  while [ $# -gt 0 ]; do
    case "$1" in
      --full) full=1 ;;
      *) [[ " $JOBS " == *" $1 "* ]] || die "no such job: $1 (of: $JOBS)"; jobs+=("$1") ;;
    esac
    shift
  done
  if [ "${#jobs[@]}" -gt 0 ]; then alone=" (\`${jobs[*]}\` alone)"; fi
  cd "$(dirname "$self")/.."
  [ -z "$(git status --porcelain)" ] || die "the tree has changes: commit them, the summary is of a commit"
  for j in nextest llvm-cov; do command -v "cargo-$j" > /dev/null || die "needs cargo-$j"; done
  git fetch -q origin main || echo "ci-local: could not fetch origin/main, comparing with what is here" >&2
  head=$(git rev-parse HEAD) base=$(git merge-base HEAD origin/main) out=$PWD/target/ci-local
  # (killed tests leave gigabytes in it)
  rm -rf "$out"/*.lcov "$out/tmp"
  mkdir -p "$out/tmp"
  export TMPDIR=$out/tmp
  trap 'rm -rf "$out/tmp"' EXIT
  export RUSTFLAGS="-D warnings"
  needs=$(scripts/ci-paths.py needs "$base...HEAD")
  if [ "${#jobs[@]}" -eq 0 ]; then
    read -ra jobs <<< "$JOBS"
    # (documentation alone, or what pr.yml alone checks: no build)
    if [ "$full" = 0 ] && [ -z "$needs" ]; then jobs=(names); fi
  fi
  for j in $JOBS; do
    if [[ " ${jobs[*]} " != *" $j "* ]]; then rows+=("| $j | not run | |"); continue; fi
    t0=$SECONDS rc=0
    rm -f "$out/skip"
    echo "== $j (target/ci-local/$j.log)" >&2
    # (a subshell of its own: errexit is off in a command whose status is asked)
    ("$j") > "$out/$j.log" 2>&1 || rc=$?
    if [ "$rc" != 0 ]; then
      failed=1
      rows+=("| $j | **failed**$(if grep -qF 'No space left on device' "$out/$j.log"; then echo ": the disk was full"; fi) | $((SECONDS - t0)) s |")
      grep -E '^(error|::error)|^ +(FAIL|TIMEOUT|SIG[A-Z]+) \[|^ +Defined: |^not run by any|^  crates/' "$out/$j.log" | awk '!s[$0]++' | head -n 20 >&2 || true
      # (what does not compile fails every job after it)
      if [ "$j" = lint ] && grep -q '^error: could not compile' "$out/$j.log" && grep -qE '^error\[E' "$out/$j.log"; then
        echo "ci-local: it does not compile, the rest is not run" >&2
        jobs=(names lint)
      fi
    elif [ -e "$out/skip" ]; then rows+=("| $j | not needed: $(cat "$out/skip") | |")
    else rows+=("| $j | ok | $((SECONDS - t0)) s |"); fi
  done
  rows+=("| kani, fuzz, clients, config-suite, perf-gate | CI's | |")
  {
    echo "**scripts/ci-local.sh$(if [ "$full" = 1 ]; then echo " --full"; fi)**: $([ "$failed" = 0 ] && echo passed || echo FAILED)$alone on \`$head\`, merge base \`$base\`"
    behind=$(git rev-list --count "$base..origin/main")
    [ "$behind" = 0 ] || echo "($behind commits behind main)"
    printf '\n| job | result | time |\n|---|---|---|\n'
    printf '%s\n' "${rows[@]}"
  } | tee "$out/summary.md"
  return "$failed"
}

# shellcheck disable=SC2016 # (the stubs' own `$`, and backquotes that are text)
test_() {
  local t rc out_
  unset LEADER0_NODE_BIN
  t=$(mktemp -d)
  # shellcheck disable=SC2064 # (now: `t` is local)
  trap "rm -rf '$t'" EXIT
  mkdir -p "$t/bin" "$t/w/scripts" "$t/w/.github/workflows" "$t/w/crates/a"
  g() { git -C "$t/w" -c user.name=t -c user.email=t@t "$@"; }
  # A cargo that writes a report, and fails as $STUB/fail says; scripts that say what they were given
  cat > "$t/bin/cargo" <<'STUB'
#!/usr/bin/env bash
echo "cargo $* ${LD_PRELOAD:+nosync} TMPDIR=$TMPDIR node=${LEADER0_NODE_BIN:-}" >> "$STUB/ran"
while read -r word; do if [ -n "$word" ] && [[ "$*" == *"$word"* ]]; then cat "$STUB/says"; exit 101; fi; done < "$STUB/fail"
while [ $# -gt 0 ]; do [ "$1" = --output-path ] && echo SF: > "$2"; shift; done
exit 0
STUB
  cp "$t/bin/cargo" "$t/bin/cargo-nextest"; cp "$t/bin/cargo" "$t/bin/cargo-llvm-cov"; cp "$t/bin/cargo" "$t/bin/cargo-deny"
  for s in ci-paths.py acceptance.py formal-gate.py coverage-gate.sh shipped-features.sh locks.sh test-node.sh; do
    printf '#!/usr/bin/env bash\necho "%s $*" >> "$STUB/ran"\ncat "$STUB/%s.$1" 2> /dev/null || true\n' "$s" "$s" > "$t/w/scripts/$s"
  done
  cp "$self" "$(dirname "$self")/mutants-nosync.c" "$t/w/scripts/"
  cp "$(dirname "$self")"/../.github/workflows/{ci,pr}.yml "$t/w/.github/workflows/"
  chmod +x "$t"/bin/* "$t"/w/scripts/*
  echo /target > "$t/w/.gitignore"
  git init -q --bare "$t/o.git"
  g init -q -b main; g remote add origin "$t/o.git"
  g add -A; g commit -qm base; g push -q origin main 2> /dev/null
  g checkout -qb feat
  echo 1 > "$t/w/crates/a/lib.rs"; g add -A; g commit -qsm a
  : > "$t/says"
  # `run <exit> <arguments>`: what it says in $out_, what it ran in $t/ran
  run() {
    local want=$1; shift
    : > "$t/ran"; rc=0
    out_=$(STUB=$t PATH="$t/bin:$PATH" "$t/w/scripts/ci-local.sh" "$@" 2> "$t/err") || rc=$?
    [ "$rc" = "$want" ] || { echo "FAIL exit $rc, not $want: $*"; echo "$out_"; cat "$t/err"; exit 1; }
  }
  has() { grep -qF -- "$2" <<< "$1" || { echo "FAIL no \`$2\` in:"; echo "$1"; exit 1; }; }
  hasnt() { if grep -qF -- "$2" <<< "$1"; then echo "FAIL \`$2\` in:"; echo "$1"; exit 1; fi; }
  # a change of one crate: its tests, the scenarios it reaches, and no model
  : > "$t/fail"; echo ci > "$t/ci-paths.py.needs"; echo leader0-a > "$t/ci-paths.py.packages"; echo x.feature > "$t/acceptance.py.reached"
  run 0
  has "$out_" "passed on \`$(g rev-parse HEAD)\`, merge base \`$(g rev-parse main)\`"
  has "$out_" "| tests | ok |"; has "$out_" "| gates | ok |"
  has "$out_" "| models | not needed: nothing of the models changed |"
  has "$out_" "| shuttle | not needed"
  # (what the tests leave in their temp directory goes with the run)
  has "$(cat "$t/ran")" "TMPDIR=$t/w/target/ci-local/tmp"; [ ! -e "$t/w/target/ci-local/tmp" ] || { echo "FAIL the temp directory stayed"; exit 1; }
  has "$(cat "$t/ran")" "nextest --locked -p leader0-a"
  has "$(cat "$t/ran")" "acceptance.py x.feature"
  has "$(cat "$t/ran")" "clippy --locked -p leader0-acceptance -p leader0-acceptance-agents --test acceptance"
  # (the disk's own tests keep their fsync; CI's filters are read, not empty)
  hasnt "$(grep 'and (package(leader0-storage)' "$t/ran")" nosync
  has "$(grep 'and not (package(leader0-storage)' "$t/ran")" nosync
  hasnt "$(cat "$t/ran")" "coverage-gate.sh"
  # (a crate whose tests start a node is given one built from this tree)
  has "$(cat "$t/ran")" "test-node.sh leader0-a"; hasnt "$(cat "$t/ran")" "node=/"
  echo /a/node > "$t/test-node.sh.leader0-a"; run 0; has "$(grep nextest "$t/ran")" "node=/a/node"; rm "$t/test-node.sh.leader0-a"
  # the whole of it
  LEADER0_NODE_BIN=/x/node run 0 --full
  hasnt "$(cat "$t/ran")" test-node.sh; hasnt "$(grep nextest "$t/ran")" "node=/"
  has "$(cat "$t/ran")" "nextest --locked --workspace"; has "$(cat "$t/ran")" "coverage-gate.sh"; has "$(cat "$t/ran")" "leader0-models -- pr"
  # a failure is the summary's and the exit's, and the other jobs run
  echo "--no-report" > "$t/fail"; echo "        FAIL [   0.1s] (1/2) leader0-a a::t" > "$t/says"
  run 1
  has "$out_" "FAILED on"; has "$out_" "| tests | **failed** |"; has "$out_" "| acceptance | ok |"; has "$(cat "$t/err")" "a::t"
  # a full disk is said to be the cause
  echo "error: io: No space left on device (os error 28)" > "$t/says"
  run 1; has "$out_" "| tests | **failed**: the disk was full |"
  # crates with no test but scenarios leave no coverage to report: no failure, unless a source line
  # changed (its gate would be left out unseen) or a test did run
  echo "llvm-cov report" > "$t/fail"; echo "error: failed to merge profile data: not found *.profraw files" > "$t/says"
  run 0; has "$out_" "| tests | ok |"; has "$out_" "| gates | not needed"
  mkdir -p "$t/w/target/llvm-cov-target"; touch "$t/w/target/llvm-cov-target/a.profraw"
  run 1; has "$out_" "| tests | **failed** |"
  rm "$t/w/target/llvm-cov-target/a.profraw"
  mkdir "$t/w/crates/a/src"; echo 1 > "$t/w/crates/a/src/lib.rs"; g add -A; g commit -qsm src
  run 1; has "$out_" "| tests | **failed** |"
  g reset -q --hard HEAD~1
  # (a source of another language there is no Rust coverage's: a client's Python)
  mkdir -p "$t/w/clients/py/src"; echo 1 > "$t/w/clients/py/src/a.py"; g add -A; g commit -qsm py
  run 0; has "$out_" "| tests | ok |"
  g reset -q --hard HEAD~1
  # (nor are the protocol models', whose tests are the formal checks)
  mkdir -p "$t/w/crates/models/src"; echo 1 > "$t/w/crates/models/src/a.rs"; g add -A; g commit -qsm models
  run 0; has "$out_" "| tests | ok |"
  g reset -q --hard HEAD~1
  # what does not compile stops it
  echo clippy > "$t/fail"; printf 'error[E0063]: missing field\nerror: could not compile `leader0-a`\n' > "$t/says"
  run 1
  has "$out_" "| tests | not run |"; hasnt "$(cat "$t/ran")" nextest
  # documentation alone builds nothing; one job alone runs alone
  : > "$t/fail"; : > "$t/ci-paths.py.needs"
  run 0; has "$out_" "| lint | not run |"; hasnt "$(cat "$t/ran")" cargo
  echo ci > "$t/ci-paths.py.needs"
  run 0 lint; has "$out_" "passed (\`lint\` alone) on"; has "$out_" "| lint | ok |"; has "$out_" "| tests | not run |"
  # a commit without its sign-off, and a tree with changes
  echo 2 > "$t/w/crates/a/lib.rs"
  run 2 names; has "$(cat "$t/err")" "the tree has changes"
  g commit -qam unsigned
  run 1 names; has "$(cat "$t/err")" "no Signed-off-by"
  # a name that pr.yml refuses (spelled so that this file has none of them)
  g commit -q --amend -s --no-edit
  run 0 names
  echo "poly""form" > "$t/w/crates/a/lib.rs"; g commit -qsam name
  run 1 names; has "$(cat "$t/err")" "stale internal reference"
  echo "ci-local: ok"
}

if [ "${1:-}" = test ]; then test_; else main "$@"; fi
