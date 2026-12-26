#!/usr/bin/env bash
# Pull requests merged onto main in the order given, and checked as one: each was green alone, and
# what breaks is two of them together (a field one adds and a literal the other writes).
#   scripts/train-check.sh [--base <commit>] <pr>...   # exit 0: the train holds; 1: a PR breaks it
#   scripts/train-check.sh test                        # its own check
# In a worktree of its own, kept with its builds between runs (LEADER0_TRAIN_DIR, default
# ~/.cache/leader0/train), so a run compiles what the train changes. Needs cargo-nextest.
#
# The whole train is checked once, in stages, each stopping at the first failure:
#   merge       a pull request that conflicts with the train before it breaks it
#   compile     the workspace's every target, and both acceptance suites (`test = false` keeps
#               them out of `--all-targets`)
#   lib         the unit, property and model tests of leader0-cluster, leader0-node and every
#               other crate the train changes
#   acceptance  the feature files the train reaches (scripts/acceptance.py reached)
# What fails is run again on fewer of the pull requests (a bisection), what failed alone, down to
# the first that breaks it, or to main itself. A test that fails and then passes on the same train
# is reported as a flake and breaks nothing. A failure on a full disk is no verdict (exit 2).
#
# The last line is `train ok <pr>...` or `train broken by <pr|main>: <stage>: <what>`.
set -euo pipefail
self=$(realpath "$0")
here=$(dirname "$self")
# (22 GB of the 29 that a train's builds took)
export CARGO_INCREMENTAL=0

die() { echo "train-check: $1" >&2; exit 2; }
name() { sed -nE '0,/^name = /s/^name = "(.*)"/\1/p' "$1/Cargo.toml"; }
at() { git -C "$tree" checkout -q --detach "$1"; }

# Each stage runs on the tree as it stands, writes what failed in $dir/failed, one a line, and
# reads what to run alone, if anything, from its arguments.
compile() { # [directory of a crate]...
  local d what=()
  for d in "$@"; do if [ -e "$d/Cargo.toml" ]; then what+=(-p "$(name "$d")"); fi; done
  if [ "${#what[@]}" -eq 0 ]; then what=(--workspace); fi
  cargo check --locked "${what[@]}" --all-targets --message-format short &&
    cargo check --locked -p leader0-acceptance -p leader0-acceptance-agents --test acceptance --message-format short && return
  # shellcheck disable=SC2016 # (sed's own `$`)
  sed -nE 's/^([^ ]+\.rs:[0-9]+:[0-9]+: error.*)$/\1/p' "$log" | sort -u > "$dir/failed"
  return 1
}

lib() { # ["<package> <test>"]...
  local p node packages=() only=()
  if [ "$#" -gt 0 ]; then crates=$(printf '%s\n' "${@%% *}" | sort -u); fi
  for p in $crates; do
    # (a crate that an earlier merge of the train does not have yet)
    if cargo metadata --no-deps --format-version 1 --locked 2> /dev/null | grep -q "\"name\":\"$p\""; then packages+=(-p "$p"); fi
  done
  for p in "$@"; do only+=("(package(${p% *}) & test(=${p#* }))"); done
  if [ "$#" -gt 0 ]; then only=(-E "$(printf '%s|' "${only[@]}" | sed 's/|$//')"); fi
  # (the node process that some of them start; an earlier merge of the train may not have the script)
  if [ -x scripts/test-node.sh ]; then
    node=$(scripts/test-node.sh $crates) || return 1
    [ -z "$node" ] || export LEADER0_NODE_BIN=$node
  fi
  # (fsync is a no-op, as in scripts/mutants.sh: these tests wait on the disk half their time, and
  # none can tell)
  cc -shared -fPIC -o "$dir/nosync.so" "$here/mutants-nosync.c" 2> /dev/null || rm -f "$dir/nosync.so"
  if [ -e "$dir/nosync.so" ]; then export LD_PRELOAD=$dir/nosync.so; fi
  cargo nextest run --locked "${packages[@]}" --lib --max-fail 5 --no-tests=pass --color never "${only[@]}" && return
  sed -nE 's/^ +(FAIL|TIMEOUT|SIG[A-Z]+|ABORT) \[[^]]*\] +(\([^)]*\) +)?([^ ]+ [^ ]+)$/\3/p' "$log" | sort -u > "$dir/failed"
  return 1
}

acceptance() { # [feature file]...
  local f files=()
  # (the ones this point of the train has)
  for f in "$@"; do if [ -e "$f" ]; then files+=("$f"); fi; done
  [ "${#files[@]}" -gt 0 ] || return 0
  # (the tree's own, or this one on a tree older than it)
  local run=scripts/acceptance.py
  [ -e "$run" ] || run=$here/acceptance.py
  "$run" "${files[@]}" && return
  sed -nE 's/^ +Defined: ([^ ]+\.feature):.*/\1/p' "$log" | sort -u | while read -r f; do printf '%s\n' "${files[@]}" | grep -F "$f" || true; done | sort -u > "$dir/failed"
  return 1
}

# The stage `$1` on the commit `$2`: how it went, its output in a log of its own
stage() { # <stage> <commit> [what to run alone]...
  local s=$1 c=$2 rc=0
  shift 2
  at "$c"
  log=$dir/$s.log
  : > "$dir/failed"
  (cd "$tree" && "$s" "$@") > "$log" 2>&1 || rc=$?
  if [ "$rc" != 0 ] && grep -qF 'No space left on device' "$log"; then die "no verdict: the disk was full during $s ($log)"; fi
  return "$rc"
}

main() {
  local base=origin/main prs=() n=0 pr s i lo hi mid broken="" t0 failed
  while [ $# -gt 0 ]; do
    case "$1" in
      --base) base=${2:?a commit}; shift ;;
      *[!0-9]* | '') die "not a pull request's number: $1" ;;
      *) prs+=("$1") ;;
    esac
    shift
  done
  [ "${#prs[@]}" -gt 0 ] || { sed -n '4,5s/^# *//p' "$self" >&2; exit 2; }
  command -v cargo-nextest > /dev/null || die "needs cargo-nextest (https://nexte.st)"
  dir=${LEADER0_TRAIN_DIR:-$HOME/.cache/leader0/train} tree=$dir/tree
  mkdir -p "$dir"
  exec 9> "$dir/lock"
  flock -n 9 || die "another run holds $dir (LEADER0_TRAIN_DIR names another)"
  git -C "$here" fetch -q origin main
  if [ -d "$tree" ] && [ "$(git -C "$tree" rev-parse --git-common-dir 2> /dev/null)" != "$(cd "$here" && git rev-parse --path-format=absolute --git-common-dir)" ]; then
    die "$tree is not a worktree of this repository: remove it, or name another directory (LEADER0_TRAIN_DIR)"
  fi
  if [ ! -d "$tree" ]; then git -C "$here" worktree prune; git -C "$here" worktree add -q --detach "$tree" "$base"; fi
  # (a run that was stopped leaves a merge half done; the builds are ignored files, and stay)
  git -C "$tree" merge --abort 2> /dev/null || true
  git -C "$tree" reset -q --hard && git -C "$tree" clean -qfd
  tips=("$(git -C "$here" rev-parse "$base^{commit}")")
  at "${tips[0]}"
  echo "main ${tips[0]}"

  for pr in "${prs[@]}"; do
    git -C "$here" fetch -q origin "pull/$pr/head" || die "no pull request $pr"
    head=$(git -C "$here" rev-parse FETCH_HEAD)
    if ! git -C "$tree" -c user.name=train -c user.email=train@localhost -c commit.gpgsign=false \
      merge -q --no-ff -m "train: #$pr" "$head" > /dev/null 2>&1; then
      broken="$pr: merge: conflicts in $(git -C "$tree" diff --name-only --diff-filter=U | paste -sd ' ')"
      git -C "$tree" merge --abort 2> /dev/null || true
      break
    fi
    n=$((n + 1))
    tips+=("$(git -C "$tree" rev-parse HEAD)")
    echo "merged #$pr $head"
  done
  [ "$n" -gt 0 ] || { echo "train broken by $broken"; exit 1; }

  at "${tips[n]}"
  crates=$(cd "$tree" && git diff --name-only "${tips[0]}" HEAD -- 'crates/*' 'clients/*' | cut -d/ -f1,2 | sort -u |
    while read -r d; do if [ -e "$d/Cargo.toml" ]; then name "$d"; fi; done |
    { cat; printf 'leader0-cluster\nleader0-node\n'; } | grep -vxE 'leader0-(models|acceptance|acceptance-agents)' | sort -u | paste -sd ' ')
  mapfile -t reached < <("$here/acceptance.py" reached "${tips[0]}...${tips[n]}" | sed '/^$/d')

  for s in compile lib acceptance; do
    local first=() again=()
    if [ "$s" = acceptance ]; then first=("${reached[@]}"); fi
    t0=$SECONDS
    if stage "$s" "${tips[n]}" "${first[@]}"; then echo "$s ok ($((SECONDS - t0)) s)"; continue; fi
    mapfile -t again < "$dir/failed"
    cp "$log" "$dir/$s.failed.log"
    failed="$(head -n 3 "$dir/failed" | paste -sd ',')"
    echo "$s failed ($((SECONDS - t0)) s): ${failed:-see $dir/$s.failed.log}"
    if [ "$s" = compile ]; then mapfile -t again < <(cut -d/ -f1,2 "$dir/failed" | sort -u); fi
    if [ "${#again[@]}" -eq 0 ]; then again=("${first[@]}"); fi
    # (a tree compiles or does not; a test may do either)
    if [ "$s" != compile ] && stage "$s" "${tips[n]}" "${again[@]}"; then echo "$s flaked: $failed"; continue; fi
    lo=0 hi=$n
    while [ "$lo" -lt "$hi" ]; do
      mid=$(((lo + hi) / 2))
      if stage "$s" "${tips[mid]}" "${again[@]}"; then lo=$((mid + 1)); else hi=$mid; fi
    done
    if [ "$hi" = 0 ]; then i=main; else i=${prs[hi - 1]}; fi
    echo "train broken by $i: $s: ${failed:-see $dir/$s.failed.log}"
    exit 1
  done
  if [ -n "$broken" ]; then echo "train ok ${prs[*]:0:n}"; echo "train broken by $broken"; exit 1; fi
  echo "train ok ${prs[*]}"
}

test_() {
  local t rc out
  t=$(mktemp -d)
  # shellcheck disable=SC2064 # (now: `t` is local)
  trap "rm -rf '$t'" EXIT
  mkdir -p "$t/bin" "$t/w/scripts" "$t/w/crates/a"
  # A cargo that fails as the tree says: `x` and `y` in one file do not compile, `slow` and `lock`
  # fail a test; `flaky` fails it the first time
  cat > "$t/bin/cargo" <<'STUB'
#!/usr/bin/env bash
echo "$* node=${LEADER0_NODE_BIN:-}" >> "$STUB/ran"
has() { grep -rqx "$1" crates; }
case "$1" in
  metadata) echo '{"name":"leader0-cluster"},{"name":"leader0-node"},{"name":"leader0-a"}' ;;
  check) if has x && has y; then echo "crates/a/f.rs:1:1: error[E0063]: missing field"; exit 1; fi ;;
  nextest)
    if has full; then echo "io: No space left on device (os error 28)"; echo "        FAIL [   0.1s] (1/2) leader0-a a::t"; exit 100; fi
    if { has slow && has lock; } || { has flaky && [ ! -e "$STUB/flaked" ]; }; then
      touch "$STUB/flaked"; echo "        FAIL [   0.1s] (1/2) leader0-a a::t"; exit 100
    fi ;;
esac
STUB
  cp "$t/bin/cargo" "$t/bin/cargo-nextest"
  chmod +x "$t"/bin/*
  # (its scenarios: `bad` and `worse` together fail a.feature)
  cat > "$t/w/scripts/acceptance.py" <<'STUB'
#!/usr/bin/env bash
if [ "$1" = reached ]; then echo crates/a/a.feature; exit; fi
echo "scenarios $*" >> "$STUB/ran"
if grep -rqx bad crates && grep -rqx worse crates; then echo "      Defined: a.feature:3:5"; exit 1; fi
STUB
  # (a's tests start a node process)
  printf '#!/usr/bin/env bash\necho "node for $*" >> "$STUB/ran"\necho /a/node\n' > "$t/w/scripts/test-node.sh"
  chmod +x "$t/w/scripts/test-node.sh"
  cp "$self" "$here/mutants-nosync.c" "$t/w/scripts/"
  chmod +x "$t/w/scripts/acceptance.py"
  printf 'name = "leader0-a"\n' > "$t/w/crates/a/Cargo.toml"
  echo one > "$t/w/crates/a/a.feature"
  g() { git -C "$t/w" -c user.name=t -c user.email=t@t "$@"; }
  git init -q --bare "$t/o.git"
  g init -q -b main; g remote add origin "$t/o.git"
  g add -A; g commit -qm base; g push -q origin main
  # a pull request a word, in a file of its own but for the two that conflict
  pr() { g checkout -q -B p main; printf '%s\n' "$2" > "$t/w/crates/a/${3:-$2}"; g add -A; g commit -qm "$2"; g push -qf origin "p:refs/pull/$1/head"; g checkout -q main; }
  pr 1 fine; pr 2 x; pr 3 other; pr 4 y; pr 5 slow; pr 6 lock; pr 7 flaky; pr 8 left both; pr 9 right both; pr 10 bad; pr 11 worse; pr 12 full
  g checkout -q -B p main; g rm -q scripts/acceptance.py; g commit -qm old; g push -qf origin p:refs/pull/13/head; g checkout -q main
  expect() { # <what> <exit> <the last line> <pr>...
    local case=$1 want=$2 line=$3
    shift 3
    rc=0
    rm -f "$t/flaked"; : > "$t/ran"
    out=$(STUB=$t PATH="$t/bin:$PATH" LEADER0_TRAIN_DIR=$t/train "$t/w/scripts/train-check.sh" "$@" 2>&1) || rc=$?
    if [ "$rc" != "$want" ] || [ "$(tail -n 1 <<< "$out")" != "$line" ]; then echo "FAIL $case: exit $rc"; echo "$out"; exit 1; fi
  }
  expect "a train that holds" 0 "train ok 1 2 3" 1 2 3
  grep -q -- '-p leader0-a .*--lib' "$t/ran" || { echo "FAIL the changed crate's tests did not run"; cat "$t/ran"; exit 1; }
  { grep -q 'node for leader0-a' "$t/ran" && grep -q -- '--lib.*node=/a/node$' "$t/ran"; } || { echo "FAIL its tests' node was not built"; cat "$t/ran"; exit 1; }
  grep -q 'scenarios crates/a/a.feature' "$t/ran" || { echo "FAIL no scenario ran"; exit 1; }
  expect "two that do not compile together" 1 "train broken by 4: compile: crates/a/f.rs:1:1: error[E0063]: missing field" 1 2 3 4 5
  [ "$(grep '^check' "$t/ran" | tail -n 2 | grep -c -- '-p leader0-a --all-targets')" -ge 1 ] || { echo "FAIL the bisection checked the whole workspace"; cat "$t/ran"; exit 1; }
  expect "the same, the other way" 1 "train broken by 2: compile: crates/a/f.rs:1:1: error[E0063]: missing field" 4 1 2 3
  expect "two that fail a test together" 1 "train broken by 6: lib: leader0-a a::t" 5 1 6 3
  # (what is run again is the test that failed, alone)
  [ "$(tail -n 1 "$t/ran" | grep -v leader0-cluster | grep -c -- '-p leader0-a .*package(leader0-a) & test(=a::t)')" = 1 ] || { echo "FAIL the bisection ran more than the test that failed"; cat "$t/ran"; exit 1; }
  expect "two that fail a scenario together" 1 "train broken by 11: acceptance: crates/a/a.feature" 10 11 1
  expect "a tree older than scripts/acceptance.py" 0 "train ok 1 13" 1 13
  grep -q 'scenarios crates/a/a.feature' "$t/ran" || { echo "FAIL no scenario ran on the older tree"; exit 1; }
  # (the machine's fault, and no pull request's)
  expect "a full disk" 2 "train-check: no verdict: the disk was full during lib ($t/train/lib.log)" 1 12
  expect "a conflict" 1 "train broken by 9: merge: conflicts in crates/a/both" 1 8 9 3
  expect "a flake" 0 "train ok 7 1" 7 1
  grep -q '^lib flaked: leader0-a a::t$' <<< "$out" || { echo "FAIL the flake is not named"; exit 1; }
  # main broken by itself is no pull request's fault
  printf 'x\n' > "$t/w/crates/a/x"; printf 'y\n' > "$t/w/crates/a/y"; g add -A; g commit -qm broken; g push -q origin main
  expect "main itself broken" 1 "train broken by main: compile: crates/a/f.rs:1:1: error[E0063]: missing field" 1 3
  echo "train-check: ok"
}

if [ "${1:-}" = test ]; then test_; else main "$@"; fi
