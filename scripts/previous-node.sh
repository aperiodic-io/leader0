#!/usr/bin/env bash
# Builds the previous release's leader0-node and prints its path (features/upgrade.feature).
# "Previous" is the newest release before HEAD: the latest `vX.Y.Z` tag reachable from HEAD's
# first parent (docs/RELEASING.md; `clients/go/vX.Y.Z` is an SDK's, not a node's). An argument,
# or LEADER0_PREVIOUS_REF (the acceptance steps call it without one), names another ref: the
# release to rehearse a rollout from. Needs the history and the tags (CI: `fetch-depth: 0`).
# `previous-node.sh ref` prints the commit and builds nothing; `test` checks the selection.
# It is built in target/previous (a git worktree and its own target directory, both removed
# after), and the binary is kept per commit: a second call is a `test -x`.
set -euo pipefail

# `previous-node.sh test`: which commit a repository's history selects, on a throwaway one.
if [ "${1:-}" = test ]; then
  t=$(mktemp -d)
  trap 'rm -rf "$t"' EXIT
  self=$(realpath "$0")
  unset LEADER0_PREVIOUS_REF
  export GIT_CONFIG_GLOBAL=/dev/null GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
  git init -q "$t" && mkdir "$t/scripts" && cp "$self" "$t/scripts/previous-node.sh"
  c() { git -C "$t" commit -q --allow-empty -m "$1" && git -C "$t" rev-parse HEAD; }
  ref() { "$t/scripts/previous-node.sh" ref "$@"; }
  is() { [ "$2" = "$3" ] || { echo "previous-node.sh test: $1: got '$2', not '$3'" >&2; exit 1; }; }
  first=$(c one)
  if out=$(ref 2> "$t/err"); then is "with no release tag" "$out" "a refusal"; fi
  grep -q 'no release tag' "$t/err" || { echo "previous-node.sh test: no release tag, unsaid: $(cat "$t/err")" >&2; exit 1; }
  git -C "$t" tag v0.1.0
  second=$(c two)
  git -C "$t" tag clients/go/v0.2.0 # an SDK's tag is no release of the node
  c three > /dev/null
  is "the newest release before HEAD" "$(ref)" "$first"
  git -C "$t" tag v0.2.0
  is "HEAD a release itself" "$(ref)" "$first"
  is "a ref given" "$(ref "$second")" "$second"
  echo "previous-node.sh test: ok"
  exit 0
fi
print=
if [ "${1:-}" = ref ]; then print=1; shift; fi

cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
ref=${1:-${LEADER0_PREVIOUS_REF:-}}
if [ -z "$ref" ] && ! ref=$(git describe --tags --abbrev=0 --match 'v[0-9]*' HEAD^ 2> /dev/null); then
  echo "previous-node.sh: no release tag (vX.Y.Z) before HEAD: fetch the history and tags, or name a ref" >&2
  exit 1
fi
sha=$(git rev-parse --verify "$ref^{commit}")
if [ -n "$print" ]; then echo "$sha"; exit 0; fi
dir=target/previous
bin=$PWD/$dir/leader0-node-$sha
if ! [ -x "$bin" ]; then
  git worktree remove --force "$dir/src" 2>/dev/null || rm -rf "$dir/src"
  git worktree prune
  git worktree add -q --detach "$dir/src" "$sha" >&2
  # (the package that has the binary at that release, and the binary's name then: mesh before
  # cluster)
  for c in cluster mesh; do
    b=$(ls "$dir/src/crates/$c/src/bin/"*-node.rs 2> /dev/null | head -1) && [ -n "$b" ] && break
  done
  n=$(basename "$b" .rs) && p=${n%-node}-$c
  # (its toolchain installed afresh if cargo does not run: CI's cached one can be half installed,
  # "'cargo' is not installed" or "detected conflict: 'bin/cargo-clippy'", which no install over it
  # mends; the channel read from the file, as any rustup command trips on the broken toolchain)
  (cd "$dir/src" && { cargo --version > /dev/null 2>&1 || {
    t=$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)
    rustup toolchain uninstall "$t" >&2 && rustup toolchain install --no-self-update >&2
  }; } && CARGO_TARGET_DIR="$PWD/../target" cargo build -q --locked -p "$p" --bin "$n" >&2)
  cp "$dir/target/debug/$n" "$bin"
  git worktree remove --force "$dir/src"
  rm -rf "${dir:?}/target" # only the binary is kept: a second build tree is gigabytes
fi
echo "$bin"
