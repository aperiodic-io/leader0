#!/usr/bin/env bash
# Builds the previous release's leader0-node and prints its path (features/upgrade.feature).
# "Previous" is the latest tag before HEAD. While nothing is tagged it is STAND_IN, a pinned
# commit: the last main before peer protocol 10. Until 1.0 each format and protocol keeps
# its current version and the one before (N-1), and this commit writes and speaks the N-1 ones
# (segment format 3, peer protocol 9, placement 3, owned 4); a release that drops more moves the
# pin with it. Replace the pin by tagging a release. An
# argument, or LEADER0_PREVIOUS_REF (the acceptance steps call it without one), names another ref:
# the release to rehearse a rollout from. Where that ref is HEAD itself (a rollout from a commit
# to itself would cross nothing) its first parent is built.
# Needs the ref in the checkout (CI: `fetch-depth: 0`).
# It is built in target/previous (a git worktree and its own target directory, both removed
# after), and the binary is kept per commit: a second call is a `test -x`.
set -euo pipefail
cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
STAND_IN=742a4db88ff88cc9658f8d1ea4fe329e03ded5fc # main before an earlier change (peer protocol 10), until the first tag
ref=${1:-${LEADER0_PREVIOUS_REF:-$(git describe --tags --abbrev=0 HEAD^ 2>/dev/null || echo "$STAND_IN")}}
sha=$(git rev-parse "$ref^{commit}")
if [ $# = 0 ] && [ -z "${LEADER0_PREVIOUS_REF:-}" ] && [ "$sha" = "$(git rev-parse HEAD)" ]; then sha=$(git rev-parse HEAD^); fi
dir=target/previous
bin=$PWD/$dir/leader0-node-$sha
if ! [ -x "$bin" ]; then
  git worktree remove --force "$dir/src" 2>/dev/null || rm -rf "$dir/src"
  git worktree prune
  git worktree add -q --detach "$dir/src" "$sha" >&2
  # (the package that has the binary at that release, and the binary's name then: mesh before
  # cluster, tenancy since the tenancy split, the node's own since clustering left the repository)
  for c in tenancy cluster mesh node; do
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
