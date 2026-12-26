#!/usr/bin/env bash
# The node process that tests start (crates/testkit), for a run of some packages' tests:
#   scripts/test-node.sh <package>... [-- <cargo build args>]
#     # builds it if one of their tests starts it, and prints its path (LEADER0_NODE_BIN); prints
#     # nothing if none does
#   scripts/test-node.sh test   # its own check
# A run of the whole workspace builds it beside the tests, where the testkit looks; a run of a few
# packages does not: nothing they are built from is the node.
set -euo pipefail
self=$(realpath "$0")

if [ "${1:-}" = test ]; then
  t=$(mktemp -d)
  trap 'rm -rf "$t"' EXIT
  mkdir -p "$t/scripts" "$t/bin"
  cp "$self" "$t/scripts/"
  printf '#!/usr/bin/env bash\n[ "$2" != broken ] || exit 1\n[ "$2" != a ] || echo a\n' > "$t/scripts/ci-paths.py"
  printf '#!/usr/bin/env bash\necho "$*" >> "%s/ran"\n' "$t" > "$t/bin/cargo"
  chmod +x "$t"/*/*
  fail() { echo "test-node.sh test: $*" >&2; exit 1; }
  run() { PATH="$t/bin:$PATH" CARGO_TARGET_DIR="$t" "$t/scripts/test-node.sh" "$@"; }
  [ -z "$(run b)" ] && [ ! -e "$t/ran" ] || fail "a node for tests that start none"
  [ "$(run a -- --config x)" = "$t/debug/leader0-node-single-agents" ] || fail "no path"
  grep -q 'build .*--bin leader0-node-single-agents --config x$' "$t/ran" || fail "built with: $(cat "$t/ran")"
  if run broken > /dev/null 2>&1; then fail "a look that fails was taken for none"; fi
  printf '#!/usr/bin/env bash\nexit 101\n' > "$t/bin/cargo"
  if run a > /dev/null 2>&1; then fail "a build that fails gave a path"; fi
  echo "test-node.sh test: ok"
  exit 0
fi

cd "$(dirname "$self")/.."
packages=()
while [ $# -gt 0 ] && [ "$1" != -- ]; do packages+=("$1"); shift; done
[ $# -eq 0 ] || shift
starts=$(scripts/ci-paths.py starts-a-node "${packages[@]}")
[ -n "$starts" ] || exit 0
cargo build --locked -p leader0-node-agents --bin leader0-node-single-agents "$@" >&2
echo "$(realpath "${CARGO_TARGET_DIR:-target}")/debug/leader0-node-single-agents"
