#!/usr/bin/env bash
# The native Python SDK's gate, as CI's python-client job runs it: from anywhere, with
# $LEADER0_NODE the node the acceptance scenarios run and $PYTHON the interpreter uv finds or
# fetches (default 3.12).
#   clients/python-native/ci.sh [work dir]
#   lint   ruff (lint and format) and mypy --strict
#   test   every test: the corpus and the conformance suite (clients/conformance), property, model
#          and fuzz tests (hypothesis), the client against fake nodes, the acceptance scenarios
#          (scenarios.json's, each by id) against real nodes; under coverage, at its floors
#   pkg    the sdist and the wheel built, and the wheel installed alone (no publish step)
set -euo pipefail
: "${LEADER0_NODE:?the leader0-node the acceptance scenarios run}"
here=$(cd "$(dirname "$0")" && pwd)
w=${1:-$(mktemp -d)}
# the floors (clients/ARCHITECTURE.md, every client): 90% of the lines of src/, 85% of its branches
LINE_FLOOR=90
BRANCH_FLOOR=85
step() { echo "::group::$1"; }
done_() { echo "::endgroup::"; }
export LEADER0_NODE=$(cd "$(dirname "$LEADER0_NODE")" && pwd)/$(basename "$LEADER0_NODE")

uv venv -q -p "${PYTHON:-3.12}" "$w/venv"
py="$w/venv/bin"
VIRTUAL_ENV="$w/venv" uv pip install -q -e "$here[dev]"
cd "$here"

step lint
"$py/ruff" check src tests
"$py/ruff" format --check src tests
"$py/mypy"
done_

step test
"$py/python" -c 'from leader0_native import codec; print("zstd:", codec.HAS_ZSTD)'
COVERAGE_FILE="$w/.coverage" HYPOTHESIS_PROFILE=ci "$py/coverage" run -m pytest -q -p no:cacheprovider
COVERAGE_FILE="$w/.coverage" "$py/coverage" report  # (lines and branches: fail_under, pyproject.toml)
COVERAGE_FILE="$w/.coverage" "$py/coverage" json -q -o "$w/coverage.json"
"$py/python" - "$w/coverage.json" "$LINE_FLOOR" "$BRANCH_FLOOR" <<'EOF'
import json, sys
t = json.load(open(sys.argv[1]))["totals"]
lines = 100 * t["covered_lines"] / t["num_statements"]
branches = 100 * t["covered_branches"] / t["num_branches"]
print(f"lines: {lines:.1f}% (floor {sys.argv[2]}%), branches: {branches:.1f}% (floor {sys.argv[3]}%)")
sys.exit(lines < float(sys.argv[2]) or branches < float(sys.argv[3]))
EOF
done_

step pkg
rm -rf "$w/dist"
uv build -q --out-dir "$w/dist" "$here"
uv venv -q -p "${PYTHON:-3.12}" "$w/clean"
VIRTUAL_ENV="$w/clean" uv pip install -q "$w"/dist/*.whl
"$w/clean/bin/python" -c 'import leader0_native, leader0_native.sync; print("wheel:", leader0_native.__version__)'
done_
