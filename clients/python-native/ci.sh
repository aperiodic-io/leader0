#!/usr/bin/env bash
# The native Python SDK's gate, as CI's python-client job runs it: from anywhere, with
# $LEADER0_NODE the node the acceptance scenarios run and $PYTHON the interpreter uv finds or
# fetches (default 3.12).
#   clients/python-native/ci.sh [work dir]
#   lint   ruff (lint and format) and mypy --strict
#   test   every test: the corpus, property and fuzz tests (hypothesis), the client against fake
#          nodes, the acceptance scenarios against real nodes; under coverage, at its floors
#   pkg    the sdist and the wheel built, and the wheel installed alone (no publish step)
set -euo pipefail
: "${LEADER0_NODE:?the leader0-node the acceptance scenarios run}"
here=$(cd "$(dirname "$0")" && pwd)
w=${1:-$(mktemp -d)}
# the floors: lines of src/ the suites reach (the C and Go clients' 90), and lines and branches
LINE_FLOOR=90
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
"$py/python" -c 'from leader0_native import wire; print("zstd:", wire.HAS_ZSTD)'
COVERAGE_FILE="$w/.coverage" HYPOTHESIS_PROFILE=ci "$py/coverage" run -m pytest -q -p no:cacheprovider
COVERAGE_FILE="$w/.coverage" "$py/coverage" report  # (lines and branches: fail_under, pyproject.toml)
COVERAGE_FILE="$w/.coverage" "$py/coverage" json -q -o "$w/coverage.json"
"$py/python" - "$w/coverage.json" "$LINE_FLOOR" <<'EOF'
import json, sys
t = json.load(open(sys.argv[1]))["totals"]
lines = 100 * t["covered_lines"] / t["num_statements"]
print(f"lines: {lines:.1f}% (floor {sys.argv[2]}%)")
sys.exit(lines < float(sys.argv[2]))
EOF
done_

step pkg
rm -rf "$w/dist"
uv build -q --out-dir "$w/dist" "$here"
uv venv -q -p "${PYTHON:-3.12}" "$w/clean"
VIRTUAL_ENV="$w/clean" uv pip install -q "$w"/dist/*.whl
"$w/clean/bin/python" -c 'import leader0_native, leader0_native.sync; print("wheel:", leader0_native.__version__)'
done_
