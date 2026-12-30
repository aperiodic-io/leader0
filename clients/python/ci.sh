#!/usr/bin/env bash
# The Python SDK's gate, as CI's clients job runs it: from anywhere, with
# $LEADER0_NODE the node the acceptance scenarios run and $PYTHON the interpreter uv finds or
# fetches (default 3.12). Dev dependencies are installed from ci-requirements-$PYTHON.txt, pinned
# per Python version so a dependency release reaches CI only when someone bumps it in a PR.
#   clients/python/ci.sh [work dir]
#   codec  the trace codec's library built beside the module (clients/codec/build.sh: Rust, clang)
#   lint   ruff (lint and format) and mypy --strict, against the Python this run tests
#   test   every test: the corpus and the conformance suite (clients/conformance), property, model
#          and fuzz tests (hypothesis), the client against fake nodes, the acceptance scenarios
#          (scenarios.json's, each by id) against real nodes; under coverage, at its floors
#   pkg    the sdist and the wheel built, and the wheel installed alone, where it encodes (no publish step)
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

step codec
"$here/../codec/build.sh"
done_

uv venv -q -p "${PYTHON:-3.12}" "$w/venv"
py="$w/venv/bin"
pyver=$("$py/python" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
constraints="$here/ci-requirements-$pyver.txt"
if [[ ! -f "$constraints" ]]; then
    echo "error: no CI constraints for Python $pyver: $constraints" >&2
    echo "generate it with: $here/ci-requirements.sh $pyver" >&2
    exit 1
fi
VIRTUAL_ENV="$w/venv" uv pip install -q -e "$here" --no-deps
VIRTUAL_ENV="$w/venv" uv pip install -q -r "$constraints"
cd "$here"

step lint
"$py/ruff" check src tests
"$py/ruff" format --check src tests
"$py/mypy" --python-version "$pyver"
done_

step test
"$py/python" -c 'from leader0_client import codec; print("zstd:", codec.HAS_ZSTD)'
COVERAGE_FILE="$w/.coverage" HYPOTHESIS_PROFILE=ci "$py/coverage" run -m pytest -q -p no:cacheprovider
# (LangGraph's checkpointer 4 is of Python 3.11 on: below, its module is not run)
omit=()
"$py/python" -c 'import langgraph.checkpoint' 2> /dev/null || omit=(--omit '*/langgraph.py')
COVERAGE_FILE="$w/.coverage" "$py/coverage" report ${omit[@]+"${omit[@]}"}  # (lines and branches: fail_under, pyproject.toml)
COVERAGE_FILE="$w/.coverage" "$py/coverage" json -q ${omit[@]+"${omit[@]}"} -o "$w/coverage.json"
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
"$w/clean/bin/python" -c 'import leader0_client, leader0_client.sync, leader0_client.gateway, leader0_client.extents, leader0_client.openai_agents; print("wheel:", leader0_client.__version__)'
# (from the wheel's own library: the module's folder is the clean venv's)
"$w/clean/bin/python" -c 'from leader0_client.extents import Encoder; assert Encoder().encode(0, b"an event")[0] == 2; print("wheel encodes")'
done_
