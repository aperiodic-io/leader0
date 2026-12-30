#!/usr/bin/env bash
# Regenerate the CI constraints (ci-requirements-<version>.txt): the dev dependencies ci.sh
# installs, pinned per Python version so a dependency release reaches CI only when someone bumps
# it in a pull request. Existing pins are kept (uv pip compile reads the file it writes); pass
# --upgrade to re-resolve every package, or --upgrade-package <name> to bump one.
#   clients/python/ci-requirements.sh [--upgrade | --upgrade-package <name>] [python-version...]
#   (default versions: the ones CI and ci.sh run, 3.10 3.12 3.14)
set -euo pipefail
cd "$(dirname "$0")"
flags=()
versions=()
while [ $# -gt 0 ]; do
    case "$1" in
        --upgrade) flags+=("$1"); shift ;;
        --upgrade-package|-P) flags+=("$1" "$2"); shift 2 ;;
        *) versions+=("$1"); shift ;;
    esac
done
[ "${#versions[@]}" -gt 0 ] || versions=(3.10 3.12 3.14)
for v in "${versions[@]}"; do
    out="ci-requirements-$v.txt"
    uv pip compile pyproject.toml --extra dev --python-version "$v" --no-header --no-annotate -q \
        ${flags[@]+"${flags[@]}"} -o "$out"
    tmp=$(mktemp)
    {
        echo "# CI dependencies for Python $v, pinned so a dependency release cannot turn every PR red."
        echo "# Regenerate: clients/python/ci-requirements.sh $v (bump one: --upgrade-package <name>)"
    } > "$tmp"
    cat "$out" >> "$tmp"
    mv "$tmp" "$out"
    echo "$out: $(grep -c '==' "$out") packages pinned"
done
