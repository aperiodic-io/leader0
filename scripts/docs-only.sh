#!/usr/bin/env bash
# Exit 0 when every file changed between BASE and HEAD is documentation, 1 otherwise.
# Used by ci.yml and release.yml to keep docs-only changes out of the heavy jobs.
set -euo pipefail
base=$1 head=$2
changed=$(git diff --name-only "$base...$head")
[ -n "$changed" ] || exit 1
! grep -qvE '^docs/|\.md$|^(LICENSE|NOTICE)$' <<< "$changed"
