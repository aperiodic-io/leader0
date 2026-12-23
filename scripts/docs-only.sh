#!/usr/bin/env bash
# Exit 0 when every file changed between BASE and HEAD is documentation, 1 otherwise (the pages
# of docs/integrations/ are tested, so they are not).
# Used by release.yml to keep docs-only changes out of the heavy jobs; ci.yml's `paths` say the
# same, and scripts/ci-paths.py checks that they do.
set -euo pipefail
base=$1 head=$2
changed=$(git diff --name-only "$base...$head")
[ -n "$changed" ] || exit 1
# (docs/integrations/ is run as printed by the config suite: a change there is a change to a test)
! grep -qE '^docs/integrations/' <<< "$changed" && ! grep -qvE '^docs/|\.md$|^(LICENSE|NOTICE)$' <<< "$changed"
