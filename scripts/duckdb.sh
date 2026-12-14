#!/usr/bin/env bash
# The DuckDB CLI on PATH, for features/export.feature's `delta_scan` (the scenario installs the
# delta extension itself: `INSTALL delta`, from DuckDB's extension repository). Pinned; run by
# the acceptance jobs that run that feature (ci.yml, nightly.yml).
# Limitation: the release's zip is not checked against a pinned digest; add one with the next bump
set -euo pipefail
version=1.4.2
dir="${DUCKDB_DIR:-$HOME/.local/bin}"
arch=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
if ! "$dir/duckdb" --version 2>/dev/null | grep -q "v$version"; then
  mkdir -p "$dir"
  tmp=$(mktemp -d)
  curl -fsSL --retry 3 -o "$tmp/duckdb.zip" \
    "https://github.com/duckdb/duckdb/releases/download/v$version/duckdb_cli-linux-$arch.zip"
  unzip -o -q "$tmp/duckdb.zip" -d "$dir"
  rm -rf "$tmp"
fi
if [ -n "${GITHUB_PATH:-}" ]; then echo "$dir" >> "$GITHUB_PATH"; fi
"$dir/duckdb" --version
