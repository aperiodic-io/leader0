#!/bin/sh
# Writes each tool's requirements.txt, every package pinned and hashed, from its requirements.in.
cd "$(dirname "$0")"
for f in */requirements.in; do
  (cd "$(dirname "$f")" && uv pip compile -q --generate-hashes --universal --python-version 3.12 \
    --custom-compile-command integrations/config-suite/tools/lock.sh requirements.in -o requirements.txt)
done
