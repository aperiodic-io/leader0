#!/bin/sh
# Bifrost's gateway binary (what `npx @maximhq/bifrost` downloads), checked against its hash.
set -e
cd "$1"
[ -x bifrost-http ] && exit 0
curl -sSfL -o bifrost.tmp https://downloads.getmaxim.ai/bifrost/v2.9.2/linux/amd64/bifrost-http
echo "0ab36917e5d065dd2c202b8694bf8205e3ab4fa09a131ac4e8c237e3c1da95ce  bifrost.tmp" | sha256sum -c - >/dev/null
chmod +x bifrost.tmp
mv bifrost.tmp bifrost-http
