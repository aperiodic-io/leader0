#!/bin/sh
# The OpenTelemetry Collector's release binary, checked against its hash.
set -e
cd "$1"
[ -x otelcol ] && exit 0
curl -sSfL -o otelcol.tar.gz https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v0.167.0/otelcol_0.167.0_linux_amd64.tar.gz
echo "e8a6ff7207221f7db70772c3eb9fdacee8d90153c8809fb34cfc2bf3037b02b2  otelcol.tar.gz" | sha256sum -c - >/dev/null
tar -xzf otelcol.tar.gz otelcol
rm otelcol.tar.gz
