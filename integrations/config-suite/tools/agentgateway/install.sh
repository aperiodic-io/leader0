#!/bin/sh
# agentgateway's release binary, checked against its hash.
set -e
cd "$1"
[ -x agentgateway ] && exit 0
curl -sSfL -o agentgateway.tmp https://github.com/agentgateway/agentgateway/releases/download/v1.8.1/agentgateway-linux-amd64
echo "69ed119d794b772eaeab84e7384043a8557c3b336c7a1988284ad682549bb191  agentgateway.tmp" | sha256sum -c - >/dev/null
chmod +x agentgateway.tmp
mv agentgateway.tmp agentgateway
