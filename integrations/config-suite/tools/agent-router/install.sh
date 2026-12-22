#!/bin/sh
# Agent Router's `aigw`, its release binary checked against its hash, behind a wrapper that keeps
# the Envoy it downloads on first run here (the suite gives every run a new HOME).
set -e
cd "$1"
[ -x aigw ] && exit 0
curl -sSfL -o aigw.bin https://github.com/envoyproxy/ai-gateway/releases/download/v1.3.0/aigw-linux-amd64
echo "280b44c60dde886b34cf8350c0e364e4907669deabdf1c041352a1ee9f967fdd  aigw.bin" | sha256sum -c - >/dev/null
chmod +x aigw.bin
cat > aigw <<WRAP
#!/bin/sh
export AIGW_DATA_HOME="$PWD/data"
exec "$PWD/aigw.bin" "\$@"
WRAP
chmod +x aigw
