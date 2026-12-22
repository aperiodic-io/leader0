# n8n at the page's version (no lockfile: npm's is 1.2 MB). Needs Node.js 24.
[ -x "$1/node_modules/.bin/n8n" ] || npm install --prefix "$1" --silent --no-audit --no-fund n8n@2.50.18
ln -sf node_modules/.bin/n8n "$1/n8n"
