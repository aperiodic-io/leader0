- `leader0-gateway-community dev` starts the node as a process of its own
  (`leader0-node`, a cell of one, beside the gateway or on PATH, or `--node-bin`) instead of linking
  it. A clone builds both before `dev`: `cargo build -p leader0-cell -p
  leader0-gateway-community`. The node's config and log are `./.leader0/node.json` and
  `./.leader0/node.log`; Ctrl-C drains the node, and killing `dev` kills it. The node
  keeps an event for a week (`retention_ms`), and refuses a `./.leader0` that an older `dev` wrote:
  remove that directory to start anew.
