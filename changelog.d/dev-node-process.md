- `leader0-gateway-community dev` starts the node as a process of its own
  (`leader0-node-single-agents`, beside the gateway or on PATH, or `--node-bin`) instead of linking
  it. A clone builds both before `dev`: `cargo build -p leader0-node-agents -p
  leader0-gateway-community`. The node's config and log are `./.leader0/node.json` and
  `./.leader0/node.log`; Ctrl-C drains the node, and killing `dev` kills it.
