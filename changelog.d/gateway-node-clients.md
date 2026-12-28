- The gateway can forward each tenant's own token or key to the nodes (`forward_tokens`, off by
  default), through its frames and HTTP doors and the products' requests made on a tenant's
  behalf through the HTTP door: the nodes then check, count and limit each tenant themselves, one
  rate however many gateways it comes through. The gateway's own writes stay on `node_token`. It
  refuses `forward_tokens` beside `listen_kafka`, whose door reaches the nodes with `node_token`
  alone.
- `node_tokens` gives the gateway's jobs a token each, `node_token` where one is left out, to
  scope on the nodes to what the job needs: `shares`, which share links' reads present, and
  `router` and `redrive`, the clients a gateway gives the trace router and the MCP tasks'
  re-driver (`Shared::router`, `Shared::redrive`). An empty one, or one that is a tenant's, is
  refused.
