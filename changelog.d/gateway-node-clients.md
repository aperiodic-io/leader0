- The gateway can forward each tenant's own token or key to the nodes (`forward_tokens`, off by
  default), through every door: frames, HTTP and its products (Durable Streams, MCP tasks,
  A2A, OTLP, each on the tenant's behalf with `Http::client_for`), and Kafka. The nodes then
  check, count and limit each tenant themselves, one rate however many gateways it comes through.
  The gateway's own writes stay on `node_token`.
- The Kafka listener's `Grant` names the token a grant's requests reach the nodes with
  (`Grant::token`, None for the listener's `node_token`); a prefix's state is then held a token
  at a time.
- `node_tokens` gives the gateway's jobs a token each, `node_token` where one is left out, to
  scope on the nodes to what the job needs: `shares`, which share links' reads present, and
  `redrive`, which the MCP tasks' re-driver takes a task over with (`Shared::redrive`). An empty
  one, or one that is a tenant's, is refused.
- `Http::reader` and `Http::wait_live` take the tenant whose client they read with, and
  `Http::owned_read` and `Http::has_owner` the tenant or client they ask the nodes with.
