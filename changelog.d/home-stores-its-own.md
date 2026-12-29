- A producer whose home node freezes leaves it for the leader once its appends have waited 50 ms
  with none stored by the home. An append another node took (a hedge's twin, or one that went on
  alone) no longer counts as stored by the home: producers that shared a frozen home, their appends
  hedged and taken elsewhere, never left it, and each append waited a hedge (a 99th percentile of
  262 ms on a loaded runner). Every SDK (Rust, Go, Python, TypeScript, C) holds to the new `late`
  runs of `clients/conformance/follow.json`.
  The home's own store is an ack of an attempt sent to the node that was the home then, the
  appends not moved since, also one after another node's ack of the same append; what other nodes
  took is forgotten when the home moves, or when an append begins after 50 ms with none waiting.
