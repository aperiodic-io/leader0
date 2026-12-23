- An event sent again at the gateway's HTTP door with its `Idempotency-Key` is counted once in what
  a tenant used, as a batch sent again at the frames door is (docs/ARCHITECTURE.md has the
  exceptions).

- Rust SDK: `Producer::stored`, how many of its acknowledged batches it stored itself, not counting
  those the nodes held before.
