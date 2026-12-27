- The Python client's producer raises a refusal from its next `flush` or `sync` where the `sync` that met
  it was cancelled while it looked for the next epoch; that next `sync` returned as if all were stored.
