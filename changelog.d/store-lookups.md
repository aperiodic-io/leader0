- A small append costs a node less CPU: the store finds a stream and a writer log with a cheaper
  hash, still seeded by each process, and no longer looks up again a batch it has just indexed.
