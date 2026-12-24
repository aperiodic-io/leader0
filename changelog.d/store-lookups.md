- A small append costs a node less CPU: the store finds a stream by a cheaper hash of its name,
  still seeded by each process, and a writer log by a cheaper hash of its index, and no longer
  looks up again a batch it has just indexed.
