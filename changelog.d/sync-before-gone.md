- With write caching (`flush_delay_ms`), a node told how far a copy of an owned stream is held, by a
  node that leaves the stream, as it settles under a new list of nodes or by its owner, syncs the
  batches the copy counts before it records that it holds them. A power cut then leaves it saying
  it holds only what it does.
