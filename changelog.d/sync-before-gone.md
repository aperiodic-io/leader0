- With write caching (`flush_delay_ms`), a node handed a copy of an owned stream, by a node that
  leaves the stream or as it settles under a new list of nodes, syncs the batches the copy counts
  before it records that it holds them. A power cut then leaves it saying it holds only what it does.
