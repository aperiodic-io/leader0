- A node that ran with write caching (`flush_delay_ms` > 0) tells no reader that it has all of a
  stream after a restart until it has followed the stream's other nodes: a power loss takes batches
  it had acknowledged and not fsynced. With one of them down, a reader waits for it, and a read of
  a compacted stream's newest values is refused. An append in flight no longer counts what a peer
  confirmed before that peer restarted.
