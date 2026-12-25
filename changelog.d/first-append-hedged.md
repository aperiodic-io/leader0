- Rust SDK: a producer's first append is no longer held up by a frozen node. Asking where a
  stream is, and dialling its first node, are hedged as appends are: they waited 500 ms and 1.5 s.
