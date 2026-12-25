- Rust SDK: asking where a stream is, before a producer's first append, no longer waits out a
  frozen node: the next node is asked after the append's hedge delay, not after 500 ms.
