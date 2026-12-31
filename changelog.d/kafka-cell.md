- The Kafka listener (`leader0-kafka`) runs against the cell (`leader0-node`) as well as the old
  engine: `cargo test -p leader0-kafka` passes with `LEADER0_NODE_BIN` naming either. The door
  answers the cell's refusal of an oversized batch as `MESSAGE_TOO_LARGE`, an honest refusal, not
  `REQUEST_TIMED_OUT`, which a client would retry. A `@cluster` scenario of `kafka-listener.feature`
  runs on a three-node cell: it kills a node during a produce and reads back every acknowledged
  record.
