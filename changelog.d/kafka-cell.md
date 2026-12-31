- The Kafka listener (`leader0-kafka`) runs against the cell (`leader0-node`) as well as the
  one-node binary. A batch larger than the node's segments take is answered `MESSAGE_TOO_LARGE`,
  not `REQUEST_TIMED_OUT`, which a client retries; batches that are too large only together are
  appended one at a time.
