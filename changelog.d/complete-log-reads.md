- A node that cannot read its log's index, or the summary of a stream out of RAM, answers a peer's
  repair and a consumer's read with an error, not with a short answer. A repairing node keeps its
  place and fetches the batches once the read succeeds. It repairs the other logs meanwhile, unless
  the peer cannot read which logs its own log holds (the part of an index in log order).
