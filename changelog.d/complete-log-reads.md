- A node that cannot read its log's index, or the summary of a stream out of RAM, answers a peer's
  repair and a consumer's read with an error, not with a short answer. A repairing node keeps its
  place, repairs the other logs, and fetches the batches once the read succeeds.
