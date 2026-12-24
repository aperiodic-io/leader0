- **A node does a batch's work once on the append path.** A batch is parsed, checksummed and
  hashed once, and peers are sent its own bytes rather than a copy each. Nothing a client or
  an operator sees changes.
