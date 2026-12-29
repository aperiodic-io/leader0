- `leader0-node copy` copies a prefix's streams into a cell, from a cluster of releases up to 0.10
  or from another cell: the same batches, with their accept times, where each log begins, the
  deletes, owned streams' copies and readers' positions. Run it while the prefix is written, then
  with its writes suspended, as before.
