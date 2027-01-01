- An append that waits in the leader's queue past its client's timeout (seven eighths of
  `rpc_timeout_ms`, the rest for clocks that differ) is no longer put in the log: its client was told
  that the outcome is unknown, and sends it again. A cell whose disk is slow for its load no longer
  fills its log with copies of batches it already answered. An append in a group whose oldest
  delete, command or append is late goes with it, and its client is told that the outcome is unknown.
  This holds for an append sent to a follower too. A node's `rpc_timeout_ms` of 0 is refused: the
  cell would take no append.
