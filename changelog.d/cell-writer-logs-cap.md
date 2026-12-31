- The cell serves `max_writer_logs_per_stream`: past it a new writer's append to a stream is
  refused before anything is stored, and the node's log says why. The writers the stream holds
  go on, and their retries are acknowledged, across a restart and a leader change. The cap is
  at most the table's `LOGS_MAX` (10,000; 1,000 in tests). Before, the cell refused the setting
  as not built.
