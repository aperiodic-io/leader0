- The cell serves `max_writer_logs_per_stream`: past it a new writer's append to a stream is
  refused before anything is stored, and the node's log says why. The writers the stream holds
  go on, and their retries are acknowledged, across a restart and a leader change. The leader's
  setting is the cell's, said through its log, so nodes whose configs differ store the same. A
  stream has at most 10,000 writer logs whatever the setting. Nodes with this change and nodes
  without it do not speak to each other: update a cell's nodes together. A node with it
  reads the snapshots of one without it; a node without it refuses, by name, a data directory with a
  snapshot written since.
