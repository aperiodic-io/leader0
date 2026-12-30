- A node's config holds what the cell serves and nothing else. A setting that was dropped
  (`copy_ratio`, `compacted_stream_bytes_max`, a class's `compacted`), one a cell has not built yet
  (`flush_delay_ms`, `delete_within_ms`, `node_key`, a class's `copies` or `tier`, …), one of the
  releases before's mesh (`repair_interval_ms`, `control`, `control_voters`, …) and an unknown
  field are each refused at the start, by name, with which it is. Before, some of them were read
  and ignored. `leader0-node init` writes only the settings it sets.
- `leader0-node backup` says the one-node file backup is dropped: the archive to an object store,
  a `file:///dir` included, and `leader0-node restore` cover it.
