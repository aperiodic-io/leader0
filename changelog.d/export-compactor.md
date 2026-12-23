- A Delta export's small files can be merged by a process beside the nodes,
  `leader0-export-compactor` (a prototype, built from source: docs/EXPORT-FORMATS.md), with the
  nodes' `export.compact_files` at 0. For it, a node commits a deleted stream's floor to the table
  as a `txn`, and each file says its rows' oldest epoch (`minEpoch`).
