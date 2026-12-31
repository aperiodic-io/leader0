- The Rust SDK's `testkit` (feature `testkit`) starts the `leader0-node` binary built from this
  tree as processes on loopback, not containers of a pinned published image. The binary is
  `LEADER0_NODE_BIN`, else `leader0-node` beside the test's executable. The config it writes is
  one a current cell accepts: it sets `retention_ms` (the cell refuses a stream with no age
  limit) and none of the settings the cell refuses by name (the mesh's, the dropped, the
  not-built). The Community edition's one-node refusal (`OneNodeOnly`) is gone: a cell is of one
  to three nodes. CI runs the suite (`clients-rust` job). Issue #409.
