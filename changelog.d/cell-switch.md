- **Breaking:** `leader0-node` runs a cell: one node or three keeping one replicated log. A cluster of
  more nodes, `copies` of a stream or class, and the settings of the engine before are refused by
  name. Writes pause while a new leader is elected, and need two of three nodes. Every stream has an
  age limit.
- **Breaking:** a data directory of 0.10 or before is refused by name and not changed; a node of
  0.10 refuses a new directory, and the two refuse each other as peers. Stop the whole cluster to
  upgrade. See `docs/proposals/cell.md` for what is not built yet, `copy` into a new cluster among it.
- **Breaking:** a batch is at most half a segment (`segment_size`), 9 MiB at the most. A cell has no
  compacted streams yet: the config that asks for one is refused.
- A node that started, and then loses a peer before it has that peer's word, waits for it 10 s before
  it goes on with the other: two nodes down one right after the other stop writes that long.
