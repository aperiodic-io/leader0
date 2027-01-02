- Six dead `ControlResp` variants are deleted (`Admit`, `Placed`, `Voters`, `Fences`, `Lacks`,
  `PlacementSame`): no code outside `crates/wire/src/proto.rs` constructed or matched them. No
  frame still sent changes on the wire.
- Frame kinds 13 (replicates without times, peer protocol 6) and 15 (an A/B standby's hash-only
  append, peer protocol 4) are no kinds now, refused naming the removal like 16: no sender of
  either gets past its hello. Such a frame ends its own connection, where a node answered it
  with an error on its req_id; the `hash_only` label of `leader0_requests_total` is gone. The
  other kinds and `Control` variants the old engine, the gateway or the cell still match go
  with the old engine.
- The error a hello that names a cell is refused with no longer says "this node is of a mesh"
  (wrong on a cell node): it says the nodes share no log across cells and that a peer must be of
  the same cell.
