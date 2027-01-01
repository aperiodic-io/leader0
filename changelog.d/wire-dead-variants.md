- Six dead `ControlResp` variants are deleted (`Admit`, `Placed`, `Voters`, `Fences`, `Lacks`,
  `PlacementSame`): no code outside `crates/wire/src/proto.rs` constructed or matched them. The
  `Kind` variants (`Replicate`, `ReplicateMany`, `HashOnly`, `ReplicateTimed`, `Import`) and the
  `Control` variants the old engine, the gateway or the cell still match wait for E7. No frame
  still sent changes on the wire.
- The error a hello that names a cell is refused with no longer says "this node is of a mesh"
  (wrong on a cell node): it says the nodes share no log across cells and that a peer must be of
  the same cell.
