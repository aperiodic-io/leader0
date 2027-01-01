- The refusal of a hello that names a cell says what the operator does — run both sides on the
  same engine — where it said "this node is of a mesh", which was wrong on a cell node.
- Six `ControlResp` variants no node or gateway ever sends or reads are deleted: `Admit`,
  `Placed`, `Voters`, `Lacks`, `Fences` and `PlacementSame`. The `Control` requests they answered
  and the frame kinds of the mesh stay: the old engine still matches them, and they go with it
  (step E7).
