- A node that was down while a list of nodes came and went (`leader0-node place`, twice) no longer
  settles without the nodes of the list it missed. Before, if the second list made it the only
  node of an owned stream, the next owner could number over events acknowledged meanwhile. A list
  now carries the one before it. Nor does such a node, back on the list, tell a reader of a stream
  "nothing more" before it has settled: before, it did, without the batches acknowledged while it
  was away.
- A node on which an owner died in the middle of its takeover no longer refuses what the owner
  before it left: that one's checkpoint reaches the next owner.
