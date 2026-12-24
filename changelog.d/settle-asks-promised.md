- After a change of the list of nodes, a node asks the stream's earlier nodes for the owner's log of
  every owned stream it promised, not only of those it holds events of. So it settles once half of
  those nodes or more answered for such a stream too (docs/runbooks/replace-a-node.md, 6).
