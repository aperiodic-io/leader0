- A node that settled under a new list while more than half of a stream's earlier nodes were down and
  left out by it promises no owner's claim of the stream till half are back, or empty nodes in their
  place. For a node of the earlier list, a stream with 1 copy whose node is lost is such a one
  (docs/runbooks/replace-a-node.md, 5).
- **Breaking:** a node's record of the list an operator gave it (`streams.redb`) is of format 9, and no
  other is read: a node that a release before gave a list refuses to start, naming the format. There
  is no upgrade of such a cluster in place before 1.0.
