- A node that settled under a new list while more than half of a stream's earlier nodes were down and
  left out by it promises no owner's claim of the stream till half are back with their data,
  or all are, empty nodes in the place of lost ones included. Nodes that lost their disks count with
  those that are down, and each node takes the record from the others as it settles. A stream with 1 copy whose node is lost is such a one (docs/runbooks/replace-a-node.md, 5).
- **Breaking:** a node's record of the list an operator gave it (`streams.redb`) is of format 10, and no
  other is read: a node that a release before gave a list refuses to start, naming the format. There
  is no upgrade of such a cluster in place before 1.0.
