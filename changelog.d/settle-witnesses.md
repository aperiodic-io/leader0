- An owned stream's nodes settle under a new list by the word of nodes that held the stream: a node that
  joined, or was started again on an empty disk, is not counted for the nodes of a list before it came.
  A node that starts takes no owner's request before it has heard which list its peers go by. A settle
  no longer waits for nodes that only a joining node's config names.
- **Breaking: peer protocol 20.** Nodes, gateways and SDKs refuse an earlier one by name when the
  connection opens: stop every node to upgrade, and move every SDK with them.
- Give a cluster whose streams have owners its list once (`leader0-node place`) before a disk of it is
  replaced (`docs/runbooks/replace-a-node.md`, 4).
