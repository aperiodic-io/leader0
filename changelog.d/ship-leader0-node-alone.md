- A release ships `leader0-node` alone: its tarballs no longer hold `leader0-node-single`, the old
  engine's one-node binary. A node of one is a cell of one, `leader0-node init --nodes 1`.
- The old engine's one-node Community binary is dropped, with its scenarios: "A Community node
  refuses a config that needs a cluster, before it writes anything"; "A Community node answers a
  tenant's command by saying it needs the Enterprise edition"; "A Community node's command line
  sends a cluster to leader0-node and refuses a tenant's restore"; "The Community binary keeps its
  edition in any build: its init writes one copy, and its node serves"; and the file backup's
  scenarios of `community-node.feature`, dropped with the one-node file backup.
