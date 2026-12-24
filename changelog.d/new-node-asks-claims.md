- A node that a list of nodes adds to a stream no longer acknowledges a plain writer's batch beside
  an owner that has the stream and wrote nothing to it yet. Until the node has settled under the
  list, it answers a stream's plain appends as outcome unknown till one of the stream's earlier
  nodes said that no owner has it (docs/runbooks/owned-streams.md).
