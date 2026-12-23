- `leader0-node suspend --prefix a/` stops the writes to every stream of a prefix (`--reads`: its
  reads too), and ends once every node has answered what it took before; `leader0-node resume`
  lifts it, and `suspend --take` goes on from a run that died (docs/ARCHITECTURE.md). Once a
  cluster has suspended a prefix, its control plane's snapshot is of format 9, which the release
  before refuses by name.
