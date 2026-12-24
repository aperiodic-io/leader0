- A node whose log holds as many segments as its manifest has room for (1,336: 1.3 TiB of 1 GiB
  segments, with no `retention_bytes` or one above that) starts again, one that a release before
  left unable to start included. The write gate now guards that room too: past 1,300 segments a node
  refuses new writes with the answer a client retries ("the log is full" in its log,
  `leader0_write_gate_closed{resource="log"}`), serves what it holds, and takes them again once
  retention has dropped segments (docs/MEMORY.md, "A full manifest"). `leader0_segments` counts them:
  segments sealed early are short, so a log can fill with fewer bytes. Before you upgrade, lower a
  `retention_bytes` of more than about 1,298 times `segment_size`: the gate closes before such a cap drops
  anything, and the node warns of it at its start. The gate now also refuses an owned stream's
  appends and forks, which passed it whatever was short.
