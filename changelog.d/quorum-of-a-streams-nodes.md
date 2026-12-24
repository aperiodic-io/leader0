- A consumer that kept where a stream is from before its copies were raised is no longer told it is
  caught up without an acknowledged batch (every SDK), and `latest` and the Rust SDK's `end` no longer
  count a node that has not settled under a new list: they are an error until enough nodes have (the
  HTTP door's export too, a 502). Upgrade the clients as well as the nodes.

- **Breaking** for a Go, Python, TypeScript or C client that was given only some of a stream's nodes,
  or knows them by other names than they give: every node of the stream now counts in how many must
  answer before a poll is empty or `latest` answers. Too few is an error, where the client was told it
  is caught up. Give a client every node's address, each node once (one given by two addresses counts
  as two). A node that does not hold a stream no longer answers `latest` for one that does.

- A Go, Python, TypeScript or C producer given one address of a cluster, by another name than its nodes
  give, asks for two copies of a stream on two nodes or more, as any other; it asked for one. A Go or
  Rust producer that no node told where its stream is (they just restarted) asks again
  once one took a batch.
