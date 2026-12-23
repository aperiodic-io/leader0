- A consumer that kept where a stream is from before its copies were raised is no longer told it is
  caught up without an acknowledged batch (every SDK), and `latest` and the Rust SDK's `end` no longer
  count a node that has not settled under a new list: they are an error until enough nodes have (the
  HTTP door's export too, a 502). Upgrade the clients as well as the nodes.

- **Breaking** for a Go, Python, TypeScript or C client that was given only some of a stream's nodes:
  those it was not given now count in how many must answer before a poll is empty or `latest` answers.
  Too few is an error, where the client was told it is caught up. Give a client every node's address, each node
  once (one given by two addresses counts as two).
  So do nodes it has under other names only, and a node that does not hold a stream no longer answers
  `latest` for one that does.
