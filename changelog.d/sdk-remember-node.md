- The Go, Python, TypeScript and C SDKs go on appending at the node that took an append in another's
  place, for 10 s, rather than wait out a node that does not answer before every append. A producer
  holds back only after a batch of its own did not settle (a Go producer then moves at once, so a later
  batch may be logged before those being retried), and returns once it has nothing unanswered.
