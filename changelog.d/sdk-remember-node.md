- The Go, Python, TypeScript and C SDKs go on appending at the node that took an append in another's
  place, for 10 s, rather than wait out a node that does not answer before every append. A producer
  moves only when that leaves its batches in order, and returns once it has nothing unanswered.
