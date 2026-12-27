- In a cluster whose nodes say which leader they follow, the TypeScript client moves a producer's
  unanswered batches off a node that stops answering, or that was cut off, to the leader another
  node names, in about 100 ms rather than its request timeout; and off one whose connection closes
  to the next node at once. Leader0's nodes follow no leader: their clients do as before, but that a
  producer that starts asks a second node where its stream is after 25 ms, and one that waits for a
  batch asks two nodes again whom they follow, at most every 10 s.
- An owner's append, or a delete, that was out as the TypeScript client was closed is told of as an
  unknown outcome, not as `ClosedError`; an `appendDeadlineMs` of more than 24 days, or `Infinity`, is
  waited for; and a producer whose `sync` calls are short goes on to the node after the last one tried.
- The TypeScript client no longer tells a batch refused, or not sent, after a node's answer that did
  not read, nor `ClosedError` for one that was out as the client was closed: it may be stored, and is
  told of as an unknown outcome.
