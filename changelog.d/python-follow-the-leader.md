- In a cluster whose nodes say which leader they follow, the Python client moves a producer's
  unanswered batches off a node that stops answering, or that was cut off, to the leader another
  node names, in about 100 ms rather than its request timeout; and off one whose connection closes
  to the next node at once. Leader0's nodes follow no leader: their clients do as before, but that a
  producer that starts asks a second node where its stream is after 25 ms, and one that waits for a
  batch asks two nodes again whom they follow, at most every 10 s.
- The Python client no longer tells a batch refused after a wait for it was cancelled, or refused or not
  sent after a node's answer that did not read: it may be stored, and is told of as an unknown outcome.
- A producer of the Python client whose `sync` is given up on sooner than the request timeout, time after
  time, leaves a node that does not answer too; and one closed and used again starts at the node it had.
- An append, a delete or an owner's append of the Python client that a node was sent before the client
  was closed is told of as an unknown outcome, not as closed; and an answer that came while the
  process did no work is read before its request is taken for timed out.
