- In a cluster whose nodes say which leader they follow, the Go client moves a producer's
  unanswered appends off a node that stops answering, or that was cut off, to the leader another
  node names, in about 100 ms rather than its request timeout; and off one whose connection closes
  to the next node at once. Leader0's nodes follow no leader: their clients do as before, but that a
  producer that starts asks a second node where its stream is after 25 ms, and one whose append
  waits asks the nodes again whom they follow, at most every 10 s.
- The Go client tells an append whose ack was damaged, and that a node then refused, as of an outcome
  unknown, not as refused: the first node may have stored it.
