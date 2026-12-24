- A delete, and a list of streams, wait about one timeout however many nodes do not answer, and a
  third of one for nodes that take no connection. The node that takes the request asks all the
  others at once. A list asked while the list of nodes changes asks them once for each list it
  hears of, and may wait that long each time.

- A delete made while its stream moves between nodes is refused until all but one of the stream's
  nodes answer (its one node, if it has one), counted before the move and after it. A node counts
  once it has told both its writers and its owner.

- A delete made while its stream moves between nodes returns once the nodes the stream is leaving
  have applied it too, if they answered: they serve its readers until the move is done.
