- The gateway's frames door no longer hedges an append where the nodes name a leader (a cell): the
  second copy was passed on to the leader and logged again, doubling what a leader slow to answer
  stored. An append still moves off a silent node to the leader that the others name. Where no
  node names a leader, it is hedged as before.
