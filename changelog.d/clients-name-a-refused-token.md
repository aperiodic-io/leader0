- A client whose token a node does not take now says so: the error of an append (or a producer's
  sync) names the refused hello ("a token the node does not take closes the connection") instead
  of the last attempt's timeout or "marked down". A producer's sync with such a token is
  StillInFlight at its deadline (the batch is kept and sent again), as before.
