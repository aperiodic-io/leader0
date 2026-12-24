- A node keeps the nodes of the streams it was last asked for, in place of working them out from
  the list of nodes at each request, which cost a hash of the stream's name for each node of it.
