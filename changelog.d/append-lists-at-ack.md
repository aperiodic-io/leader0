- An append is acknowledged once enough of the stream's nodes hold it by the list of nodes in force
  at the acknowledgement as well as by the one it began with. One in flight as its node takes a new
  list may be answered as outcome unknown, and the client's retry goes by the new list.
- A record of the nodes' own (a consumer's position) is acknowledged by any nodes of each list in
  force while the list changes, as many as it asks for: they all hold it.
