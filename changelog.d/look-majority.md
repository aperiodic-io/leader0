- A node that starts waits until more than half of its list's nodes, itself among them, have said
  which list they go by, before it acknowledges an append, says where a stream is or tells a reader
  there is nothing more. One other node was enough. Nothing changes for a node on a list of
  two or three nodes; of four or five, two others have to be up. A node its list leaves out does not
  count itself.
