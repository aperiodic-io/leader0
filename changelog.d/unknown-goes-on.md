- A Rust client that does not hedge sends an append on at once when the leader it moved to answers
  with no outcome, though a silent node was sent it too: it waited out the request timeout.
- Nodes that name each other as the leader, in an election, no longer make a Rust client send a
  producer's waiting appends to and fro as fast as they answer.
