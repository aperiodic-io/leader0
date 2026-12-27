- A Rust client that does not hedge sends an append on at once when the leader it moved to answers
  with no outcome, though a silent node was sent it too: it waited out the request timeout.
