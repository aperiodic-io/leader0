- The Rust client no longer holds an append, and those behind it, for its whole request timeout
  when the node they go to takes a connection and says nothing (a node frozen, or killed, started
  again and not ready): they go to the next node within 50 ms.
