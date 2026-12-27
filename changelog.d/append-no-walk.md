- The Rust client's cost of an append no longer grows with the appends that wait: a producer some
  thousands behind stayed behind, its client busy and the nodes idle.
