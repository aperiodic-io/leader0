- A node may say which leader it follows, and in which term (`follows` in the answer to
  `Control::Nodes`, peer protocol 19; a peer of 18 is still taken). The Rust client moves its
  unanswered appends off a node that stops answering, or that was cut off, to the leader another
  node names, without waiting for its request timeout. Leader0's nodes follow no leader and leave
  the field out: their clients do as before.
