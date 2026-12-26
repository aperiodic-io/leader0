- A node may say which leader it follows, and its term (`follows` in the answer to
  `Control::Nodes`: absent, a null leader, or a leader's id). Peer protocol 19; a peer of 18 is
  still taken. Leader0's nodes follow no leader and leave the field out, so nothing changes for
  their clients.
