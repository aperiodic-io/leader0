- A node closes a connection to a peer that no request has used for `peer_idle_ms` (a config field,
  60,000 by default; 0 keeps them open), and `leader0_peer_links` counts the open ones.
  `leader0_peer_up` stays 1 for a peer whose connection was closed so. The batches a node queues for
  its peers are within one budget for all of them (`inflight_bytes`, 128 MiB at least), where each
  peer had 64 MiB of its own; live feeds relayed to a peer are not counted in it. The memory plan the
  start logs names it.
