- With the new `place_through_log` set on every node of a cluster that keeps the control plane,
  `leader0-node place` gives the list of nodes through the control plane's log: of two lists given one
  version one is refused everywhere, a node that was down has the list from the log when it is back, and
  `place` may be run with `replace_after_ms` set. It then takes a majority of the voters up. Off (the
  default), `place` hands the list to each node, as before; of two lists of one version it counts the nodes
  settled under the one the cluster ends on.
- The control plane's log says which list each list of nodes was made from. A state that holds one is
  snapshot format 11, which a release before refuses.
