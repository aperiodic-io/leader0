- A cluster's nodes may be laid out in placement groups (`leader0-node place --groups-of [N]`, or a
  `group` for each node of the list): a stream is then on nodes of one group, so a node added
  or lost moves streams of its group alone (docs/runbooks/placement-groups.md). Off unless a list
  names groups.
