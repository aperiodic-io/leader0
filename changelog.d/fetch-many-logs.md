- Repair fetches many writer logs with one request, and commits what an answer brings together, so
  a node that lost its disk gets a large number of small streams back sooner.
  `leader0_peer_requests_total` counts these requests under `kind="FetchLogs"`, which was
  `FetchLog`. Stop every node to upgrade: one of the release before and one of this one do not
  repair from each other.
