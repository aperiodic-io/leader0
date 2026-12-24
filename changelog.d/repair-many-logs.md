- A node back with an empty disk has its streams again sooner: repair asks a peer for the batches of
  many streams in one request, not one a stream. 500,000 streams of one small batch take about 35 s
  on three nodes of one machine, where they took 150 s. A peer of the version before is asked for
  each stream, as before. `leader0_peer_requests_total` counts the new requests as
  `kind="FetchLogs"`, `leader0_repair_fetch_fallbacks_total` those that a peer refused, and
  `leader0_repair_fetched_again_total` the batches repair fetched that the node held already.
