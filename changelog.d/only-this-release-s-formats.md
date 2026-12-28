- **Breaking: a node reads only this release's formats and speaks only peer protocol 19.**
  Existing data directories and clusters of an earlier release do not open: a node refuses, by
  name and before it writes anything, a log segment of format 1 or 2, a `MANIFEST` of format 1,
  a streams database (`streams.redb`) of a version before 12, an owned stream's copy of a
  version before 4, an archive pack of version 2, and the files a release before kept beside
  the database (`owned.redb`, `placement.json`, `compact/`, `floors`), each saying "start on an
  empty data directory". A node, a gateway and every SDK refuse a peer of protocol 18 or before
  at its hello, and nothing is answered in a layout of before (acks with a bit for each node
  below 32, a read's batches without their times). There is no rolling upgrade or rollback
  before v1.0: stop the cluster, start every node of this release on an empty data directory
  and an empty object-store prefix, and move every SDK with it.
