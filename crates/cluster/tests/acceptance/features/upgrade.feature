@upgrade
Feature: A cluster is upgraded and rolled back node by node, with clients writing and reading
  An operator replaces the node binary on one machine at a time. Nodes of the previous
  release and of this one then serve one cluster together, for as long as the rollout takes,
  and a release that misbehaves is taken back the same way. Nothing a client was told is
  stored may be lost, served twice or held back on the way there or on the way back. A release
  is taken back across the formats the previous one reads. Where a node has written one it does
  not read (with write caching, MANIFEST 3, which v0.9.0 does not know), that release refuses
  the node's data, loudly, and changes none of it.
  (The previous release is the newest `vX.Y.Z` tag before the commit under test, which
  `scripts/previous-node.sh` builds. A release that writes a new format by default fails the
  rollback steps below: that is the moment to decide it, and to say so here.)

  @cluster
  Scenario: A node of this release serves beside nodes of the previous one, and is rolled back
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 3 copies
    And node 1 is restarted on this release
    And the writer appends 40 more batches
    Then a cursor reads every batch of stream "s" from every node
    When node 1 is restarted on the previous release
    Then a cursor reads every batch of stream "s" from every node
    When the writer appends 40 more batches
    And node 1 is restarted on this release
    Then a cursor reads every batch of stream "s" from every node

  # A batch's identity is (stream, writer, epoch, first sequence) on either release: a
  # producer's retry of a batch it sent before the rollout is a duplicate after it, and after a
  # rollback, and a reader group's saved position is where the group left it.
  @cluster
  Scenario: A retried batch stays a duplicate and a saved position holds, through an upgrade and a rollback
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 3 copies
    And reader group "ui" commits a position in the writer's stream at batch 25 through node 0
    And node 1 is restarted on this release
    Then a retry of batch 10 of stream "s" is acknowledged by node 1
    And reader group "ui"'s position in the writer's stream on node 1 is at batch 25
    And a reader resuming from reader group "ui"'s position reads batches 25 to 39 of the writer's stream from node 1
    When the writer appends 20 more batches
    And reader group "ui" commits a position in the writer's stream at batch 50 through node 1
    And node 1 is restarted on the previous release
    Then a retry of batch 45 of stream "s" is acknowledged by node 1
    And reader group "ui"'s position in the writer's stream on node 1 is at batch 50
    When node 1 is restarted on this release
    Then a retry of batch 45 of stream "s" is acknowledged by node 1
    And a retry of batch 45 of stream "s" with other bytes is refused by node 1
    And reader group "ui"'s position in the writer's stream on node 1 is at batch 50
    And a reader resuming from reader group "ui"'s position reads batches 50 to 59 of the writer's stream from node 1
    And a cursor reads every batch of stream "s" from every node

  # A stream's summary is written as the oldest version that says it all: a writer that
  # stopped, its newest batch older than the segment it ends in, needs nothing newer.
  @cluster
  Scenario: A stream one of whose two writers stopped is read after a rollback of a node
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When node 1 is restarted on this release
    And a writer appends 40 batches of 1000 bytes with 3 copies
    And a writer appends 1200 batches of 1000 bytes with 3 copies
    And retention has run on node 1
    And node 1 is restarted on the previous release
    Then every writer's acknowledged batches are read once each from every node

  # MANIFEST 3 records that a node's log was written with write caching, which the previous
  # release does not know: it must not open such a log as one it wrote itself.
  # (From v0.9.0 whatever the newest tag is: a later release reads MANIFEST 3 and starts.)
  @cluster
  Scenario: A rollback of a node that wrote with write caching is refused, and loses nothing
    Given nodes of release v0.9.0
    And nodes that acknowledge a write up to 50 ms before its fsync
    And a 3-node cluster with 1 MiB segments
    When node 1 is restarted on this release
    And a writer appends 1200 batches of 1000 bytes with 3 copies
    And node 1 is restarted on the previous release, which refuses its log loudly and changes nothing, and then on this release
    And the writer appends 40 more batches
    Then a cursor reads every batch of stream "s" from every node

  # Repair asks a peer for its inventory in the binary format, which both releases speak.
  # Each repairs from the other: a node of either release that was down catches up from the
  # rest.
  @cluster
  Scenario: A node of this release and nodes of the previous one repair each other
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When node 1 is restarted on this release
    And node 1 is stopped
    And a writer appends 40 batches of 1000 bytes with 2 copies
    And node 1 is started
    And node 2 is stopped
    And the writer appends 40 more batches
    And node 2 is started
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes

  @nightly
  @cluster
  Scenario: Every node is rolled to this release under writes and reads, and one is rolled back
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When each node in turn is restarted on this release while a writer appends with 2 copies
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
    When node 2 is restarted on the previous release
    And the writer appends 40 more batches
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node

  # A feed's request is a stream and a cursor on either release: a reader (a client, a gateway,
  # a node carrying the feed) upgraded before the stream's nodes is still taken by them.
  @cluster
  Scenario: A tail is read through nodes of either release while the cluster rolls
    Given nodes of the previous release
    And a 4-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And the node that does not store stream "acme/session-1" is restarted on this release
    And a reader tails stream "acme/session-1" from its start through a node of the previous release
    Then the reader has received the writer's first 10 batches, each once and in order
    And a feed of stream "acme/session-1" opened on a node that does not store it carries every batch, and the next one appended

  # an earlier change's review: an SDK of this release asks a read for the nodes' times, and a node of the
  # previous release that does not store the stream passes the request to the stream's holder
  # as it came, and the holder's answer back, with the times.
  @cluster
  Scenario: A read that asks for the nodes' times is answered through a node of the previous release that does not store its stream
    Given nodes of the previous release
    And a 4-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And the nodes that store stream "acme/session-1" are restarted on this release
    Then a read of stream "acme/session-1" that asks for the nodes' times, sent to a node of the previous release that does not store it, is answered with every batch, twice

  # A compacted stream's newest values are kept beside its log (streams.redb): each release
  # answers the same from what the other left, a value written after the upgrade included. (A
  # release before streams.redb 12 kept them in compact/<hex>.snap; no release still does, and
  # carrying those files in is `node::props_snapshot`'s `carry`.)
  @cluster
  Scenario: A compacted stream's newest values are read back through an upgrade, a restart and a rollback
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments, where stream "state" is compacted
    When a writer puts 0 = 10, 1 = 11, 0 = 12 to stream "state", a batch each
    And retention has run on every node
    And a writer puts 2 = 20 to stream "state", a batch each
    And node 0 is restarted on this release
    And node 1 is restarted on this release
    And node 2 is restarted on this release
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    Then node 0 answers the newest values of stream "state" as 0 = 12, 1 = 11, 2 = 20
    And node 1 answers the newest values of stream "state" as 0 = 12, 1 = 11, 2 = 20
    And node 2 answers the newest values of stream "state" as 0 = 12, 1 = 11, 2 = 20
    When a writer puts 0 = 13 to stream "state", a batch each
    And retention has run on every node
    And node 0 is restarted on the previous release
    Then node 0 answers the newest values of stream "state" as 0 = 13, 1 = 11, 2 = 20

  # The list a node adopted (crates/models/src/mesh_b.rs, the reader across a move): a node of
  # this release reads the previous release's record of it (placement format 4), and a node
  # restarted with what it held answers no read with nothing more till it heard its peers. Reads
  # stay whole through the upgrade, and the node is caught up again soon.
  @cluster
  Scenario: A node upgraded in a cluster that adopted a list reads whole, and is caught up again within seconds
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And a writer appends 30 batches of 1000 bytes to stream "session-1" with 2 copies
    And node 1 is restarted on this release
    Then node 1 says it has heard its peers since it started, within 10 seconds
    And a consumer of stream "session-1" reading while the cluster settles is caught up only once it delivered every acknowledged batch
    And a cursor reads every batch of stream "session-1" from every node
    And every node's metrics say it goes by list 1 and hands off no stream

  # Peer protocol 12: an ack names the nodes that hold a batch by id, not as a 32-bit mask. A
  # node answers a client, and a peer, in the layout its hello reads, so either may be upgraded
  # first; each append here crosses to nodes of both releases and back.
  @cluster
  Scenario: Clients and nodes of either release read each other's acknowledgements
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When node 1 is restarted on this release
    Then a client of the previous release appending with 3 copies is told nodes 0, 1 and 2 hold each batch, by every node
    And a client of this release appending with 3 copies is told nodes 0, 1 and 2 hold each batch, by every node
