@mesh
Feature: The mesh replicates every acknowledged batch and keeps serving through node faults
  Any node accepts any append and acknowledges once the requested number of failure domains
  hold a durable copy. A node that is down neither stops the others nor loses what it missed:
  repair copies it back when it returns. Subscribers see every acknowledged batch, per writer
  in sequence order.

  # Placement rule config_agree (crates/models/src/mesh_b.rs): a node on its config's list (a
  # cluster never given one by `place`) that once heard a majority of that list go by it is no
  # joiner, and answers as before with a node down (an earlier change's review).
  @cluster
  Scenario: A two-node cluster that was never given a list serves a reader caught up with one node down
    Given a 2-node cluster with 4 MiB segments
    When a writer appends 2 batches of 2000 bytes to stream "s" with 2 copies
    And the cluster has settled
    And node 1 is stopped
    And repair runs on node 0 with node 1 down
    Then an SDK reader of stream "s" that asks node 0 first reads both of its events

  # A batch acknowledged on 2 copies is on 2 of the 3 nodes, and a reader is caught up only when
  # enough of the stream's nodes said they have nothing more that one of them holds every
  # acknowledged batch (any 2 of 3, as the stream's end is counted). One node that was down when
  # it was written, alone, cannot say: the reader is told, not handed an end with an
  # acknowledged batch before it (a fork took that empty answer for a stream with nothing on it).
  @cluster
  Scenario: A reader with only a node that missed a batch is told too few nodes answered, and reads it once another does
    Given a 3-node cluster with 4 MiB segments
    When node 0 is stopped
    And a writer appends 2 batches of 2000 bytes to stream "s" with 2 copies
    And the operator sets "repair_interval_ms" to 3600000 in node 0's config
    And node 0 is started
    And node 0 says it has heard its peers since it started, within 10 seconds
    And node 1 is killed
    And node 2 is killed
    Then an SDK reader of stream "s" that asks node 0 first is told too few of the stream's nodes answered
    When node 1 is started
    Then an SDK reader of stream "s" that asks node 0 first reads both of its events

  # (ListChange rule look_names, crates/models/src/lists.rs, MC_lists_raised_unlooked)
  @cluster
  Scenario: A reader with only a node that heard no peer since it started waits, and reads the stream once it does
    Given a 3-node cluster with 4 MiB segments
    When a writer appends 2 batches of 2000 bytes to stream "s" with 2 copies
    And node 1 is stopped
    And node 2 is stopped
    And node 0 is stopped
    And node 0 is started
    Then an SDK reader of stream "s" that asks node 0 first is told no node says where the stream is
    When node 1 is started
    And node 0 says it has heard its peers since it started, within 10 seconds
    Then an SDK reader of stream "s" that asks node 0 first reads both of its events

  # (GroupMove rule look_half, crates/models/src/groups.rs, MC_move_look_one)
  @cluster
  Scenario: Two nodes of five that start together say nothing by each other's word, and do once a third is back
    Given a 5-node cluster with 4 MiB segments
    When a writer appends 2 batches of 2000 bytes to stream "s" with 2 copies
    And nodes 0, 1, 2, 3 and 4 are killed
    And nodes 0 and 1 are started
    Then an SDK reader of stream "s" that asks node 0 first is told no node says where the stream is
    When nodes 2, 3 and 4 are started
    And node 0 says it has heard its peers since it started, within 10 seconds
    Then an SDK reader of stream "s" that asks node 0 first reads both of its events

  # A put is acknowledged on 2 copies too, and a node that missed it answers the newest values
  # without it: the SDK merges as many of the stream's nodes as meet every 2, each key's newest
  # by its order (crates/models/src/latest.rs). It asked one node, the stream's preferred, and
  # missed an acknowledged put (CI run 47244843651). Each node in turn is the one that missed it.
  @cluster
  Scenario Outline: The newest values hold a put that node <node> missed
    Given a 3-node cluster with 4 MiB segments, where stream "state" is compacted
    When the SDK puts key 0 = 10 to stream "state"
    And node <node> is stopped
    And the SDK puts key 1 = 11 to stream "state"
    And the operator sets "repair_interval_ms" to 3600000 in node <node>'s config
    And node <node> is started
    Then the SDK reads the newest values of stream "state" as 0 = 10, 1 = 11

    Examples:
      | node |
      | 0    |
      | 1    |
      | 2    |

  # A node down through a delete still holds the deleted values when it is back: the SDK drops
  # what is below the highest floor its nodes answer (crates/models/src/latest.rs, `floors`).
  @cluster
  Scenario Outline: A value deleted while node <node> was down does not come back
    Given a 3-node cluster with 4 MiB segments, where stream "state" is compacted
    When the SDK puts key 0 = 10 to stream "state"
    And node <node> is stopped
    And stream "state" is deleted through node <other>
    And the operator sets "repair_interval_ms" to 3600000 in node <node>'s config
    And node <node> is started
    Then the SDK reads the newest values of stream "state" as nothing

    Examples:
      | node | other |
      | 0    | 1     |
      | 1    | 2     |
      | 2    | 0     |

  # A node whose compacted stream's snapshot is damaged (a disk that acknowledged an fsync it did
  # not keep, a torn file) refuses to start: once retention has dropped segments, the snapshot is
  # its only copy of those values. The runbook (the design notes): move its data
  # directory aside, start it empty, and repair refills it from its peers.
  @cluster
  Scenario: A node that refuses a damaged compacted snapshot is recovered from its peers, as the runbook says
    Given a 3-node cluster with 4 MiB segments, where stream "state" is compacted
    When the SDK puts key 0 = 10 to stream "state"
    And the SDK puts key 1 = 11 to stream "state"
    And the SDK puts key 0 = 12 to stream "state"
    And retention has run on node 0
    And node 0 is stopped
    And node 0's snapshot of stream "state" is damaged
    Then node 0 refuses to start, saying "compacted-stream snapshot is damaged"
    When node 0's data directory is moved aside
    And node 0 is started
    And repair has run on every node
    Then node 0 answers the newest values of stream "state" as 0 = 12, 1 = 11

  @cluster
  Scenario: Durable-2 appends continue while a node crashes, and the node catches up
    Given a 3-node cluster with 4 MiB segments
    When a writer appends 2000 batches of 1000 bytes with 2 copies while node 1 is killed 2 times
    Then every acknowledged batch is held by at least 2 nodes
    When repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves

  # A copy past `copies` completes in the background (docs/ARCHITECTURE.md): a node killed
  # before it lands lacks that batch until repair, and owes only what it confirmed durable.
  @cluster
  Scenario: A node killed before the copies past an ack reach it serves every batch it confirmed, and repair brings the rest
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 50 batches of 1000 bytes with 2 copies
    And node 1 is frozen
    And the writer appends 50 more batches
    And node 1 is killed and restarted
    Then node 1 serves every acknowledged batch it confirmed durable
    When repair has run on every node
    Then every acknowledged batch is readable from node 1
    And the clients' history checks out against what every node serves

  # Replicates waiting for a peer go to it in one frame, and its answer carries each batch's
  # ack (`ReplicateMany`): a node killed with a frame half stored, or its answer unsent, loses no
  # batch a writer was told is stored, and what it missed is repaired.
  @cluster
  Scenario: Replicates sent to a peer together lose no acknowledged batch when the peer is killed mid-frame
    Given a 3-node cluster with 4 MiB segments
    When 32 writers each append 60 batches of 1000 bytes with 2 copies while node 1 is killed 3 times
    Then every acknowledged batch is held by at least 2 nodes
    And the metrics of node 0 say its peers sent it several replicates a frame
    When repair has run on every node
    Then every acknowledged batch is held by all 3 nodes

  # Appends waiting for a node go to it in one frame, and its answer carries each append's ack
  # (`AppendMany`): a node killed with a frame half served, or its answer unsent, loses no append
  # a writer was told is stored, and an append sent again (alone, in another frame, or to the next
  # node) is stored once.
  @cluster
  Scenario: Appends sent to a node together lose no acknowledged batch when the node is killed mid-frame
    Given a 3-node cluster with 4 MiB segments
    When 48 writers each append 40 batches of 1000 bytes with 2 copies while node 1 is killed 3 times
    Then every acknowledged batch is held by at least 2 nodes
    And the metrics of node 0 say its clients sent it several appends a frame
    When repair has run on every node
    Then every writer's acknowledged batches are read once each from every node

  # A feed handler sends each message as it comes, one a batch: the producer keeps many batches in
  # flight (a writer log's throughput is its window over the round trip; 8 held the market-data
  # benchmark's unbatched profile to 41.6 s p99), and a reader still gets every event once, in
  # order, with a node killed while they are in flight.
  @cluster
  Scenario: A producer of one event a batch keeps many in flight, and a reader gets every event once and in order across a node killed
    Given a 3-node cluster with 4 MiB segments
    When the SDK sends 20000 events to stream "md/quotes", one a batch, and node 1 is killed once 5000 are sent
    Then the producer had more than 8 batches in flight at once
    And an SDK reader of stream "md/quotes" reads its 20000 events once each, in order

  # What the clients were told, and what every node then serves and lists: a batch whose
  # append was never answered is on every node or on none, and a deleted stream is on none,
  # the node that was down for both included.
  @cluster
  Scenario: Unanswered appends and a delete while a node is down leave every node serving and listing the same
    Given a 3-node cluster with 4 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "kept" with 2 copies
    And a writer appends 20 batches of 1000 bytes to stream "gone" with 2 copies
    And node 2 is killed
    And 5 writers each send stream "kept" a batch with 3 copies that is not acknowledged
    And stream "gone" is deleted through node 0
    And the killed node is started
    And repair has run on every node
    Then the clients' history checks out against what every node serves

  # A reply lost to a peer frozen past the RPC timeout: the sender counts the batch
  # under-replicated until it learns the peer holds it, from a reply to the batch sent again
  # at its repair (a duplicate's) or from the peer's inventory, and the count goes back to 0.
  @cluster
  Scenario: A batch whose peer's reply was lost stops counting as under-replicated
    Given a 3-node cluster with 4 MiB segments
    When a writer appends 1 batches of 1000 bytes to stream "warm" with 3 copies
    And node 2 is frozen
    And a writer appends 1 batches of 1000 bytes to stream "lost-reply" with 2 copies
    And 3 seconds pass
    And the frozen nodes run again
    Then within 10 seconds no node's metrics count an under-replicated batch
    And every acknowledged batch is held by all 3 nodes

  # an earlier change: a client that tries a frozen node first for each batch (the gateway, a
  # producer pinned to a node) waited a timeout per append queued before it to dial that node.
  @cluster
  Scenario: Appends from many producers keep being acknowledged within the failover timeout while the node they try first is frozen
    Given a 3-node cluster with 4 MiB segments
    When node 0 is frozen
    And 8 producers append batches of 1000 bytes with 2 copies for 6 seconds, each trying node 0 first
    Then 99 of every 100 of their appends were acknowledged within 250 milliseconds
    And every one of their appends was acknowledged before the client's timeout
    And no producer waited over a third of the client's timeout more than once
    When the frozen nodes run again
    And repair has run on every node
    Then the clients' history checks out against what every node serves

  # The appends in flight to a node when it freezes (and to one cut off) are sent to the next
  # node once the client's hedge delay passes (MeshClient::hedge_after: 25 ms, or four of the
  # node's round trips), not after its 1.5 s timeout each.
  @cluster
  Scenario: Appends in flight to the node they tried first are acknowledged by another within a hedge delay when it freezes
    Given a 3-node cluster with 4 MiB segments
    When 8 producers append batches of 1000 bytes with 2 copies for 6 seconds, each trying node 0 first, and it is frozen 2 seconds in
    Then 99 of every 100 of their appends were acknowledged within 250 milliseconds
    And every one of their appends was acknowledged before the client's timeout
    And no producer waited over a third of the client's timeout more than once
    When the frozen nodes run again
    And repair has run on every node
    Then the clients' history checks out against what every node serves

  # A node that takes a connection and says nothing over it: one frozen, or killed, started again
  # and not ready. The first append of a producer that found no connection to it waited for its
  # hello, the client's whole timeout, though another node would have taken it.
  @cluster
  Scenario: Producers that start while their stream's node is frozen are acknowledged by another within half the client's timeout
    Given a 3-node cluster with 4 MiB segments
    # (each node has asked its peers for their list since it started, which waits for them all)
    When 24 SDK producers start, each of a client and a stream of its own, and send 5 batches one after another
    And node 0 is frozen
    And 24 SDK producers start, each of a client and a stream of its own, and send 5 batches one after another
    Then each of their batches was acknowledged within 750 milliseconds

  # The Jepsen suite's `dedup` under a partition (run 48222364570): a batch acknowledged on two
  # nodes while the third was cut off; with one of the two cut off in turn, a client's other
  # bytes under its id reached the third, which lacked it, stored them and sent them on. Its
  # one peer in reach answered Conflict, and no majority was in reach to give them up for:
  # readers of that node read them in place of the acknowledged batch, during the partition
  # and after it healed (crates/models/src/mesh_a.rs, mesh/MC_contested). Repair runs only when
  # asked here, so that node 2 lacks the batch when the other bytes reach it (on its own
  # interval node 0's pass races the other bytes to node 2).
  @cluster
  Scenario: A node that took other bytes under an acknowledged batch's id serves them to no reader, and the batch once the partition heals
    Given a 3-node cluster with 4 MiB segments
    When node 2 is stopped
    And the operator sets "repair_interval_ms" to 3600000 in node 2's config
    And the operator sets "repair_interval_ms" to 3600000 in node 0's config
    And node 0 is killed and restarted
    And a writer appends a batch to stream "s" through node 0 with 2 copies
    And node 1 is stopped
    And node 2 is started
    And other bytes under the batch's id are sent through node 2, which does not acknowledge them
    Then a reader of node 2 reads nothing at the batch's id
    And a reader of node 0 reads the batch at the batch's id
    # node 0 acknowledged the batch: its repair resends it to node 2, which answers Conflict,
    # and with node 1 down no majority is in reach; node 0 keeps serving what it acknowledged
    # (the review of an earlier change, M3)
    When repair runs on node 0 with node 1 down
    Then a reader of node 0 reads the batch at the batch's id
    When node 1 is started
    And repair has run on every node
    Then a reader of node 2 reads the batch at the batch's id

  @cluster
  Scenario: Live subscribers receive every acknowledged batch in writer order
    Given a 3-node cluster with 4 MiB segments
    And a subscriber on node 0
    And a subscriber on node 2
    When 3 writers each append 300 batches of 500 bytes with 2 copies
    Then every subscriber received every acknowledged batch in writer order

  # A node hands each batch it makes readable straight to the feeds caught up with their stream,
  # and keeps the newest 256 for each (LIVE_BROADCAST_CAP), with write caching as without. A feed
  # whose reader stops reading for longer is not waited for: once it reads again it is past
  # them, and reads the rest from the stream, while the readers that kept up got each batch as
  # it came.
  @cluster
  Scenario: With write caching, a subscriber that stops reading while 900 batches are written gets each of them once and in order when it reads again
    Given nodes that acknowledge a write up to 200 ms before its fsync
    And a 3-node cluster with 4 MiB segments
    And a subscriber on node 0
    And a subscriber on node 0 that does not read until told to
    When 3 writers each append 300 batches of 500 bytes with 2 copies
    And the subscribers that waited read
    Then every subscriber received every acknowledged batch in writer order

  # A repair pass follows several peers at once (crates/models/src/parallel_repair.rs). One after
  # another, a peer that took requests and answered none held up what the others had for a whole
  # RPC timeout, here 60 seconds.
  @cluster
  Scenario: A node takes what it missed from the peer that answers while another hangs
    Given a 3-node cluster with 1 MiB segments
    When the operator sets "rpc_timeout_ms" to 60000 in node 0's config
    And the operator sets "repair_interval_ms" to 3600000 in node 0's config
    And node 0 is stopped
    And a writer appends 30 batches of 1000 bytes with 2 copies
    And node 0 is started
    And node 0 says it has heard its peers since it started, within 20 seconds
    Then node 0 no longer holds every acknowledged batch
    When node 1 is frozen
    Then within 15 seconds of a repair pass node 0 holds every acknowledged batch

  @cluster
  Scenario: An empty node takes every batch from the other peer when one is killed as it is filled
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches of 10000 bytes with 3 copies
    And node 0 is replaced by an empty one
    And node 1 is killed
    Then within 30 seconds node 0 holds every acknowledged batch
