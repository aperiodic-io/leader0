@core
Feature: A single node keeps the promises a cluster keeps
  A one-node cell (`leader0-node init --nodes 1`) keeps one copy of each batch. What a cluster promises a client
  about its own reads, writes, deletes and restarts, one node promises as well, through its
  own kill and restart instead of a peer's. Each scenario here is a cluster scenario's
  promise on a node of its own, configured as an operator of one node writes it: no peers,
  no tokens, no control plane.

  # (the one-node binary of the old engine itself, which goes with it: docs/SIMPLIFICATION.md, E6 and E7)
  @community @node
  Scenario: The Community binary keeps its edition in any build: its init writes one copy, and its node serves
    Given a 1-node cluster with 1 MiB segments
    Then the Community binary's init writes a config of 1 copy, and the node it configures answers a status request
    And the Community binary serves a config that does not say how many copies, and answers a status request

  @cursor
  Scenario: A reader reads on past more starts of a writer than a position names, across the node killed and restarted
    Given a 1-node cluster with 1 MiB segments
    When writer "crash-looping" of stream "churn" starts 2500 times, an event each start, while a reader of group "g" reads along
    And node 0 is killed and restarted
    And writer "crash-looping" of stream "churn" starts 1700 times, an event each start, while a reader of group "g" reads along
    Then no poll of the reader was refused, and it read each start's event once
    When the reader commits
    Then an event writer "crash-looping" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit

  # Replaces the 3-node scenario of tail.feature: the node a cursor is sent to refuses it alone.
  @tail @tail-cursor
  Scenario: A node takes no cursor of more writer logs than a reader has
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 3 batches of 500 bytes to stream "acme/session-1" with 1 copy
    Then a tail and a read of stream "acme/session-1" from a cursor of 4096 writer logs are taken by node 0
    And a tail and a read of stream "acme/session-1" from a cursor of 4097 writer logs are refused by node 0

  @delete
  Scenario: A deleted stream's name works again for a writer that starts after the delete, across a restart
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "session-1" with 1 copy
    And stream "session-1" is deleted through node 0
    Then stream "session-1" holds no batch on any node
    When a writer that starts after the delete appends 10 batches of 1000 bytes to stream "session-1" with 1 copies
    Then every node serves exactly the new writer's 10 batches of stream "session-1"
    When node 0 is killed and restarted
    Then every node serves exactly the new writer's 10 batches of stream "session-1"

  @delete
  Scenario: Only a delete request deletes: a client cannot write a node's delete records
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "session-1" with 1 copy
    Then a client's own delete record for stream "session-1" is refused by every node
    And a cursor reads every batch of stream "session-1" from every node
    When node 0 is killed and restarted
    Then a cursor reads every batch of stream "session-1" from every node

  # Its spare segments written with zeros (`fallocate_spares` false): a full disk fails a roll.
  @storage
  Scenario: A node whose disk fills up exits, does not stay up while full, and comes back whole
    Given a filesystem that can fill up
    And a 1-node cluster with 1 MiB segments
    When the operator sets "fallocate_spares" to false in node 0's config
    And node 0 is killed and restarted
    And a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0's disk fills up
    And the writer appends up to 300 more batches, while they are acknowledged
    Then node 0 exits with status 70 within 30 seconds
    And node 0 does not stay up while its disk is full: it refuses to start, or exits with status 70 at its first write that needs room
    When node 0's disk has room again
    And node 0 is started
    And the writer appends 20 more batches
    Then every acknowledged batch is held by all 1 nodes
    And the clients' history checks out against what every node serves

  # Its spare segments' space reserved by `fallocate`, not zeros (`fallocate_spares`, a cell's
  # default, which its operator here names): a full disk still fails the roll, not a group commit.
  @storage
  Scenario: A node that reserves its spare segments with fallocate exits when its disk fills up, and comes back whole
    Given a filesystem that can fill up
    And a 1-node cluster with 1 MiB segments
    When the operator sets "fallocate_spares" in node 0's config
    And node 0 is killed and restarted
    And a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0's disk fills up
    And the writer appends up to 300 more batches, while they are acknowledged
    Then node 0 exits with status 70 within 30 seconds
    And node 0 does not stay up while its disk is full: it refuses to start, or exits with status 70 at its first write that needs room
    When node 0's disk has room again
    And node 0 is started
    And the writer appends 20 more batches
    Then every acknowledged batch is held by all 1 nodes
    And the clients' history checks out against what every node serves

  @storage
  Scenario: A node whose fsync fails exits, does not start while it fails, and comes back whole
    Given a filesystem that can fail an fsync
    And a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0's fsync fails
    And the writer appends up to 100 more batches, while they are acknowledged
    Then node 0 exits with status 70 within 30 seconds
    And node 0 refuses to start, saying "Input/output error"
    When node 0's fsync works again
    And node 0 is started
    And the writer appends 20 more batches
    Then every acknowledged batch is held by all 1 nodes
    And the clients' history checks out against what every node serves

  @metrics
  Scenario: Readers of a class's streams are one series, however many sessions there are
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" retains 2 MiB
    When 5 sessions of 20 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 5 positions under class "acme/*"
    And the number of series in node 0's metrics is noted
    When 20 more sessions of 20 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 25 positions under class "acme/*"
    And node 0's metrics have as many series as noted

  @metrics
  Scenario: A reader's position expires with its stream's age limit, across a restart
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" keeps 5 seconds
    When 3 sessions of 5 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 3 positions under class "acme/*"
    And within 20 seconds no node holds a position of the reader group in a stream under "acme/"
    When node 0 is killed and restarted
    Then within 20 seconds no node holds a position of the reader group in a stream under "acme/"

  @storage
  Scenario: A batch larger than the segments is refused at once, and the node goes on
    Given a 1-node cluster with 1 MiB segments
    Then a batch of 1100000 bytes with a dedup key and 1 copies is refused within 20 seconds
    When a writer appends 20 batches of 1000 bytes with 1 copy
    Then every acknowledged batch is held by all 1 nodes

  @storage
  # (a cell takes a batch of half a segment at most)
  Scenario: A batch stored under larger segments is acknowledged again once the segments are smaller
    Given a 1-node cluster with 4 MiB segments
    Then a batch of 1100000 bytes with a dedup key and 1 copies is acknowledged within 20 seconds
    When every node is stopped and started again with 1 MiB segments
    Then a batch of 1100000 bytes with a dedup key and 1 copies is acknowledged within 20 seconds
    And a batch of 1100001 bytes with a dedup key and 1 copies is refused within 20 seconds

  # Replaces the 3-node scenario of stop.feature: a node's recovery and its signal are its own.
  @stop
  Scenario: A node sent SIGTERM while it recovers its log exits with status 0, and recovers whole
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 1 copy
    And node 0 is stopped
    Then node 0 sent SIGTERM while it recovers its log exits with status 0 within 5 seconds
    When node 0 is started
    Then node 0 holds exactly the writer's 40 batches

  @storage
  Scenario: A low-volume stream keeps its own retention while the node cap turns over
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "low" retains 2 MiB
    When a writer appends 300 batches of 2000 bytes to stream "low" with 1 copy
    And a writer appends 8000 batches of 2000 bytes to stream "high" with 1 copy
    And retention has run on every node
    Then the oldest batch of stream "high" is gone from every node
    And a cursor reads every batch of stream "low" from every node

  @storage
  Scenario: A session stream keeps its class's retention while the node cap turns over
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "acme/*" retains 2 MiB
    When a writer appends 300 batches of 2000 bytes to stream "acme/session-1" with 1 copy
    And a writer appends 8000 batches of 2000 bytes to stream "other/session-2" with 1 copy
    And retention has run on every node
    Then the oldest batch of stream "other/session-2" is gone from every node
    And a cursor reads every batch of stream "acme/session-1" from every node

  @storage
  Scenario: A stream of an extents class outlives the node's age, and takes no dedup key
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" is extents
    When the operator sets "retention_ms" to 2000 in node 0's config
    And node 0 is killed and restarted
    And a writer appends 20 batches of 1000 bytes to stream "acme/session-1" with 1 copy
    And a writer appends 20 batches of 1000 bytes to stream "other/session-2" with 1 copy
    And 6 seconds pass
    And retention has run on every node
    Then the oldest batch of stream "other/session-2" is gone from every node
    And a cursor reads every batch of stream "acme/session-1" from every node

  @storage
  Scenario: A class that becomes extents on a node that has trimmed other streams keeps what it is given, and refuses a stream that held batches
    Given a 1-node cluster with 1 MiB segments, where stream "other/*" keeps 2 seconds
    When the operator sets "retention_ms" to 2000 in node 0's config
    And node 0 is killed and restarted
    And a writer appends 20 batches of 1000 bytes to stream "other/session-2" with 1 copy
    And a writer appends 20 batches of 1000 bytes to stream "acme/old" with 1 copy
    And the operator writes "extents": true into the class "acme/*" of node 0's config
    And node 0 is killed and restarted
    And a writer appends 20 batches of 1000 bytes to stream "acme/session-1" with 1 copy
    And a writer appends an event to stream "acme/old" and is refused
    And 6 seconds pass
    And retention has run on every node
    Then the oldest batch of stream "other/session-2" is gone from every node
    And a cursor reads every batch of stream "acme/session-1" from every node

  @core
  Scenario: A batch with a dedup key is refused by a stream of an extents class, and stored by any other
    Given a 1-node cluster with 4 MiB segments, where stream "acme/*" is extents
    When writers "a" and "b" each append an event with dedup key "t1" to stream "acme/raw", and each is refused
    And writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then stream "acme/raw" holds 0 events on node 0
    And stream "raw" holds 2 events on node 0

  @tls
  Scenario: A certificate replaced on disk is served without a restart
    Given a 1-node cluster with 1 MiB segments, where the nodes serve TLS
    When a writer appends 10 batches of 1000 bytes to stream "session-1" with 1 copy
    And the nodes' certificate is replaced on disk
    Then every node serves the new certificate to its next connection
    When a writer appends 10 batches of 1000 bytes to stream "session-2" with 1 copy
    Then a cursor reads every batch of stream "session-2" from every node

  @core
  Scenario: An event of an extents stream is read back as it was sent
    Given a 1-node cluster with 8 MiB segments, where stream "acme/*" is extents
    When a writer appends events of 20000, 300000, 5 and 40000 bytes to extents stream "acme/s"
    Then a client reading one event of extents stream "acme/s" at a time gets each of the events of 20000, 300000, 5 and 40000 bytes as it was sent, and is told of a place inside one that it is not an event's start

  @core
  Scenario: A node counts the feeds it opened in its metrics
    Given a 1-node cluster with 1 MiB segments
    And a subscriber on node 0
    Then node 0's metrics count 1 feed opened, and none refused
