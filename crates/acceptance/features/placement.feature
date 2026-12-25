@placement
Feature: A stream is stored on its own few nodes of a larger cluster, and every node serves it
  A cluster grows past three nodes for capacity. A stream is then stored on three of the nodes,
  chosen by its name, and on no other: adding nodes adds room. A client still asks any node for
  any stream: a node that does not store it passes the request to one that does. A class of
  streams can name another number of copies.

  @cluster
  Scenario: Each stream is stored on three of five nodes and read through all five
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 30 batches of 1000 bytes to stream "session-1" with 3 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-2" with 3 copies
    And repair has run on every node
    Then stream "session-1" is stored on exactly 3 nodes
    And stream "session-2" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "session-1" from every node
    And a cursor reads every batch of stream "session-2" from every node
    And the metrics of a node that does not store stream "session-1" count the requests it passed on

  @cluster
  Scenario: A client that asks where a stream is writes to and reads from its nodes, and no node passes its requests on
    Given a 5-node cluster with 1 MiB segments
    When the SDK sends 40 events to stream "session-1" and reads them back
    And the SDK sends 40 events to stream "session-2" and reads them back
    And the SDK sends 40 events to stream "tenant/session-3" and reads them back
    Then no node's metrics count a request passed on

  @cluster
  Scenario: A client given only nodes that do not store a stream still finds the stream's end while one of its nodes is behind
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "session-1" with 2 copies
    And a node that stores stream "session-1" is killed
    And the writer appends 20 more batches
    And the killed node is started
    Then the end of stream "session-1" is every acknowledged batch for an SDK client that was given only the nodes that do not store it

  @cluster
  Scenario: A stream is written and read while one of its nodes is down, and the node catches up
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "session-1" with 2 copies
    And a node that stores stream "session-1" is killed
    And the writer appends 20 more batches
    Then a cursor reads every batch of stream "session-1" through a node that does not store it
    When the killed node is started
    And repair has run on every node
    Then stream "session-1" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "session-1" from every node

  @cluster
  Scenario: A node that does not store a stream still does not after it restarts
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "session-1" with 3 copies
    And a node that does not store stream "session-1" is killed
    And the writer appends 20 more batches
    And the killed node is started
    And repair has run on every node
    Then stream "session-1" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "session-1" from every node

  @cluster
  Scenario: A class of streams is stored on as many nodes as its config names
    Given a 5-node cluster with 1 MiB segments, where stream "scratch/*" has 2 copies
    When a writer appends 10 batches of 1000 bytes to stream "scratch/a" with 2 copies
    And a writer appends 10 batches of 1000 bytes to stream "session-1" with 3 copies
    And repair has run on every node
    Then stream "scratch/a" is stored on exactly 2 nodes
    And stream "session-1" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "scratch/a" from every node

  @cluster
  Scenario: A stream is deleted through a node that does not store it
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 10 batches of 1000 bytes to stream "session-1" with 3 copies
    And stream "session-1" is deleted through a node that does not store it
    Then stream "session-1" holds no batch on any node

  @cluster
  Scenario: A live feed of a stream is opened on a node that does not store it
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 10 batches of 1000 bytes to stream "session-1" with 3 copies
    Then a feed of stream "session-1" opened on a node that does not store it carries every batch, and the next one appended

  # Rendezvous on __positions would leave node 3 out. A position must reach it anyway.
  @mesh-cost
  @cluster
  Scenario: Repair carries a reader position to every node even when the stream has three copies
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When a writer appends 3 batches of 1000 bytes to stream "session-1" with 3 copies
    And node 3 is killed
    And reader group "g" commits a position in the writer's stream at batch 2 through node 0
    And the killed node is started
    And repair has run on every node
    Then reader group "g"'s position in the writer's stream on node 3 is at batch 2
