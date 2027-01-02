@core
Feature: A cluster is Core: two nodes keep two copies, with no tenant in it
  `leader0-node` runs a cluster in the open-source Core: `init --nodes N` writes configs that ask
  for the lesser of three copies and the nodes, and a two-node cluster acknowledges a batch only
  once both hold it, so either serves every acknowledged batch alone. The same rule is the
  default of a config that does not say (`target_copies`).
  A client forks an owned stream on a cell of any size: the fork holds the stream's first `at`
  events, each at its number and time, then the fork event, and the fork's owner's own; asked again
  after its leader died mid-copy, it goes on where the copy got to.

  @cluster
  Scenario: init asks for no more copies than there are nodes
    Given a 1-node cluster with 1 MiB segments
    Then the operator initialising 2 nodes writes configs that ask for 2 copies
    And the operator initialising 3 nodes writes configs that ask for 3 copies

  @cluster
  Scenario: init writes one to three nodes, and refuses more by name
    Given a 1-node cluster with 1 MiB segments
    Then the operator initialising 4 nodes from port 7000 is told a cell is of one to three nodes
    And the operator initialising 3 nodes from port 65534 is told the last port is 65535

  @cluster
  Scenario: One node runs on its own, and the demo writes to it without being told the copies
    Given a 1-node cluster with 1 MiB segments
    Then the operator's demo of 3 events is acknowledged at 1 copy

  @cluster
  Scenario: A two-node cluster whose configs do not say how many copies starts, and acknowledges at two
    Given a 2-node cluster with 1 MiB segments
    When node 0 is stopped
    And node 1 is stopped
    And the operator removes "target_copies" from node 0's config
    And the operator removes "target_copies" from node 1's config
    And node 0 is started
    And node 1 is started
    Then the operator's demo of 3 events is acknowledged at 2 copies

  @cluster
  Scenario: A two-node cluster acknowledges at two copies, and either node alone serves every acknowledged batch
    Given a 2-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 2 copies
    Then every acknowledged batch is readable from node 0
    And every acknowledged batch is readable from node 1
    When node 0 is killed
    Then every acknowledged batch is readable from node 1

  @cluster
  Scenario: A fork reads as the stream's first events, then its own, even once its leader was killed mid-fork
    Given a 3-node cluster with 1 MiB segments
    When owner "writer" takes stream "acme/big" over
    And owner "writer" appends 800 events of 4 KiB to stream "acme/big"
    And the node that leads is killed while a client forks stream "acme/big" at 700 to stream "acme/copy" through it
    And the killed node is started
    And client "fork" forks stream "acme/big" at 700 to stream "acme/copy", owning it
    And owner "fork" appends 2 events to stream "acme/copy"
    Then owner "fork" reads every acknowledged event of stream "acme/copy" at its number, 703 of them
    And forking stream "acme/big" at 700 to stream "acme/copy" finds it whole
    And forking stream "acme/big" at 600 to stream "acme/copy" is refused as a conflict
