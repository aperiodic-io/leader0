@core
Feature: A cluster of more than 32 nodes
  A cluster has up to 128 nodes, of any ids below 2^31; the one run here has 40. An acknowledgement names the nodes that
  hold a batch by id, so an operator and a client see a node past 31 as any other: what it is
  said to hold it serves, and its loss costs nothing acknowledged.

  @cluster
  Scenario: init writes up to 128 nodes, and refuses more by name
    Given a 1-node cluster with 1 MiB segments
    Then the operator initialising 128 nodes writes configs that ask for 3 copies
    And the operator initialising 129 nodes from port 7000 is told a cluster has at most 128
    And the operator initialising 3 nodes from port 65534 is told the last port is 65535

  @cluster
  Scenario: Forty nodes take appends, name the nodes that hold them, and serve them with one down
    Given a 40-node cluster with 1 MiB segments
    When the operator's demo appends 3 events to each of 20 streams with 3 copies
    Then an acknowledgement names a node of id 32 or over
    And every node an acknowledgement names serves what it names it for
    When a node of id 32 or over that an acknowledgement names is killed
    Then every stream of the demo is read whole through node 0
    When the operator's demo appends 3 events to each of 20 streams with 2 copies
    Then every node an acknowledgement names serves what it names it for
