@core
Feature: A cluster is Core: two nodes keep two copies, with no tenant in it
  `leader0-node` runs a cluster in the open-source Core: `init --nodes N` writes configs that ask
  for the lesser of three copies and the nodes, and a two-node cluster acknowledges a batch only
  once both hold it, so either serves every acknowledged batch alone. The same rule is the
  default of a config that does not say (`target_copies`).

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
  Scenario: A two-node cluster acknowledges at two copies, and either node alone serves every acknowledged batch
    Given a 2-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 2 copies
    Then every acknowledged batch is readable from node 0
    And every acknowledged batch is readable from node 1
    When node 0 is killed
    Then every acknowledged batch is readable from node 1

  @cluster
  Scenario: A cell refuses a fork by name
    Given a 1-node cluster with 1 MiB segments
    Then a client asking node 0 to fork stream "acme/a" is told a fork is not in this build
