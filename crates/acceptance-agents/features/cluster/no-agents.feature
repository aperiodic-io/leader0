@cluster @no_agents
Feature: A cluster moves from the agents' build to the one without, and back
  Both builds read and write the same data directories, and speak to each other as peers: an
  operator who needs no agent streams any more replaces the binary, node by node.

  Scenario: Nodes without agents serve the data directories nodes with agents wrote, unchanged
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 200 batches of 2000 bytes with 3 copies
    And writer "w" of stream "churn" starts 20 times, an event each start, while a reader of group "g" reads along
    And the reader commits
    And node 0 is restarted on the build without agents
    And node 1 is restarted on the build without agents
    And node 2 is restarted on the build without agents
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
    And an event writer "w" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit

  # A cluster's nodes are replaced by the build without agents one at a
  # time, under writes and reads, and one is rolled back. No acknowledged batch is lost, an
  # identical retry stays a duplicate, and a committed position resumes.

  Scenario: Each node is replaced by the build without agents under writes, then one is rolled back
    Given a 3-node cluster with 1 MiB segments
    When writer "w" of stream "churn" starts 20 times, an event each start, while a reader of group "g" reads along
    And the reader commits
    And each node in turn is restarted on the build without agents while a writer appends with 2 copies
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a retry of batch 3 of stream "s" is acknowledged by node 0
    And a cursor reads every batch of stream "s" from every node
    And an event writer "w" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit
    When node 2 is restarted on the build with agents while a writer appends with 2 copies
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
