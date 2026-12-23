@rebalance
Feature: Streams move in the background, within a budget the operator gives
  A new list of nodes moves streams. A node moves several at once, and an operator may bound the
  bytes a second it copies for that and for its repair (`repair_bytes_per_sec`), so that clients
  keep the rest of its disk and network. The move goes on through a node's crash.

  @cluster
  Scenario: A move takes no more bytes a second than the operator gives it
    Given a 3-node cluster with 1 MiB segments, where a node copies at most 512 KiB a second
    When a writer appends 10 batches of 20000 bytes to each of 30 streams with 3 copies
    And 1 node is added to the cluster
    And the operator gives every node the list of all 4 nodes, and it moves the streams within the budget
    Then each of the streams is stored on exactly 3 nodes
    And every node's metrics say it goes by list 1 and hands off no stream

  @cluster
  Scenario: A node killed as it hands its streams off finishes after it restarts, and nothing acknowledged is lost
    Given a 5-node cluster with 1 MiB segments, where a node copies at most 128 KiB a second
    When a writer appends 10 batches of 20000 bytes to each of 30 streams with 3 copies
    And the operator gives every node the list of the nodes other than node 4
    And node 4 is killed with some of its streams handed off and others not, and started again
    And the cluster has settled
    Then node 4 stores none of the streams
    And each of the streams is stored on exactly 3 nodes
    And a cursor reads every batch of each of the streams from every node
