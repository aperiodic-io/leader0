@replace
Feature: A node that stays unreachable is replaced with no operator
  An operator sets `replace_after_ms` on every node of a cluster that keeps the control plane.
  When one node of the list has not answered the leader's probes for that long, three probes
  in a row at least, and every other node answers and has settled, the control plane's
  leader gives every node the list without it, one version up. The streams it held are then
  back on three nodes, by the hand-off and repair that any new list starts, and nothing acknowledged is lost. A list is never cut below the nodes a
  stream is on, and a node that comes back is not put back in the list: an operator does that.
  A grace shorter than three probes is refused.

  A node back with an empty disk (its machine or its disk replaced) takes what it held from its
  peers. It asks for the batches of many streams at once: asked for a stream at a time, a node of
  500,000 streams was back after two and a half minutes on one machine, and later over a network.

  @cluster
  Scenario: A node switched off is replaced, and its streams are back on three nodes with no operator
    Given a 4-node cluster with 1 MiB segments, where the nodes keep the control plane, where a node unreachable for 6 seconds is replaced
    When the operator gives every node the list of all 4 nodes
    And a writer appends 30 batches of 1000 bytes to stream "session-1" with 2 copies
    And a node that stores stream "session-1" is killed
    Then within 60 seconds every node that is up goes by list 2, which leaves the killed node out
    When the cluster has settled
    Then stream "session-1" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "session-1" from every node
    And the metrics of the nodes count 1 node replaced
    When the killed node is started
    And the cluster has settled
    Then the killed node stores none of the streams and goes by list 2

  @cluster
  Scenario: A cluster of three nodes is not cut to two
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, where a node unreachable for 6 seconds is replaced
    When the operator gives every node the list of all 3 nodes
    And a writer appends 10 batches of 1000 bytes to stream "session-1" with 2 copies
    And node 2 is killed
    And 15 seconds pass
    Then every node that is up goes by list 1
    And the metrics of the nodes count 0 nodes replaced

  @cluster
  Scenario: A grace shorter than three probes is refused when the node starts
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When node 2 is killed
    And the operator sets "replace_after_ms" to 1000 in node 2's config
    Then node 2 refuses to start, saying "replace_after_ms 1000: at least 6000"

  @cluster
  Scenario: A node back with an empty disk has its streams again after a few requests, not one a stream
    Given a 3-node cluster with 1 MiB segments
    When 3000 streams named "m/" each get a batch of 200 bytes with 3 copies, 256 in flight
    And node 2 is replaced by an empty one
    And repair on node 2 has nothing left to pull
    Then 3000 of those streams, read in random order from node 2, each hold their batch
    And node 2's metrics count at most 300 requests to its peers for batches
    And node 2's metrics count 0 requests for several streams that a peer refused

  @cluster
  Scenario: A peer killed while an empty node takes its streams from it costs the node none of them
    Given a 3-node cluster with 1 MiB segments
    When 3000 streams named "m/" each get a batch of 200 bytes with 3 copies, 256 in flight
    And node 2 is replaced by an empty one
    And node 1 is killed
    Then within 30 seconds node 2 holds 3000 streams
    And 3000 of those streams, read in random order from node 2, each hold their batch
