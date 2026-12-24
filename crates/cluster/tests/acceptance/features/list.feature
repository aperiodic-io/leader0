@list
Feature: A tenant lists its streams
  A tenant has a stream per session and no other record of them. It asks any node for the
  streams under its prefix and gets every one that holds something, in order, wherever in the
  cluster each is stored: not another tenant's, and not one it deleted.

  @node
  Scenario: A tenant lists its sessions through any node, with a node killed and restarted
    Given a 1-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-1" with 1 copies
    And the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-2" with 1 copies
    And the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-3" with 1 copies
    And a writer appends 5 batches of 500 bytes to stream "other/session-9" with 1 copy
    Then the tenant "acme" lists streams "acme/session-1, acme/session-2, acme/session-3" under "acme/" through every node
    And the tenant "acme" is refused a list of the streams under "other/"
    When node 0 is killed and restarted
    Then the tenant "acme" lists streams "acme/session-1, acme/session-2, acme/session-3" under "acme/" through every node
    When the tenant "acme" deletes stream "acme/session-2" through node 0
    Then the tenant "acme" lists streams "acme/session-1, acme/session-3" under "acme/" through every node
    And the operator's command lists streams "acme/session-1, acme/session-3, other/session-9"

  @list-down
  @cluster
  Scenario: A list through a node that missed a session is whole or refused, never short
    Given a 3-node cluster with 1 MiB segments
    When node 2 is stopped
    And a writer appends 3 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And node 2 is started
    And node 0 is stopped
    And node 1 is stopped
    Then a list of the streams under "acme/" through node 2 names "acme/session-1" or is refused

  # ListStreams invariant Named (crates/models/src/list_streams.rs, MC_list_streams_one_copy)
  @list-silent
  @cluster
  Scenario: A list that may lack a session written with one copy names the node that is down
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 3 batches of 500 bytes to stream "acme/session-1" with 3 copies
    And node 0 is stopped
    And node 1 is stopped
    And a writer appends a batch to stream "acme/session-2" through node 2 with 1 copies
    And node 2 is stopped
    And node 0 is started
    And node 1 is started
    Then the operator's command lists streams "acme/session-1" and names node 2 as silent
    When node 2 is started
    Then the operator's command lists streams "acme/session-1, acme/session-2"

  # ListStreams (crates/models/src/list_streams.rs): node 4 is one of the new nodes, and while it is
  # down no node that left the list can give up a stream that goes to it
  @list-moves
  @cluster
  Scenario: A list names every session while the operator takes nodes out of the cluster
    Given a 5-node cluster with 1 MiB segments, where stream "acme/*" has 2 copies
    When a writer appends 3 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And a writer appends 3 batches of 500 bytes to stream "acme/session-2" with 2 copies
    And a writer appends 3 batches of 500 bytes to stream "acme/session-3" with 2 copies
    And a writer appends 3 batches of 500 bytes to stream "acme/session-4" with 2 copies
    And a writer appends 3 batches of 500 bytes to stream "acme/session-5" with 2 copies
    And a writer appends 3 batches of 500 bytes to stream "acme/session-6" with 2 copies
    And node 4 is killed
    And the operator gives the nodes that are up the list of nodes 2, 3 and 4
    Then every node that is up lists streams "acme/session-1, acme/session-2, acme/session-3, acme/session-4, acme/session-5, acme/session-6" under "acme/"
    When the killed node is started
    And the cluster has settled
    Then every node that is up lists streams "acme/session-1, acme/session-2, acme/session-3, acme/session-4, acme/session-5, acme/session-6" under "acme/"
