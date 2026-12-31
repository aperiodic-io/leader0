@delete
Feature: A deleted stream is gone from every node, for good
  Deleting a stream removes every writer log of it from every node. A node that was down during
  the delete comes back holding the stream: it hands nothing back to the nodes that deleted it,
  and learns of the delete from them. Nothing of the stream is taken again, across restarts.
  The name stays usable: a writer that starts after the delete writes a new stream of it.
  Its bytes follow: within the bound the operator sets (`delete_within_ms`) none of them is in
  any file of a node that is up, or in the object store (the archive, and the cold tier).

  @cluster
  Scenario: A stream deleted while a node was down is deleted there too and never comes back
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes to stream "session-1" with 3 copies
    And a writer appends 40 batches of 1000 bytes to stream "session-2" with 3 copies
    And node 2 is stopped
    And stream "session-1" is deleted through node 0
    Then stream "session-1" holds no batch on node 0
    And stream "session-1" holds no batch on node 1
    When node 2 is started
    Then stream "session-1" holds no batch on any node
    And a retry of a batch of the deleted stream "session-1" is refused by every node
    And a cursor reads every batch of stream "session-2" from every node
    When node 0 is killed and restarted
    And node 2 is killed and restarted
    Then stream "session-1" holds no batch on any node
    And a cursor reads every batch of stream "session-2" from every node

  @cluster
  Scenario: A deleted stream is shown by no node once its delete is answered
    Given a 3-node cluster with 1 MiB segments
    Then 30 streams, each written with 3 copies and deleted through node 0, hold no batch on any node as their deletes are answered
    When a writer appends 3 batches of 200 bytes to stream "gone-behind" with 3 copies
    And a node that neither leads nor is node 0 is frozen
    And stream "gone-behind" is deleted through node 0
    Then every node, read as the frozen nodes run again, holds no batch of stream "gone-behind"
    And stream "gone-behind" holds no batch on any node

  @cluster @storage
  Scenario: A node whose disk is full holds no delete up
    A node with no room takes no entry, so applies no delete, and is read by nobody: a delete is
    answered once the others applied it, well within a client's timeout, not a lease later.
    Given a filesystem that can fill up
    And a 3-node cluster with 1 MiB segments
    And node 2's disk holds 12 MiB
    When a writer appends 600 batches of 20000 bytes to stream "fill" with 2 copies
    Then node 2 is up, its write gate closed for its disk, and it applied less than node 0
    And 10 streams, each written with 2 copies and deleted through node 0, are each answered within 1500 ms

  @core
  Scenario: A tenant deletes its own streams and no one else's
    Given a 1-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 1 copies
    And a writer appends 5 batches of 500 bytes to stream "other/session-9" with 1 copy
    Then the tenant "acme" is refused a delete of stream "other/session-9"
    And a cursor reads every batch of stream "other/session-9" from every node
    When the tenant "acme" deletes stream "acme/session-1" through node 0
    Then stream "acme/session-1" holds no batch on any node
