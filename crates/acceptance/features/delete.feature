@delete
Feature: A deleted stream is gone from every node, for good
  Deleting a stream removes every writer log of it from every node. A node that was down during
  the delete comes back holding the stream: it hands nothing back to the nodes that deleted it,
  and learns of the delete from them. Nothing of the stream is taken again, across restarts.
  The name stays usable: a writer that starts after the delete writes a new stream of it.
  Its bytes follow: within the bound the operator sets (`delete_within_ms`) none of them is in
  any file of a node that is up, or in the object store (the archive, and the cold tier).

  @node
  Scenario: A tenant deletes its own streams and no one else's
    Given a 1-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 1 copies
    And a writer appends 5 batches of 500 bytes to stream "other/session-9" with 1 copy
    Then the tenant "acme" is refused a delete of stream "other/session-9"
    And a cursor reads every batch of stream "other/session-9" from every node
    When the tenant "acme" deletes stream "acme/session-1" through node 0
    Then stream "acme/session-1" holds no batch on any node
