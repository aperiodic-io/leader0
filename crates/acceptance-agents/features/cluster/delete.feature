@cluster @delete
Feature: A deleted stream is gone from every node, for good
  Deleting a stream removes every writer log of it from every node. A node that was down during
  the delete comes back holding the stream: it hands nothing back to the nodes that deleted it,
  and learns of the delete from them. Nothing of the stream is taken again, across restarts.
  The name stays usable: a writer that starts after the delete writes a new stream of it.
  Its bytes follow: within the bound the operator sets (`delete_within_ms`) none of them is in
  any file of a node that is up, or in the object store (the archive, and the cold tier).

  Scenario: A delete while a node is down leaves every disk and the object store within the bound: the packs holding the stream are put again without it
    Given a 3-node cluster with 1 MiB segments, where tenant sessions under "acme/*" keep 4 seconds and are tiered in the object store it is archived to every second, that follows deletes within 20 seconds
    When a writer appends 50 batches of 4000 bytes to stream "plain/1" with 3 copies
    And a writer appends 20 batches of 4000 bytes to stream "kept/1" with 3 copies
    And the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    Then within 30 seconds the object store holds stream "acme/session-1"'s session and no node serves it from disk
    And within 30 seconds every node's metrics say the archive holds all it is to archive
    And the files of every node that is up hold the batches of stream "plain/1"
    And the files of the archive hold the batches of stream "plain/1"
    When node 2 is stopped
    And stream "plain/1" is deleted through node 0
    And stream "acme/session-1" is deleted through node 0
    Then within 20 seconds the object store holds nothing of stream "acme/session-1"
    And within 10 seconds the files of the archive hold no batch of stream "plain/1"
    And within 25 seconds the files of every node that is up hold no batch of stream "plain/1", and their metrics say no delete is left to follow
    When node 2 is started
    Then within 20 seconds the files of every node that is up hold no batch of stream "plain/1", and their metrics say no delete is left to follow
    And within 10 seconds the files of the archive hold no batch of stream "plain/1"
    And a cursor reads every batch of stream "kept/1" from every node
