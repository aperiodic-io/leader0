@object_store
Feature: A session past its age limit is served from the object store
  A node that tiers a class of sessions puts them in its object store and drops them from its
  disk at their age limit. Readers, the extents SDK's among them, read them back through the
  node as before; a delete leaves the store; and with the store unreachable nothing is dropped.

  Scenario: A session past its age limit leaves the disk, reads back from the store through restarts, and a delete leaves the store
    Given a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps sessions under "acme/*" 4 seconds and tiers them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And node 0 is killed and restarted
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When node 0 is killed and restarted
    Then every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node
    And within 30 seconds the object store's packs hold no chunk of stream "acme/session-1", and a mark of its delete

  Scenario: With the store unreachable nothing is dropped or deleted, other streams go on, and both complete when it is back
    Given a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps sessions under "acme/*" 4 seconds and tiers them
    When the object store is unreachable
    And the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    And 6 seconds pass
    Then stream "acme/session-1" is still on the nodes' disks
    And within 30 seconds every node's metrics count failed passes of the archive, and how far it is behind
    And a delete of stream "acme/session-1" through node 0 is refused, to be tried again
    When a writer appends 20 batches of 1000 bytes to stream "other/1" with 1 copy
    Then a cursor reads every batch of stream "other/1" from every node
    When the object store is back
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node
    And within 30 seconds the object store's packs hold no chunk of stream "acme/session-1", and a mark of its delete

  @nightly
  Scenario: Sessions go to an S3 store and back over the wire
    Given a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store on the S3 stand-in every second
    And node 0 keeps sessions under "acme/*" 4 seconds and tiers them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    Then within 60 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node
