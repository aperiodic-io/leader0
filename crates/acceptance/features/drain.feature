@drain
Feature: A node sent SIGTERM drains before it exits
  A supervisor stops a node with SIGTERM (a restart, an upgrade, a node moved). The node
  takes no connection and no request more, answers each request it took before it closes
  that request's connection, hands the lead, and with it the archive and the export, on to
  another node at once, and exits 0. An operator bounds the drain
  (`drain_timeout_ms`, 10 seconds by default): a client that holds it up is cut there, and a
  second SIGTERM ends it at once.

  @cluster
  Scenario: A client's appends in flight when the node is sent SIGTERM are each answered, and none is lost
    Given a 3-node cluster with 1 MiB segments
    When a client sends node 1 3000 appends of 1000 bytes with 3 copies back to back, and node 1 is sent SIGTERM once 200 are acknowledged
    Then node 1 exits with status 0 within 10 seconds
    And every answer the client read was an acknowledgement, and the node closed the connection after its last answer
    And nodes 0 and 2 together hold exactly the appends node 1 acknowledged

  @cluster
  Scenario: The node that archives is sent SIGTERM, and another goes on
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is sent SIGTERM, and exits with status 0 within 10 seconds
    And the writer appends 200 more batches
    Then within 20 seconds the archive holds every acknowledged batch
    And an empty cell restored from the archive holds every acknowledged batch once

  @cluster
  Scenario: A client that reads none of its answers holds the drain up until the deadline, and no longer
    Given a 3-node cluster with 1 MiB segments
    And node 1's config gives a drain at most 3000 ms
    When a writer appends 40 batches of 100000 bytes to stream "session-1" with 3 copies
    And a client asks node 1 for stream "session-1" 50 times, and reads none of the answers
    Then node 1 sent SIGTERM exits with status 0 no sooner than 3 seconds and within 8 seconds
    When node 1 is started
    Then within 10 seconds node 1 holds exactly the writer's 40 batches

  @cluster
  Scenario: A second SIGTERM ends a drain at once
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 40 batches of 100000 bytes to stream "session-1" with 3 copies
    And a client asks node 1 for stream "session-1" 50 times, and reads none of the answers
    Then node 1 sent SIGTERM still runs 2 seconds later
    And node 1 sent SIGTERM again exits with status 0 within 1 second

  @cluster
  Scenario: A node whose fsync fails while a client holds its drain exits 70 at once
    A storage fault during the drain is the fault it is at any other time: the node exits
    70, and recovers at its next start. (A draining node still takes the cell's log.)
    Given a filesystem that can fail an fsync
    And a 3-node cluster with 64 MiB segments
    And node 2's config gives a drain at most 12000 ms
    When a writer appends 40 batches of 100000 bytes to stream "session-1" with 3 copies
    And a client asks node 2 for stream "session-1" 50 times, and reads none of the answers
    And node 2 is sent SIGTERM
    And node 2's fsync fails
    And a writer appends 2 batches of 1000 bytes to stream "session-2" with 2 copies
    Then node 2 exits with status 70 within 10 seconds

  @cluster
  Scenario: A node whose fsync fails while a client holds its drain exits 70 at the deadline
    A storage fault during the drain is the fault it is at any other time: the node exits
    70, and recovers at its next start. Here it is the deferred fsync of a write it cached.
    (No retention pass meanwhile: its checkpoint syncs the log, and one between the last
    write and the fault left nothing for the fault to fail, the node exiting 0 on CI.)
    Given a filesystem that can fail an fsync
    And nodes that acknowledge a write up to 6000 ms before its fsync
    And a 3-node cluster with 64 MiB segments
    And node 2's config runs retention every 600000 ms
    And node 2's config gives a drain at most 12000 ms
    When a writer appends 40 batches of 100000 bytes to stream "session-1" with 3 copies
    And a client asks node 2 for stream "session-1" 50 times, and reads none of the answers
    And a writer appends 2 batches of 1000 bytes to stream "session-2" with 3 copies
    And node 2 is sent SIGTERM
    And node 2's fsync fails
    Then node 2 exits with status 70 within 20 seconds
