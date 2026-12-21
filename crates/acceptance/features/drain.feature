@drain
Feature: A node sent SIGTERM drains before it exits
  A supervisor stops a node with SIGTERM (a restart, an upgrade). The node takes no connection
  and no request more, answers each request it took before it closes that request's connection,
  and exits 0. An operator bounds the drain (`drain_timeout_ms`, 10 seconds by default): a client
  that holds it up is cut there, and a second SIGTERM ends it at once.

  @node
  Scenario: A client's appends in flight when the node is sent SIGTERM are each answered, and none is lost
    Given a 1-node cluster with 1 MiB segments
    When a client sends node 0 3000 appends of 1000 bytes with 1 copies back to back, and node 0 is sent SIGTERM once 200 are acknowledged
    Then node 0 exits with status 0 within 10 seconds
    And every answer the client read was an acknowledgement, and the node closed the connection after its last answer
    When node 0 is started
    Then node 0 holds exactly the appends it acknowledged

  @node
  Scenario: A client that reads none of its answers holds the drain up until the deadline, and no longer
    Given a 1-node cluster with 1 MiB segments
    And node 0's config gives a drain at most 3000 ms
    When a writer appends 40 batches of 100000 bytes to stream "session-1" with 1 copy
    And a client asks node 0 for stream "session-1" 50 times, and reads none of the answers
    Then node 0 sent SIGTERM exits with status 0 no sooner than 3 seconds and within 8 seconds
    When node 0 is started
    Then node 0 holds exactly the writer's 40 batches

  @node
  Scenario: A second SIGTERM ends a drain at once
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 40 batches of 100000 bytes to stream "session-1" with 1 copy
    And a client asks node 0 for stream "session-1" 50 times, and reads none of the answers
    Then node 0 sent SIGTERM still runs 2 seconds later
    And node 0 sent SIGTERM again exits with status 0 within 1 second
