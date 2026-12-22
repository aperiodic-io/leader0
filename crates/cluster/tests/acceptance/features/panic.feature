@panic
Feature: A node whose core thread panics stops and comes back whole; a request that panics fails alone
  A panic on the WAL's thread, which commits the log, would leave a node that answers reads and
  refuses every write. The node aborts instead, its supervisor restarts it, and its start
  recovers the log. A panic in a request's task fails that
  request, and the node goes on serving. (The panics are the node's test faults, set in its
  environment: `LEADER0_PANIC_AT`.)

  @node
  Scenario: A node whose WAL thread panics aborts, and comes back whole on restart
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0 is restarted to panic on its WAL thread at its next write
    And the writer appends up to 20 more batches, while they are acknowledged
    Then node 0 aborts within 30 seconds
    When node 0 is started
    Then every acknowledged batch is held by all 1 nodes

  @node
  Scenario: A read that panics fails alone, and the node goes on serving
    Given a 1-node cluster with 1 MiB segments
    When node 0 is restarted to panic in a read of stream "boom"
    And a writer appends 20 batches of 4000 bytes to stream "session-1" with 1 copy
    Then a read of stream "boom" from node 0 fails, and node 0 still runs
    And node 0 holds exactly the writer's 20 batches

  # A client sends the appends it has waiting in one frame, and the node runs them side by side.
  # The one that panicked took the others with it, half done: queued to the log, and never
  # counted as written, so readers waited there for good, short of all acknowledged after.
  @node
  Scenario: An append that panics leaves what is acknowledged after its frame readable
    Given a 1-node cluster with 1 MiB segments
    When node 0 is restarted to panic in an append to stream "boom"
    And a client sends node 0 one frame of an append to stream "session-0" and one to stream "boom", and gets no answer
    And a writer appends 20 batches of 4000 bytes to stream "session-1" with 1 copy
    Then every writer's acknowledged batches are read once each from every node
