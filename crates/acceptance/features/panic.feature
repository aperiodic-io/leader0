@panic
Feature: A node whose core thread panics stops and comes back whole; a read that panics fails alone
  A panic on the log's thread, which commits the log, would leave a node that answers reads and
  takes writes it never syncs. The node aborts instead, its supervisor restarts it, and its start
  recovers the log. A panic in a read's job fails that read, and the node goes on serving, as does one in a read
  made on the node's loop. A
  panic in the node's own loop ends the node, which restarts whole. (The panics are the node's
  `test-util` faults, set in its environment: `LEADER0_PANIC_AT`.)

  @core
  Scenario: A node whose log thread panics aborts, and comes back whole on restart
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0 is restarted to panic on its WAL thread at its next write
    And the writer appends up to 20 more batches, while they are acknowledged
    Then node 0 aborts within 30 seconds
    When node 0 is started
    Then every acknowledged batch is held by all 1 nodes

  # The cell's other nodes go on, and the one that aborted is filled again from them.
  @cluster
  Scenario: A node of three whose log thread panics aborts, the others go on, and it comes back whole
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 2 copies
    And node 2 is restarted to panic on its WAL thread at its next write
    And the writer appends up to 20 more batches, while they are acknowledged
    Then node 2 aborts within 30 seconds
    When a writer appends 20 batches of 4000 bytes to stream "after" with 2 copies
    And node 2 is started
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes

  @core
  Scenario: A read that panics fails alone, and the node goes on serving
    Given a 1-node cluster with 1 MiB segments
    When node 0 is restarted to panic in a read of stream "boom"
    And a writer appends 20 batches of 4000 bytes to stream "session-1" with 1 copy
    Then a read of stream "boom" from node 0 fails, and node 0 still runs
    And node 0 holds exactly the writer's 20 batches

  # A cursor read of the segment in memory is read on the loop's own thread, as good as the page
  # cache: a panic there is left to a read thread's job, which fails that read alone.
  @core
  Scenario: A cursor read of the newest records that panics fails alone, and the node goes on serving
    Given a 1-node cluster with 1 MiB segments
    When node 0 is restarted to panic in a cursor read of stream "boom"
    And a writer appends 5 batches of 100 bytes to stream "boom" with 1 copy
    Then a cursor read of stream "boom" from node 0 fails, and node 0 still runs
    When a writer appends 5 batches of 100 bytes to stream "session-1" with 1 copy
    Then every acknowledged batch is held by all 1 nodes

  # A cell's loop is one thread: an append that panics there ends the node, and nothing is
  # acknowledged after it.
  @core
  Scenario: An append that panics ends the node, and what it acknowledged is held when it comes back
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes to stream "session-1" with 1 copy
    And node 0 is restarted to panic in an append to stream "boom"
    And a client sends node 0 one frame of an append to stream "session-0" and one to stream "boom", and gets no answer
    Then node 0 exits with status 101 within 30 seconds
    When node 0 is started
    Then every acknowledged batch is held by all 1 nodes
    When a writer appends 5 batches of 100 bytes to stream "session-2" with 1 copy
    Then every acknowledged batch is held by all 1 nodes
