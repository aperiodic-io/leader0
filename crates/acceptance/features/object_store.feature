@community @object_store
Feature: A node's busy streams go to packs of their own in its object store, and its uploads may be held to a rate
  An operator gives a node an object store (`object_store` in its config): a busy stream goes to
  packs of its own, and uploads may be held to a rate; a backup of the node says the store is not
  in it. These run on the old engine (`leader0-node-single`) until a cell has split packs and the
  upload limit (docs/ARCHITECTURE.md, "Not built yet"): they move to it with the feature. What every
  stream's batches do in a cell's store is archive.feature's, and a cell's tiered streams are
  tiered.feature's.

  # (the one-node file backup is dropped: its scenarios go with the old engine, docs/ARCHITECTURE.md, "Not built yet")
  Scenario: The operator backs up a stopped node that has an object store: the file holds its disk, and says the store is not in it
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When a writer appends 300 batches of 4000 bytes with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When node 0 is stopped
    Then the operator backing up node 0 to "node-0.backup" is told "the node's object_store is not in this backup"
    When node 0's data directory is wiped
    And the operator restores node 0 from "node-0.backup"
    And node 0 is started
    Then every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches

  Scenario: A busy stream's batches go to packs of its own, so its age limit leaves the other streams' packs as they were, and they read whole
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments, where stream "busy" keeps 2 seconds
    And node 0 puts its streams in an object store every second
    And node 0 puts a stream with 2 KiB in a pass's pack in a pack of its own
    When a writer appends 20 batches of 1000 bytes to stream "quiet" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When the object store is unreachable
    And a writer appends 20 batches of 1000 bytes to stream "calm" with 1 copy
    And a writer appends 200 batches of 4000 bytes to stream "busy" with 1 copy
    And the object store is back
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store holds stream "busy" in packs of its own, and the other streams' in packs they share
    When 3 seconds pass
    And the writer appends 50 more batches
    Then within 30 seconds the object store's packs hold a mark of where stream "busy" begins, and no chunk below it
    And the packs the other streams share are as they were
    And a cursor reads every batch of stream "quiet" from every node
    And a cursor reads every batch of stream "calm" from every node

  Scenario: With an upload limit, appends keep their latency while a backlog uploads, and the node says its uploads waited
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0's uploads keep to 16 KiB a second
    When the object store is unreachable
    And a writer appends 1500 batches of 4000 bytes with 1 copy
    And the object store is back
    And 8 producers append batches of 1000 bytes with 1 copies for 5 seconds, each trying node 0 first
    Then 99 of every 100 of their appends were acknowledged within 250 milliseconds
    And node 0's metrics say its uploads waited for their rate
    And within 60 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once
