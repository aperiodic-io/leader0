@archive
Feature: A cell's log is archived off-site, and an empty cell is restored from the archive
  An operator gives the nodes an object store at another site. The leader puts the log there
  within seconds of an acknowledgement, without an append ever waiting for the store, and the
  next leader goes on when that node is gone. Nothing leaves the nodes' disks before the store
  holds it. The nodes say in their metrics how far behind the archive is. After the cell is
  lost, the operator restores an empty one from the store alone: every archived batch under its
  identity, once. An archive with an object missing or damaged is refused, not restored short.

  @core
  @cluster
  Scenario: Everything acknowledged reaches the archive, through a node killed and a store that is away
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 300 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And within 30 seconds the archive holds every acknowledged batch
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node
    When a writer appends 300 batches of 4000 bytes with 2 copies while node 1 is killed 3 times
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the archive's store is unreachable
    And a writer appends 200 batches of 4000 bytes to stream "plain/1" with 3 copies
    Then within 15 seconds a node's metrics count failed passes of the archive, and every node's how far it is behind
    And a cursor reads every batch of stream "plain/1" from every node
    When node 2 is killed and restarted
    And the archive's store is back
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And every acknowledged batch is held by all 3 nodes
    And an empty cell restored from the archive holds every acknowledged batch once

  # A cell of one node: what its leader acknowledges reaches the store as it does on three, across
  # a kill as it puts and a PUT the store tears or whose answer it loses, each batch once.
  @core
  Scenario: On one node, every acknowledged batch reaches the archive once, byte for byte
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 1000 bytes to stream "other" with 1 copy
    And a writer appends 300 batches of 4000 bytes with 1 copy
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And within 30 seconds the archive holds every acknowledged batch
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node
    And an empty cell restored from the archive holds every acknowledged batch once

  @core
  Scenario: On one node, a node killed while it archives goes on when it restarts, with no batch missing or put twice
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 600 batches of 4000 bytes with 1 copy while node 0 is killed 3 times
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And within 30 seconds the archive holds every acknowledged batch
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node
    And an empty cell restored from the archive holds every acknowledged batch once

  @core
  Scenario: A PUT the store tears, one whose answer it loses and one whose answer it cuts are put again, and the archive holds every batch once
    Given a 1-node cluster with 1 MiB segments, archived every second to the S3 stand-in
    When a writer appends 100 batches of 4000 bytes with 1 copy
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 100 more batches
    And the S3 stand-in tears the next PUT of a pack
    And the writer appends 100 more batches
    And the S3 stand-in loses the answer to the next PUT of a pack
    And the writer appends 100 more batches
    And the S3 stand-in cuts its answer to the next PUT of a pack
    And the writer appends 100 more batches
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And within 30 seconds the archive holds every acknowledged batch
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node
    And an empty cell restored from the archive holds every acknowledged batch once

  @core
  @cluster
  Scenario: The node that archives is killed, and the next leader goes on
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is killed
    And the writer appends 200 more batches
    Then within 20 seconds the archive holds every acknowledged batch
    And an empty cell restored from the archive holds every acknowledged batch once

  @core
  @cluster
  Scenario: The node that archives is killed as it puts new batches, and a restore holds each once
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 1000 more batches, and the node that archives its stream is killed as it archives them
    Then within 30 seconds the archive holds every acknowledged batch
    And an empty cell restored from the archive holds every acknowledged batch once

  @core
  @cluster
  Scenario: The lead moved: the node that archives now is killed as it puts new batches, and a restore holds each once
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is frozen
    And 5 seconds pass
    And the frozen nodes run again
    And the writer appends 1000 more batches, and the node that archives its stream is killed as it archives them
    Then within 30 seconds the archive holds every acknowledged batch
    And an empty cell restored from the archive holds every acknowledged batch once

  @core
  @cluster
  Scenario: The node that archives is frozen: another goes on, and a restore holds each batch once after the frozen one runs again
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is frozen
    And the writer appends 200 more batches
    Then within 40 seconds the archive holds every acknowledged batch
    When the frozen nodes run again
    And 5 seconds pass
    Then an empty cell restored from the archive holds every acknowledged batch once

  @core
  @cluster
  Scenario Outline: A restore refuses an archive with a chunk <how>, and names the object it cannot read
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 3 copies
    Then within 30 seconds the archive holds every acknowledged batch
    When the writer appends 50 more batches
    Then within 30 seconds the archive holds every acknowledged batch
    When the writer appends 50 more batches
    Then within 30 seconds the archive holds every acknowledged batch
    When a chunk in the archive is <how>
    Then a restore of the archive into an empty cell is refused, naming the object it cannot read, and stores nothing

    Examples:
      | how     |
      | damaged |
      | missing |

  @core
  @cluster
  Scenario: While the store is away nothing leaves the log, and no append waits for the store
    Given a 3-node cluster with 1 MiB segments and 4 MiB retention, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the archive's store is unreachable
    And the writer appends 3000 more batches
    And 12 seconds pass
    Then the newest 3000 batches are readable from node 0
    When the archive's store is back
    Then within 60 seconds every node's metrics say the archive holds all it is to archive
    And within 30 seconds the archive holds every acknowledged batch
    And within 30 seconds no node that is up holds any of the first 100 batches of stream "s" on its disk
    And the newest 100 batches are readable from node 0
