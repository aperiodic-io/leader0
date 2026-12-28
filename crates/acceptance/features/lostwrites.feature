@storage @lostwrites
Feature: Nothing acknowledged is lost when machines lose power
  Killing a node's process loses nothing it wrote: the kernel still holds it. A machine that
  loses power loses every write its disk was not told to keep. These nodes run on a
  filesystem that does the same at each power cut (`lostwrites.c`: the bytes under every
  write that no fsync or fdatasync covered come back, and so do directory entries whose
  directory was not synced). Repair is off unless a step runs it, so that a copy a node lost
  is not quietly brought back by a peer.

  @community
  Scenario: Such a filesystem keeps what a process synced and loses the rest
    Given a filesystem that loses unsynced writes
    When a process writes, renames and removes files, syncing some, and the power is cut
    Then what it synced is there and nothing else of what it did

  @community
  Scenario: A node that loses power under load keeps every batch it acknowledged
    Given a filesystem that loses unsynced writes
    And a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches or more of 4000 bytes with 1 copy while node 0 loses power 5 times
    Then unsynced writes were lost
    And every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches
    
  @community
  Scenario: A node whose disk kept a part of its unsynced writes recovers, and keeps every batch it acknowledged
    Given a filesystem that loses unsynced writes, and keeps a part of them
    And a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches or more of 4000 bytes with 1 copy while node 0 loses power 5 times
    Then unsynced writes were lost
    And every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches
    
  # (every ack still follows the fsync of the group it was in)
  @community
  Scenario: Writers at once share group commits, and a power cut loses none of their batches
    Given a filesystem that loses unsynced writes
    And a 1-node cluster with 64 MiB segments
    When 64 writers each append 20 batches of 100 bytes with 1 copy
    And every node loses power and is started again
    Then every acknowledged batch is readable from node 0

  @cluster
  Scenario: A cluster that loses power all at once keeps every acknowledged batch on the nodes that acknowledged it
    Given a filesystem that loses unsynced writes
    And a 3-node cluster with 1 MiB segments
    When a writer appends 300 batches or more of 4000 bytes with 2 copies while every node loses power 3 times
    And every node loses power and is started again
    Then unsynced writes were lost
    And every acknowledged batch is held by at least 2 nodes
    When repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves
