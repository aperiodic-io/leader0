@community @object_store
Feature: A node's tiered streams are kept in its object store past the disk's age limit
  An operator gives a node an object store (`object_store` in its config) and marks a class to
  be tiered (`tier: true`): what leaves the disk by its age limit is read from the store, a busy
  stream goes to packs of its own, and uploads may be held to a rate; a backup of the node says
  the store is not in it. These run on the old engine
  (`leader0-node-single`) until a cell has tiered streams (docs/ARCHITECTURE.md, "Not built yet"):
  they move to it with the feature. What every stream's batches do in a cell's store is
  archive.feature's.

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

  Scenario: A tiered stream read from the start after its age limit on the node is served whole from the store, and listed
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    And a list of the streams under "logs" through node 0 names "logs/app" or is refused

  # streampacks.feature's first two promises, of the PCPK packs store it replaced: a writer
  # goes on past the age limit while what is past it leaves the disk, through kills.
  Scenario: A tiered stream's writer goes on past the age limit while what is past it leaves the disk, through kills, and a cursor reads it all back
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    And node 0 is killed and restarted
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When 3 seconds pass
    And the writer appends 30 more batches
    And node 0 is killed and restarted
    Then within 30 seconds node 0 holds none of the first 60 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  Scenario: A tiered stream reads whole across a compaction of its pack, the node killed, and the node replaced empty
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "other" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    When stream "other" is deleted through node 0
    Then within 30 seconds the object store's packs hold no chunk of stream "other", and a mark of its delete
    And a cursor reads every batch of stream "logs/app" from every node
    When node 0 is killed and restarted
    Then a cursor reads every batch of stream "logs/app" from every node
    When node 0 is stopped
    And node 0's data directory is wiped
    And node 0 is started
    Then a cursor reads every batch of stream "logs/app" from every node

  Scenario: With the store unreachable a tiered stream stays on the node, and a mirrored one goes by its age limit
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "plain" 2 seconds
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When the object store is unreachable
    And a writer appends 30 batches of 1000 bytes to stream "plain" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "plain" on its disk
    And node 0 still holds the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When the object store is back
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  Scenario: Restarted with the store unreachable, a node reads a tiered stream it holds from its disk
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When the object store is unreachable
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    And node 0 is killed and restarted
    Then node 0 still holds the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  Scenario: With the store unreachable a tiered stream's delete is refused, to be tried again, and a mirrored one's goes through
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "plain" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When the object store is unreachable
    Then a delete of stream "logs/app" through node 0 is refused, to be tried again
    And a cursor reads every batch of stream "logs/app" from every node
    When stream "plain" is deleted through node 0
    Then stream "plain" holds no batch on any node
    When the object store is back
    And stream "logs/app" is deleted through node 0
    Then stream "logs/app" holds no batch on any node
    And within 10 seconds the object store's packs hold no chunk of stream "logs/app", and a mark of its delete

  Scenario: A tiered stream kept in the store for a time loses its oldest batches there, and a read says where it begins
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it, the store keeping it 6 seconds
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When 4 seconds pass
    And the writer appends 30 more batches
    Then within 20 seconds a cursor from the start reads stream "logs/app" from node 0 beginning past its first batch, every batch from there on
