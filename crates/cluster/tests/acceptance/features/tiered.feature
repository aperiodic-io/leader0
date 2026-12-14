@object_store @enterprise @core
Feature: A tiered class's streams leave the nodes' disks past their age limit, and read back from the object store
  An operator gives the nodes an object store (`object_store`) and marks a class to stay there
  past its age limit on the nodes (`tier: true`). One node of each stream puts its batches in the
  store as it takes them; once a stream is past the class's age limit every node drops from its
  disk what the store holds, and any node reads it back from there, byte for byte. Nothing
  leaves a node before the store holds it, and a deleted stream leaves the store.
  (These were packs.feature's promises, of the PCPK packs store it replaced: the design notes, U6.)

  Scenario: A plain stream's writer goes on past the age limit, and every node reads it all back, one replaced by an empty one too
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep stream "logs/app" 3 seconds and tier it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 3 copies
    And 4 seconds pass
    And the writer appends 30 more batches
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When node 0 is replaced by an empty one
    And repair has run on every node
    Then within 30 seconds a cursor reads every batch of stream "logs/app" from every node
