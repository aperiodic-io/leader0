@community @object_store
Feature: A Community node puts its streams in an object store as it takes them
  An operator gives a Community node an object store (`object_store` in its config). Within
  seconds of an acknowledgement, without an append ever waiting for the store, the node puts
  each stream's new batches there, a pack of many streams a pass, and records what each pack
  holds only once it reads it back. Killed, it goes on from what it recorded and what the
  store holds, putting nothing twice, as it does after a PUT the store tore or did not answer.
  A node refuses the sections of releases before, by name.

  Scenario: Every acknowledged batch reaches the store's packs, byte for byte
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When a writer appends 300 batches of 4000 bytes with 1 copy
    And a writer appends 200 batches of 1000 bytes to stream "other" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once

  Scenario: A node killed while it puts goes on when it restarts, with no batch missing or put twice
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When a writer appends 600 batches of 4000 bytes with 1 copy while node 0 is killed 3 times
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once

  Scenario: A PUT the store tears, and one whose answer it loses, are put again, and the packs hold every batch once
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store on the S3 stand-in every second
    When a writer appends 100 batches of 4000 bytes with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When the writer appends 100 more batches
    And the S3 stand-in tears the next PUT of a pack
    And the writer appends 100 more batches
    And the S3 stand-in loses the answer to the next PUT of a pack
    And the writer appends 100 more batches
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once

  # The PCPK packs store is gone (the design notes, O3): a config written for it is
  # refused by name, never started as one without it. The archive, merged into the object store
  # (U5) and read as it by the release before for one release, is refused by name, in place of
  # the object store or beside it.
  Scenario: A node is refused at its start with the packs store of a release before, with its archive beside its object store, with a tiered stream and no store, and with a store's retention for a stream not tiered
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When node 0's config names the packs store of a release before, in place of its object store
    Then node 0 refuses to start, saying "packs: the packs store is gone; name the store as object_store and the class tier: true"
    When node 0's config names the archive of a release before, beside its object store
    Then node 0 refuses to start, saying "archive: object_store took its place; rename the section object_store"
    When node 0's config names the archive of a release before, in place of its object store
    Then node 0 refuses to start, saying "archive: object_store took its place; rename the section object_store"
    When node 0's config tiers stream "logs/app" with no object store
    Then node 0 refuses to start, saying "tier: that takes retention_ms and the node's object_store"
    When node 0's config keeps stream "logs/app" in the object store for a time, and does not tier it
    Then node 0 refuses to start, saying "remote_retention_ms takes tier"
