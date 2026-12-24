@disk-check @community
Feature: A node checks at its start that its disk is told to keep what it syncs
  An acknowledged batch has been synced (`fdatasync`), and that keeps it through a power cut
  only if the drive then empties its write cache. Some virtual machines' disks never do. At
  its start a node times a few synced writes to each data directory and, where the drive says
  it has a volatile write cache, looks whether the kernel's count of its flushes moved.
  `disk_check` says what a node does when it did not: `warn` (the default), `refuse` not to
  start, or `off` not to look. The check can show a problem, never that there is none.

  Scenario: By default a node whose disk's flushes do not show starts, and says so
    Given a 1-node cluster with 4 MiB segments
    When node 0 is killed
    And node 0's disk reports a volatile write cache whose flush count never moves
    And the killed node is started
    Then node 0's log warns that its data directory's flushes did not show
    And node 0's metrics say its data directory's disk flushes are "not_seen", synced by "fdatasync"
    When a writer appends 5 batches of 1000 bytes with 1 copy
    Then every acknowledged batch is readable from node 0

  Scenario: A node told to refuse a disk whose flushes do not show does not start until told otherwise
    Given a 1-node cluster with 4 MiB segments
    When a writer appends 5 batches of 1000 bytes with 1 copy
    And node 0 is killed
    And node 0's disk reports a volatile write cache whose flush count never moves
    And the operator sets "disk_check" to "refuse" in node 0's config
    Then node 0 refuses to start, saying "its flush count did not move"
    When the operator sets "disk_check" to "off" in node 0's config
    And the killed node is started
    Then node 0's metrics say nothing of its disk
    And every acknowledged batch is readable from node 0

  Scenario: A node told to refuse such a disk starts on one with no volatile write cache
    Given a 1-node cluster with 4 MiB segments
    When node 0 is killed
    And node 0's disk reports no volatile write cache
    And the operator sets "disk_check" to "refuse" in node 0's config
    And the killed node is started
    Then node 0's metrics say its data directory's disk flushes are "no_volatile_cache", synced by "fdatasync"
