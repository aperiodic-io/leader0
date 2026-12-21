@damage @storage
Feature: One node's damaged files are detected and repaired from the healthy majority, and two damaged nodes refuse loudly
  A disk can tear the end of a node's log, hand back a file shorter than it was, or flip bytes
  of its segments, indexes, manifest and streams database (the faults Jepsen's analysis of NATS
  JetStream used: one node of three, then two). The node that reads it must say so and not
  serve it: a torn final group is cut and nothing before it; damage followed by a later group
  stops the node; an operator replaces the copy (a node's data directory emptied) and repair
  fills it from its peers. No acknowledged batch is lost or changed on the way, and with two of
  three copies damaged the stream's writes are refused, never acknowledged short.

    # (a cut that keeps less than a record's first 24 bytes, its magic to its segment's
    # generation, leaves what reads as never written: there is nothing to cut, and the next
    # append writes over it)
    # ponytail: the first and last byte that make a torn record per pull request (a scenario's
    # minute each); the cuts between them nightly, and at every byte in props_torn_bytes
    Examples:
      | kept |
      | 24   |
      | 4067 |

    @nightly
    Examples:
      | kept |
      | 37   |
      | 2000 |

  @node
  Scenario: A node whose sealed segment's index file is damaged rebuilds it from the segment
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And node 0's index of its oldest sealed segment is damaged
    And node 0 is started
    Then every acknowledged batch is readable from node 0
    And a scrub of node 0 finds no damaged batch

  @node
  Scenario: A node whose manifest is damaged in both slots refuses to start, and one slot alone is survived
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And node 0's MANIFEST is damaged in its first slot
    And node 0 is started
    Then every acknowledged batch is readable from node 0
    When node 0 is stopped
    And node 0's MANIFEST is damaged in both slots
    Then node 0 refuses to start, saying "both manifest slots are invalid"
