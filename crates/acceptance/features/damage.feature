@damage @storage
Feature: One node's damaged files are detected and repaired from the healthy majority, and two damaged nodes refuse loudly
  A disk can tear the end of a node's log, hand back a file shorter than it was, or flip bytes
  of its segments, indexes, manifest and streams database (the faults Jepsen's analysis of NATS
  JetStream used: one node of three, then two). The node that reads it must say so and not
  serve it: a torn final group is cut and nothing before it; damage followed by a later group
  stops the node; an operator replaces the copy (a node's data directory emptied) and repair
  fills it from its peers. No acknowledged batch is lost or changed on the way, and with two of
  three copies damaged the stream's writes are refused, never acknowledged short.

  # (node 1 runs no retention pass, which would checkpoint past the record: its one checkpoint
  # is its start's, before the writer's batches, so the cut record is past it, as a crash's torn
  # write is. Node 1 follows: a node that led is not known to the next leader by what it had, and
  # takes a lost last record again as after any torn write. The leader that heard node 1 has its
  # record ends it, though it lost touch with it while it was down, and would have filled it from
  # where its log ends: `Core::keeps_match`)
  @cluster
  Scenario Outline: A final record the disk kept to byte <kept> is cut, and the node that lost what it said it had is replaced
    Given a 3-node cluster with 1 MiB segments
    When the operator sets "retention_interval_ms" to 3600000 in node 1's config
    And node 1 is killed and restarted
    And node 1 does not lead
    And a writer appends 600 batches of 4000 bytes with 3 copies
    And the node that leads and its term are noted
    And node 1 is stopped
    And node 1's active segment is cut <kept> bytes into its last record
    And node 1 is started
    Then node 1's log says "recovery truncated the end of the log"
    And node 1 exits with status 70 within 30 seconds, saying "its disk lost what it had synced", while the noted node leads in its term; and otherwise holds every acknowledged batch again
    When node 1's data directory is wiped
    And node 1 is started
    And repair has run on every node
    Then every acknowledged batch is readable from node 1
    And every acknowledged batch is readable from node 0
    And every acknowledged batch is readable from node 2
    And node 1 holds exactly the writer's 600 batches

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

  # A disk that loses records it synced leaves a log that reads as one that ends early. The
  # node's snapshot, or what it told its leader it has, says how far the log reached: a log that
  # ends before that is refused while the leader that heard it still leads. A leader of a later
  # term has not heard it: it fills the node from where its log ends, as a node behind, and the
  # node runs on with every acknowledged batch (docs/ARCHITECTURE.md's known
  # limit of a disk that lost what it synced). On a busy runner a leader may be elected while node 1 is down: the step holds the
  # node to the promise of the leader there is.
  @cluster
  Scenario: Acknowledged records the disk lost off the end of a node's log are refused, and a replaced copy is filled from its peers
    Given a 3-node cluster with 1 MiB segments
    When node 1 does not lead
    And a writer appends 600 batches of 4000 bytes with 3 copies
    And the node that leads and its term are noted
    And node 1 is stopped
    And node 1 is started
    And node 1 is stopped
    And node 1's active segment loses its last 20 records
    And node 1 is started
    Then node 1 exits with status 70 within 30 seconds, saying "its disk lost what it had synced", while the noted node leads in its term; and otherwise holds every acknowledged batch again
    When node 1's data directory is wiped
    And node 1 is started
    And repair has run on every node
    Then every acknowledged batch is readable from node 1
    And node 1 holds exactly the writer's 600 batches
    When the writer appends 50 more batches
    Then every acknowledged batch is readable from node 1

  @cluster
  Scenario: A node whose disk lost what it synced, met by a leader of a later term, is filled again from where its log ends and runs on
    Given a 3-node cluster with 1 MiB segments
    When node 1 does not lead
    And a writer appends 600 batches of 4000 bytes with 3 copies
    And node 1 is stopped
    And node 1 is started
    And node 1 is stopped
    And node 1's active segment loses its last 20 records
    And the node that leads is killed and restarted, and a node leads again
    And node 1 is started
    Then within 30 seconds node 1 holds every acknowledged batch
    And node 1 runs
    When the writer appends 50 more batches
    Then every acknowledged batch is readable from node 1

  @cluster
  Scenario: A node whose active segment is damaged before later records refuses to start, and a replaced copy is filled from its peers
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 3 copies
    And node 1 is stopped
    And an early record of node 1's active segment is damaged
    Then node 1 refuses to start, saying "corrupt"
    And every acknowledged batch is readable from node 0
    And every acknowledged batch is readable from node 2
    When node 1's data directory is wiped
    And node 1 is started
    And repair has run on every node
    Then every acknowledged batch is readable from node 1
    And node 1 holds exactly the writer's 600 batches

  # (the start reads a sealed segment's index, not the segment, a vote's record too: a sealed
  # segment cut short is found by the reads of it, which take each batch from a peer, and by a
  # scrub, as for a record damaged in it: features/scrub.feature. What no read comes upon, an
  # entry of no batch that an election or a change of members wrote past the cut, the first
  # scrub restores; a second finds nothing)
  @cluster
  Scenario: A node whose oldest sealed segment is cut short serves what it lost from its peers, and a scrub restores it
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 3 copies
    And node 1 is stopped
    And node 1's oldest sealed segment is cut short in the middle of a record
    And node 1 is started
    Then every acknowledged batch is readable from node 1
    And node 1's log says "a peer is asked for it"
    And a scrub of node 1 restores every damaged entry it finds
    And a scrub of node 1 finds no damaged batch

  @node
  Scenario: A node whose sealed segment's index file is damaged rebuilds it from the segment
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And node 0's index of its oldest sealed segment is damaged
    And node 0 is started
    Then every acknowledged batch is readable from node 0
    And a scrub of node 0 finds no damaged batch

  # (a running node answers from its table in memory: it reads no index file)
  @node
  Scenario Outline: A consumer of a node whose index is <damage> while it runs reads on, and seeks by time to the first batch
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0's index of its oldest sealed segment is <damage> while it runs
    Then with no restart a consumer that reads from the start on node 0 is given the first batch
    And with no restart a consumer that seeks to the first batch by time on node 0 starts at the first batch

    Examples:
      | damage  |
      | emptied |
      | zeroed  |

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

  @cluster
  Scenario: Two nodes of three damaged: both refuse, the third serves what it holds, and a write is refused, not acknowledged short
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 3 copies
    And node 1 is stopped
    And node 2 is stopped
    And an early record of node 1's active segment is damaged
    And an early record of node 2's active segment is damaged
    Then node 1 refuses to start, saying "corrupt"
    And node 2 refuses to start, saying "corrupt"
    And every acknowledged batch is readable from node 0
    When 1 writers each send stream "after-damage" a batch with 3 copies that is not acknowledged
    # (two of three disks emptied are no majority to take them in: the operator's way on is
    # `leader0-node form` of the node that is left)
    When node 1's data directory is wiped
    And node 2's data directory is wiped
    And node 1 is started
    And node 2 is started
    Then node 1's log says "waits for a leader" within 30 seconds
    And node 0's log says "data directory was emptied" within 30 seconds

  # (put at the end for it, the consumer would go past every batch it was never given)
  @node
  Scenario: A consumer that seeks by time on a node that cannot read its index is told so, and is placed once the node has rebuilt it
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0's index of its oldest sealed segment is emptied while it runs
    Then a consumer that seeks to the first batch by time on node 0 is refused, saying "reading"
    And with no restart a consumer that seeks to the first batch by time on node 0 starts at the first batch

  @node
  Scenario Outline: A consumer of a node whose index is <damage> is given an error, not an end, and reads on once the node has rebuilt it
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0's index of its oldest sealed segment is <damage> while it runs
    Then a consumer that reads from the start on node 0 is given an error, not an end
    And with no restart a consumer that reads from the start on node 0 is given the first batch

    Examples:
      | damage  |
      | emptied |
      | zeroed  |
