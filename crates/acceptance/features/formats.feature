@formats @core
Feature: A node refuses data of another format than it reads, before it writes anything
  A release that changes a format bumps its version. A node rolled back onto a log
  a newer release wrote, or sent a batch of a newer format, refuses it and says so: which file,
  its format, and the one the node reads, not that it is damaged. It writes nothing on the way,
  so the operator rolls forward again and loses nothing. (the design notes, delivery
  step 2.)

  Scenario Outline: A node refuses to start on a log of a newer format, and changes nothing in its data directory
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 300 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And node 0's <file> is rewritten as format <newer>, under a valid checksum
    Then node 0 refuses to start, saying "<said>", and writes nothing in its data directory
    When node 0's <file> is rewritten as format <reads>, under a valid checksum
    And node 0 is started
    Then every acknowledged batch is readable from node 0

    # (a segment is of format 3, each record with its batch's 64-bit identity; a MANIFEST of
    # format 3 says a write-caching log's active segment is written so, and a log without
    # caching writes 2)
    Examples:
      | file          | newer | reads | said                                            |
      | MANIFEST      | 4     | 2     | MANIFEST is format 4: this node reads format 3  |
      | first segment | 4     | 3     | segment 1 is format 4: this node reads format 3 |

  # This release reads only its own formats: a data directory of a release before it (a segment
  # of format 1 or 2, a MANIFEST of format 1) is refused by name, saying what the operator does,
  # and nothing in it is written: it is never read as damage, nor truncated.
  Scenario Outline: A node refuses to start on a log of a release before, and changes nothing in its data directory
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 300 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And node 0's <file> is rewritten as format <older>, under a valid checksum
    Then node 0 refuses to start, saying "<said>", and writes nothing in its data directory
    When node 0's <file> is rewritten as format <reads>, under a valid checksum
    And node 0 is started
    Then every acknowledged batch is readable from node 0

    Examples:
      | file          | older | reads | said                                                                                       |
      | MANIFEST      | 1     | 2     | MANIFEST is format 1: this release reads only formats 2 and 3                              |
      | first segment | 1     | 3     | segment 1 is format 1: this release reads only format 3                                    |
      | first segment | 2     | 3     | segment 1 is format 2: this release reads only format 3 (a release before it wrote it): start on an empty data directory |

  Scenario: A node refuses a batch of a newer format and stores nothing of it
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 10 batches of 1000 bytes with 1 copy
    Then a batch of a newer format under a valid checksum is refused by node 0, which stores nothing of it
    And every acknowledged batch is readable from node 0

  # an earlier change (crates/models/src/identity.rs): a batch's identity is 64 bits. Four bytes of a batch
  # forge its 32-bit CRC to anything, and a writer's retry of other bytes under the batch's id
  # with the same CRC was taken for the batch itself. It is a conflict, before a restart and
  # after it (the node reads the identity it stored back from its log); the batch itself, sent
  # again, is a retry: acknowledged, and stored once.
  Scenario: Other bytes under a batch's id with the same CRC are a conflict, across a restart, and the batch again a retry
    Given a 1-node cluster with 1 MiB segments
    When a writer appends a batch to stream "s" through node 0
    Then node 0 refuses other bytes under the batch's id with the same CRC as a conflict
    And node 0 acknowledges the batch again as a retry
    When node 0 is killed and restarted
    Then node 0 refuses other bytes under the batch's id with the same CRC as a conflict
    And node 0 acknowledges the batch again as a retry
    And stream "s" holds 1 event on node 0

  # The log's files keep their format where only the batches in them changed theirs. A cell does
  # not look into its batches at its start: it serves them as stored, and a client's decoder
  # refuses each one, naming the format (a node of the old engine refused to start).
  Scenario Outline: A client is refused the batches of a log of another format, and reads them again once they are of the format a node reads
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 10 batches of 1000 bytes with 1 copy
    And node 0 is stopped
    And the first batch in node 0's log is rewritten as format <format>, under valid checksums
    And node 0 is started
    Then the first batch node 0 serves is refused by a client, saying "<said>"
    When node 0 is stopped
    And the first batch in node 0's log is rewritten as format 4, under valid checksums
    And node 0 is started
    Then every acknowledged batch is readable from node 0

    Examples:
      | format | said                                        |
      | 1      | batch format 1: this version reads format 4 |
      | 2      | batch format 2: this version reads format 4 |
      | 3      | batch format 3: this version reads format 4 |
      | 5      | bad batch magic                             |
