# `@node`: run against the one-node binary (ci.yml, `acceptance`: LEADER0_NODE_BIN=leader0-node-single).
@node @owned
Feature: One node runs an owned stream's owner by itself
  A node with no cluster runs each owned stream's owner on its own copy of the stream
  (crates/models/src/owned_local.rs): a claim is answered once its fence is on disk, a claim
  at or below the fence is refused, each event takes the stream's next number, and a delete
  ends the stream for every owner that claimed it before. The node keeps its owners in memory:
  restarted, it answers a claim it held before "claim again", or "fenced" if a newer claim took
  the stream over, and the owner claims again.

  Scenario: An owner's events and its fence outlast a restart of the node
    Given a 1-node cluster with 1 MiB segments
    When owner "first" takes stream "session-1" over
    And owner "first" appends 4 events to stream "session-1"
    And node 0 is killed and restarted
    And owner "first" appends 2 events to stream "session-1"
    Then owner "first" reads every acknowledged event of stream "session-1" at its number, 6 of them

  Scenario: A superseded owner is refused at its next batch, across a restart of the node
    Given a 1-node cluster with 1 MiB segments
    When owner "first" takes stream "session-2" over
    And owner "first" appends 3 events to stream "session-2"
    And owner "second" takes stream "session-2" over
    Then owner "first"'s next append to stream "session-2" is refused, as another owner took over
    When node 0 is killed and restarted
    Then owner "first"'s next append to stream "session-2" is refused, as another owner took over
    When owner "second" appends 2 events to stream "session-2"
    Then owner "second" reads every acknowledged event of stream "session-2" at its number, 5 of them

  Scenario: An append at a number other than the stream's next is refused, and stores nothing
    Given a 1-node cluster with 1 MiB segments
    When owner "first" takes stream "session-3" over
    And owner "first" appends 3 events to stream "session-3"
    Then owner "first"'s batch sent again at number 1 of stream "session-3" is refused, as the stream's next number is 3
    And owner "first"'s batch sent at number 4 of stream "session-3" is refused, as the stream's next number is 3
    And owner "first" reads every acknowledged event of stream "session-3" at its number, 3 of them

  Scenario: A delete ends the stream for its owner, across a restart, and its name starts again at 0
    Given a 1-node cluster with 1 MiB segments
    When owner "first" takes stream "session-4" over
    And owner "first" appends 3 events to stream "session-4"
    And stream "session-4" is deleted through node 0
    Then owner "first"'s next append to stream "session-4" is refused, as the stream is deleted
    When node 0 is killed and restarted
    Then owner "first"'s next append to stream "session-4" is refused, as the stream is deleted
    When owner "second" takes stream "session-4" over
    Then owner "second" reads every acknowledged event of stream "session-4" at its number, 0 of them
    When owner "second" appends 2 events to stream "session-4"
    Then owner "second" reads every acknowledged event of stream "session-4" at its number, 2 of them

  Scenario: The node killed between a claim's promise and its answer: the claim sent again at its epoch is never answered twice
    A claim the node promised and was killed before it answered keeps its fence: the same
    claim sent again, at its epoch, is refused once the node is back, and the client claims
    at a newer one. One answered is never answered again.
    Given a 1-node cluster with 1 MiB segments
    When owner "first" takes stream "session-5" over
    And owner "first" appends 3 events to stream "session-5"
    And node 0 is killed 6 times while owner "second" takes stream "session-5" over through it, each claim sent again at its epoch once the node is back
    Then owner "first"'s next append to stream "session-5" is refused, as another owner took over
    When owner "second" takes stream "session-5" over
    And owner "second" appends 2 events to stream "session-5"
    Then owner "second" reads every acknowledged event of stream "session-5" at its number, 5 of them

  Scenario: A stream a plain writer wrote is no owner's to claim, and the writer writes on
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 3 batches of 100 bytes to stream "session-6" with 1 copy
    Then owner "first" taking stream "session-6" over through node 0 is refused, as a writer wrote it
    When the writer appends 3 more batches
    Then owner "first" taking stream "session-6" over through node 0 is refused, as a writer wrote it
