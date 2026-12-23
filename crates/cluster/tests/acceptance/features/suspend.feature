@suspend @cluster
Feature: An operator suspends the writes to a prefix of streams
  To copy a prefix's streams, move them or put them right, an operator needs them to stand
  still. `leader0-node suspend --prefix a/` ends once every node has said that it takes no more
  writes to those streams and has answered each one it took before; with `--reads` it stops
  their readers too. Writers are answered to ask again, so they go on where they were once
  `leader0-node resume --prefix a/` lifts it. It holds until then, whatever restarts.

  Scenario: Once the command ends nothing more is stored, and no acknowledged batch is lost
    Given a 3-node cluster with 4 MiB segments, where the nodes keep the control plane
    When a writer appends 20 batches of 1000 bytes to stream "a/s" with 2 copies
    And the operator suspends the writes to prefix "a/" while the writer appends
    And a writer appends 5 batches of 1000 bytes to stream "b/s" with 2 copies
    And the operator resumes prefix "a/"
    And a writer appends 5 batches of 1000 bytes to stream "a/s" with 2 copies
    Then every writer's acknowledged batches are read once each from every node

  Scenario: A prefix stays suspended when every node is restarted
    Given a 3-node cluster with 4 MiB segments, where the nodes keep the control plane
    When a writer appends 5 batches of 1000 bytes to stream "a/s" with 2 copies
    And the operator suspends the writes to prefix "a/"
    And nodes 0, 1 and 2 are killed
    And nodes 0, 1 and 2 are started
    And 3 writers each send stream "a/s" a batch with 2 copies that is not acknowledged
    And the operator resumes prefix "a/"
    And the writer appends 5 more batches
    Then every writer's acknowledged batches are read once each from every node

  Scenario: The command waits for a node that is down, which may still hold a write it took
    Given a 3-node cluster with 4 MiB segments, where the nodes keep the control plane
    When a writer appends 5 batches of 1000 bytes to stream "a/s" with 2 copies
    And node 2 is killed
    And the operator suspends the writes to prefix "a/", which waits until node 2 is started

  Scenario: An open feed ends when its stream's reads are suspended too
    Given a 3-node cluster with 4 MiB segments, where the nodes keep the control plane
    When a writer appends 5 batches of 1000 bytes to stream "a/s" with 2 copies
    And a reader tails stream "a/s" from its start through node 0
    And the operator suspends the reads and writes to prefix "a/"
    Then the reader's tail ends, and says the stream is suspended

  # An operator whose host died does not know how far it got. Suspending again would stop clients
  # that are back, and a command of the lost run may still arrive.
  Scenario: An operator goes on from a run that died, and stops nobody whom that run let back in
    Given a 3-node cluster with 4 MiB segments, where the nodes keep the control plane
    When a writer appends 5 batches of 1000 bytes to stream "a/s" with 2 copies
    And the operator suspends the writes to prefix "a/"
    Then the operator takes over the suspension of prefix "a/", which is suspended
    When 3 writers each send stream "a/s" a batch with 2 copies that is not acknowledged
    And the operator resumes prefix "a/"
    Then the operator takes over the suspension of prefix "a/", which had been lifted
    When the writer appends 5 more batches
    Then every writer's acknowledged batches are read once each from every node
