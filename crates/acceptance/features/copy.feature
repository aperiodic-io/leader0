@copy @cluster
Feature: An operator copies a prefix's streams into another cluster
  To move streams to another cluster, an operator copies them there with `leader0-node copy`,
  while they are written, and once more with their writes suspended (suspend.feature). The other
  cluster then has every acknowledged batch as it was, so writers and readers go on there where
  they were, and a batch sent again is the same batch.

  Scenario: Writers and readers go on in the other cluster where they were
    Given a 3-node cluster with 4 MiB segments, where the nodes keep the control plane
    And another cluster like it
    When a writer appends 40 batches of 1000 bytes to stream "a/s" with 2 copies
    And reader group "ui" commits a position in the writer's stream at batch 25 through node 1
    And the operator suspends the reads and writes to prefix "a/" in the other cluster
    And the operator copies prefix "a/" to the other cluster
    And the writer appends 20 more batches
    And the operator suspends the writes to prefix "a/"
    And the operator copies prefix "a/" to the other cluster
    And every node of the other cluster is killed and started
    And the operator resumes prefix "a/" in the other cluster
    And the clients go over to the other cluster
    Then a retry of batch 45 of stream "a/s" is acknowledged by node 1
    When the writer appends 10 more batches
    Then every writer's acknowledged batches are read once each from every node
    And a reader resuming from reader group "ui"'s position reads batches 25 to 69 of the writer's stream from node 1

  # Without the last copy's word of where the log begins, a reader of the other cluster would wait
  # for good for the batches that retention had taken.
  Scenario: A stream whose beginning retention took is read to its end in the other cluster
    Given a 3-node cluster with 1 MiB segments and 4 MiB retention, where the nodes keep the control plane
    And another cluster like it
    When a writer appends 1200 batches of 10000 bytes to stream "a/s" with 2 copies
    And retention has run on every node
    And the operator suspends the writes to prefix "a/"
    And the operator copies prefix "a/" to the other cluster
    And the clients go over to the other cluster
    And the writer appends 10 more batches
    Then every node is whole to the end of the writer's stream, and no longer holds its beginning

  # A node of the other cluster killed while the copy runs, which fails for it: the operator starts
  # it and runs the copy again, which goes on from what the other cluster has, and no acknowledged batch is lost.
  Scenario: A copy that a node's death cut short is run again, and the other cluster has every acknowledged batch
    Given a 3-node cluster with 4 MiB segments, where the nodes keep the control plane
    And another cluster like it
    When a writer appends 2000 batches of 10000 bytes to stream "a/s" with 2 copies
    And the operator suspends the reads and writes to prefix "a/" in the other cluster
    And the operator suspends the writes to prefix "a/"
    And node 2 of the other cluster is killed during a copy of prefix "a/" there
    And node 2 of the other cluster is started
    And the operator copies prefix "a/" to the other cluster
    And the operator resumes prefix "a/" in the other cluster
    And the clients go over to the other cluster
    Then every writer's acknowledged batches are read once each from every node
