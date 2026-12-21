@storage
Feature: A batch larger than a node's segments is refused at once, and the node stays up
  A batch is capped at 8 MiB, and a node's segment holds what its `segment_size` says, less
  its header. A batch within the cap that no segment holds cannot be stored. The client is
  told so at once (a refusal: nothing of it is stored), rather than an unknown outcome it
  retries until its deadline, and the node does not fence itself over it. (This is
  what turned the nightly harness's `disk-full` and `compaction-under-load` red: 8 MiB
  batches on 8 MiB segments, and the node that took one exited.)

  # A larger `segment_size` after a restart: the old, smaller, empty active segment grows for
  # the first batch it cannot hold. Rolled, it was a sealed segment with no record where the
  # next one starts: read by its start, the next one was taken for it, and the node lost the
  # batches of that one once they left RAM, across restarts too, though all were on disk.
  @node
  Scenario: A node restarted with larger segments keeps every batch it takes after
    Given a 1-node cluster with 1 MiB segments
    When every node is stopped and started again with 2 MiB segments
    And a writer appends 3 batches of 1100000 bytes with 1 copy
    Then within 10 seconds node 0 holds 1 batch in RAM
    And every acknowledged batch is readable from node 0
    When every node is stopped and started again with 2 MiB segments
    Then every acknowledged batch is readable from node 0
