@storage
Feature: A node's log keeps every acknowledged batch through crashes, damage and retention
  An append is acknowledged only after its batch is on stable storage. A crash at any moment
  loses nothing acknowledged. A torn final write is truncated on restart; damage followed by
  later data stops the node instead of silently losing records. Retention bounds the log by
  dropping its oldest sealed segments, after copying forward what streams still retain in them
  under their own retention, and restarting scans only the active segment.

  @cluster
  Scenario: A batch whose payload does not read on one node: a reader gets it from another, or an error, never the batch after it alone
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "tail_cache_bytes" to 0 in node 0's config
    And node 0 is killed and restarted
    And a writer appends 2 batches of 2000 bytes to stream "s" with 3 copies
    And one byte of the first batch of stream "s" is changed in node 0's log
    Then a cursor read of stream "s" from node 0 gets both of its batches or an error
    And an SDK reader of stream "s" that asks node 0 first reads both of its events

  @node
  Scenario: A compressed batch whose block does not decompress is refused, not acknowledged and then unreadable
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 5 batches of 1000 bytes to stream "zipped-1" with 1 copy
    Then a client's compressed batch to stream "zipped-2" whose block does not decompress is refused by every node, and no node serves stream "zipped-2"
    And a cursor reads every batch of stream "zipped-1" from every node

  @node
  Scenario: A producer that compresses its batches with zstd is read by every reader, across a node's restart
    Expected: a producer set to zstd (`Producer::set_batch_codec`) stores its batches as PCZ7, which the
    node takes and serves as it does lz4's; one whose zstd block does not decompress is refused.
    Given a 1-node cluster with 1 MiB segments
    When the SDK sends events of 300, 40, 1 KiB to stream "zstd-1" as a chunked producer that compresses its batches with zstd
    And node 0 is killed and restarted
    Then a chunked SDK reader reads those events from stream "zstd-1", byte for byte
    And a client's zstd compressed batch to stream "zstd-2" whose block does not decompress is refused by every node, and no node serves stream "zstd-2"

  @community
  Scenario: A client's batch under the last epoch, or naming another batch's identity, is refused and not stored
    Given a 1-node cluster with 1 MiB segments
    Then a client's batch to stream "last-epoch" under the last epoch is refused by every node, and no node serves it
    And a client's batch to stream "forged" that names another batch's identity is refused by every node, and no node serves it
    When a writer appends 5 batches of 1000 bytes to stream "fine" with 1 copy
    Then a cursor reads every batch of stream "fine" from every node

  @community
  Scenario: A second node given a node's data directory refuses to start, and the first goes on
    Given a 1-node cluster with 4 MiB segments
    When a writer appends 200 batches of 2000 bytes with 1 copy
    Then a second node started on node 0's data directory exits within 30 seconds, saying "another node holds this data directory"
    When a writer appends 200 batches of 2000 bytes with 1 copy
    Then every acknowledged batch is readable from node 0

  # The log's manifest has room for 1,336 segments, and new writes are refused past 1,300: the
  # node goes on serving what it holds, and starts as often as it is asked to.
  # (@small_segments: 8 KiB segments, to fill the log in seconds. A node with an edition takes
  # segments of 1 MiB or more, `edition::LEAST_SEGMENT`: a suite of an edition's node leaves these out.)
  @node @small_segments
  Scenario: A node whose log is full of segments refuses appends, starts again with every batch, and takes appends once retention drops some
    Given a 1-node cluster with 1 MiB segments
    When the operator sets "segment_size" to 8192 in node 0's config
    And node 0 is killed and restarted
    And a writer appends 1 batches of 1000 bytes to stream "full" with 1 copy
    And the writer appends up to 9000 more batches, while they are acknowledged
    Then node 0 reports at least 1300 segments
    And node 0's log says "the log is full"
    And node 0 holds exactly the writer's acknowledged batches
    When node 0 is killed and restarted
    Then node 0 holds exactly the writer's acknowledged batches
    When the operator sets "retention_bytes" to 4194304 in node 0's config
    And node 0 is killed and restarted
    And retention has run on node 0
    And a writer appends 50 batches of 1000 bytes to stream "after" with 1 copy
    Then node 0 keeps at most 1000 segments
    And a cursor reads every batch of stream "after" from every node

  # A write that fails at a node once the batch is on its way to a peer fences the node, which
  # exits: a cluster's nodes refuse new writes before their logs are that full.
  @cluster @small_segments
  Scenario: The nodes of a cluster whose logs fill refuse appends and stay up, and take them once retention drops some
    Given a 2-node cluster with 1 MiB segments
    When the operator sets "segment_size" to 8192 in node 0's config
    And the operator sets "segment_size" to 8192 in node 1's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And a writer appends 1 batches of 1000 bytes to stream "full" with 2 copies
    And the writer appends up to 9000 more batches, while they are acknowledged
    Then node 0 reports at least 1300 segments
    And node 1 reports at least 1300 segments
    And node 0 holds exactly the writer's acknowledged batches
    And node 1 holds exactly the writer's acknowledged batches
    When the operator sets "retention_bytes" to 4194304 in node 0's config
    And the operator sets "retention_bytes" to 4194304 in node 1's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And retention has run on node 0
    And retention has run on node 1
    And a writer appends 50 batches of 1000 bytes to stream "after" with 2 copies
    Then node 0 keeps at most 1000 segments
    And node 1 keeps at most 1000 segments
    And a cursor reads every batch of stream "after" from every node

  @community
  Scenario: A node whose oldest segment no longer reads refuses to start, and drops none of its log
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And the header of node 0's oldest sealed segment is damaged
    Then node 0 refuses to start, saying "header does not match MANIFEST"

  @community
  Scenario: A node whose manifest lists its segments out of order refuses to start, and drops none of its log
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And node 0's MANIFEST lists its first two segments the other way round, under a valid checksum
    Then node 0 refuses to start, saying "MANIFEST: segment"

  @community
  Scenario: Acknowledged appends survive repeated SIGKILL
    Given a 1-node cluster with 4 MiB segments
    When a writer appends 3000 batches of 2000 bytes with 1 copy while node 0 is killed 4 times
    Then every acknowledged batch is readable from node 0

  @community
  Scenario: A writer alone is not held by the commit delay
    Given a 1-node cluster with 64 MiB segments
    When the operator sets "commit_delay_us" to 2000000 in node 0's config
    And the operator sets "commit_siblings" to 2 in node 0's config
    And node 0 is killed and restarted
    And 1 producers append batches of 100 bytes with 1 copies for 3 seconds, each trying node 0 first
    Then node 0's metrics count no wait of the commit delay

  @community
  Scenario: A restart scans only the active segment
    Given a 1-node cluster with 2 MiB segments
    When a writer appends 6000 batches of 2000 bytes with 1 copy
    And node 0 is killed and restarted
    Then node 0 reports at least 5 segments
    And node 0 recovered by scanning at most 2 MiB
    And every acknowledged batch is readable from node 0

  @community
  Scenario: Appends go on through a roll whose index write is held, and a kill then loses none of them
    Given a 1-node cluster with 4 MiB segments
    When a writer appends 1700 batches of 2000 bytes with 1 copy
    And the index write of node 0's active segment is held
    And the writer appends 600 more batches within 30 seconds
    Then node 0 has rolled past the segment whose index write is held
    When node 0 is killed and restarted
    Then every acknowledged batch is readable from node 0

  @community
  Scenario: Retention bounds the log and keeps the newest batches
    Given a 1-node cluster with 1 MiB segments and 3 MiB retention
    When a writer appends 4000 batches of 2000 bytes with 1 copy
    And retention has run on node 0
    Then node 0 keeps at most 6 segments
    And the newest 500 batches are readable from node 0
    And the oldest batch is gone from node 0

  @community
  Scenario: A reader whose position retention has passed reads on from the oldest batch kept
    Given a 1-node cluster with 1 MiB segments and 3 MiB retention
    When a writer appends 4000 batches of 2000 bytes with 1 copy
    And retention has run on node 0
    Then the oldest batch is gone from node 0
    And a reader that stood at the writer's first batch reads its newest 500 batches from node 0

  # A cursor reads a writer log only as far as it goes on without a gap, and stops at a gap until
  # it fills: a writer that left one has its later batches read by no reader. An operator
  # sees such a log, held at a gap for longer than the node's `gap_held_ms`, in
  # leader0_logs_held_at_gap, and sees it go once the gap fills.
  @community
  Scenario: A writer log held at a gap for long is counted in the metrics until its gap fills
    Given a 1-node cluster with 1 MiB segments, where a log held at a gap counts after a second
    When a writer of stream "gapped" sends its batch 5 with 1 copy
    Then within 10 seconds node 0's metrics count 1 writer log held at a gap
    When the writer of stream "gapped" sends its batches 0 to 4 late
    Then within 10 seconds node 0's metrics count 0 writer logs held at a gap

  # A batch the cap dropped is never taken again, though its stream was idle on disk as it went.
  @community
  Scenario: A batch the node cap dropped while its stream was idle is not taken again
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where idle streams leave RAM
    When a writer of stream "late" sends its batch 0 with 1 copy
    And the writer of stream "late" sends its batches 1 to 8 late
    And a writer appends 2000 batches of 1000 bytes with 1 copy
    Then node 0 holds every stream but the writer's only on disk
    When the writer appends 3000 more batches
    And retention has run on node 0
    Then the oldest batch is gone from node 0
    And node 0 serves no batch 8 of stream "late"
    And a retry of batch 8 of stream "late" is refused by node 0
    And node 0 serves no batch 8 of stream "late"

  # A writer's batches can land out of order (a repair, a late retry): its batch 9 in a segment
  # the cap drops, its batches 0 to 8 after it, but for 4, which never reached the node. The node
  # forgot 9 alone: a cursor reads what it holds of the rest and stops at 4, which a repair then
  # brings, idle on disk and across a restart too (the log keeps the ranges it dropped).
  @community
  Scenario: A cursor reads batches that landed late below the floor
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where idle streams leave RAM
    When a writer of stream "late" sends its batch 9 with 1 copy
    And a writer appends 2000 batches of 1000 bytes with 1 copy
    And the writer of stream "late" sends its batches 0 to 3 late
    And the writer of stream "late" sends its batches 5 to 8 late
    And the writer appends 1000 more batches
    Then node 0 holds every stream but the writer's only on disk
    When the writer appends 2000 more batches
    And retention has run on node 0
    Then the oldest batch is gone from node 0
    And node 0 serves no batch 9 of stream "late"
    And a cursor reads batches 0 to 3 of stream "late" from node 0
    When node 0 is killed and restarted
    Then a cursor reads batches 0 to 3 of stream "late" from node 0
    And a repair of batch 4 of stream "late" is acknowledged by node 0
    And a cursor reads batches 0 to 8 of stream "late" from node 0
    And a retry of batch 9 of stream "late" is refused by node 0

  # What a stream with a retention of its own keeps, the cap copies forward from the segments
  # it drops, while the stream is idle on disk as well: a cursor reads all of it, across a
  # restart too. (The case where it once failed is a pass that copied and never got to its
  # vacate, which no scenario can stage: `node::props_cleaner` covers it.)
  @community
  Scenario: The copies of an idle stream stay readable across the cap's drops and a restart
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "low" retains 1 MiB, where idle streams leave RAM
    When a writer appends 100 batches of 1000 bytes to stream "low" with 1 copy
    And a writer appends 6000 batches of 1000 bytes with 1 copy
    And retention has run on node 0
    Then node 0 holds every stream but the writer's only on disk
    And the oldest batch is gone from node 0
    And a cursor reads every batch of stream "low" from every node
    When node 0 is killed and restarted
    And the writer appends 6000 more batches
    And retention has run on node 0
    Then a cursor reads every batch of stream "low" from every node

  @community
  Scenario: A node whose streams retain half of its cap says nothing of it
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "low" retains 2 MiB
    Then the log of node 0 has no warning of what its streams retain

  @community
  Scenario: A torn final write is truncated and the node carries on
    Given a 1-node cluster with 4 MiB segments
    When a writer appends 200 batches of 2000 bytes with 1 copy
    And node 0 is stopped
    And a torn, unacknowledged write is left after the last record of node 0's active segment
    And node 0 is started
    Then node 0 holds exactly the writer's 200 batches
    And node 0's metrics count the bytes its recovery cut from the end of its log, and no record that still read
    And node 0's log says "recovery truncated the end of the log"
    When the writer appends 50 more batches
    Then every acknowledged batch is readable from node 0

  @community
  Scenario: Damage followed by later data stops the node
    Given a 1-node cluster with 4 MiB segments
    When a writer appends 200 batches of 2000 bytes with 1 copy
    And node 0 is stopped
    And an early record of node 0's active segment is damaged
    Then node 0 refuses to start, saying "corrupt"

  @stress @nightly @community
  Scenario: Acknowledged appends survive SIGKILL under sustained load
    Given a 1-node cluster with 8 MiB segments
    When a writer appends 30000 batches of 4000 bytes with 1 copy while node 0 is killed 20 times
    Then every acknowledged batch is readable from node 0

  # A spare segment is reserved, not filled. An operator who wants it written with zeros first says so.
  @community
  Scenario: A node told not to fallocate its spare segments writes them with zeros
    Given a 1-node cluster with 1 MiB segments
    When the operator sets "fallocate_spares" to false in node 0's config
    And node 0 is killed and restarted
    And a writer appends 400 batches of 4000 bytes with 1 copy
    Then node 0's metrics count spare segments written with zeros

  # A batch past a gap in its writer's log is held, unanswered, and read by no one till the gap fills. An
  # operator sees such a log, held for longer than `gap_held_ms`, in leader0_logs_held_at_gap.
  @cluster
  Scenario: In a cell, a writer log held at a gap for long is counted in the metrics until its gap fills
    Given a 1-node cluster with 1 MiB segments, where a log held at a gap counts after a second
    When the writer of stream "gapped" sends its batch 5 with 1 copy, and it is not acknowledged yet
    Then within 10 seconds node 0's metrics count 1 writer log held at a gap
    When the writer of stream "gapped" sends its batches 0 to 4 late
    Then within 10 seconds node 0's metrics count 0 writer logs held at a gap

  # A writer's batches sent out of order: those past a gap are held, across a restart too, and a cursor
  # reads up to the gap, and past it once it fills.
  @cluster
  Scenario: In a cell, a cursor reads batches sent out of order up to the gap, and past it once it fills
    Given a 1-node cluster with 1 MiB segments
    When a writer of stream "late" sends its batch 0 with 1 copy
    And the writer of stream "late" sends its batches 1 to 3 late
    And the writer of stream "late" sends its batch 5 with 1 copy, and it is not acknowledged yet
    Then a cursor reads batches 0 to 3 of stream "late" from node 0
    When node 0 is killed and restarted
    Then a cursor reads batches 0 to 3 of stream "late" from node 0
    And a repair of batch 4 of stream "late" is acknowledged by node 0
    And a cursor reads batches 0 to 5 of stream "late" from node 0

  @cluster
  Scenario: A cell's node says how far each phase of its recovery from its snapshot is
    Given a 1-node cluster with 1 MiB segments
    When 4 writers each append 1500 batches of 2000 bytes with 1 copies
    And the nodes log how far their recovery is every 1 ms
    And node 0 is killed and restarted
    Then node 0's log says how far each phase of its recovery from its snapshot was
    And every acknowledged batch is readable from node 0

  @cluster
  Scenario: A cell's node killed while it starts recovers from its snapshot, not from the start of its log
    Given a 1-node cluster with 1 MiB segments
    When 4 writers each append 1500 batches of 2000 bytes with 1 copies
    And retention has run on node 0
    And the nodes log how far their recovery is every 1000 ms
    And node 0 is killed 6 times while it starts
    And node 0 is started
    Then node 0's last start applied fewer than 3000 log entries past its snapshot
    And every acknowledged batch is readable from node 0

  @community
  Scenario: A node says at its start that its streams retain most of its cap
    Expected: what streams retain of a dropped segment is written again, so a node whose
    streams may retain more than half of its cap would rewrite more than it takes in, and cuts
    them instead. An operator who sizes it so is told at the start, with the share; one who
    does not is told nothing.
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "low" retains 3 MiB
    Then the log of node 0 warns that its streams may retain 75% of its cap

  @community
  Scenario: A node told to bound its copies copies forward no more than it takes in
    Expected: what a stream retains in the segments the cap drops is written again, and comes
    round to be written again. A stream that may retain most of the cap has the node rewrite
    its log many times over, its appends waiting behind the copies. An operator who sets
    `copy_ratio` to 1 has the node copy no more than it takes in, and a cap's worth, and cut
    the stream's oldest batches for the rest.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and 8 MiB retention and:
      | copy_ratio            | 1                                      |
      | retention_interval_ms | 20                                     |
      | streams               | {"slow": {"retention_bytes": 7340032}} |
    When 2 writers that start 120 times each append, at every start, 40 batches of 16 KiB to stream "fast" and 40 batches of 8192 bytes to stream "slow"
    Then node 0 has copied forward no more than it took in, and its cap cut stream "slow"

  @community
  Scenario: A node whose class of streams retains more than its copies allow says so when it first cuts one
    Expected: what a class of streams retains is not in the config (its streams and their
    rates are not known at the start), so the start says nothing of it. When the node first
    cuts a stream of the class short of its retention it says so in its log, once, with the
    class, and /metrics counts the cuts.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and 8 MiB retention and:
      | copy_ratio            | 1                                      |
      | retention_interval_ms | 20                                     |
      | streams               | {"slo*": {"retention_ms": 2592000000}} |
    When 2 writers that start 120 times each append, at every start, 40 batches of 16 KiB to stream "fast" and 40 batches of 8192 bytes to stream "slow"
    Then the log of node 0 has no warning of what its streams retain
    And node 0 has copied forward no more than it took in, and its cap cut stream "slo*"
    And the log of node 0 says once that it cut stream "slo*" short of its retention

  @community
  Scenario: A node whose streams retain more than its copies allow cuts them, with no copy_ratio set
    Expected: an operator who sets a stream's retention past half of the node's cap and sets
    no `copy_ratio` is told so at the start, and the node copies forward no more than it takes
    in, and a cap's worth: it cuts the stream's oldest batches instead, and says so in /metrics.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and 8 MiB retention and:
      | retention_interval_ms | 20                                     |
      | streams               | {"slow": {"retention_bytes": 7340032}} |
    When 2 writers that start 120 times each append, at every start, 40 batches of 16 KiB to stream "fast" and 40 batches of 8192 bytes to stream "slow"
    Then the log of node 0 warns that its streams may retain 88% of its cap
    And node 0 has copied forward no more than it took in, and its cap cut stream "slow"

  # Fsync per group (the default), the acks wait for each group's fsync, and a group over
  # zeros syncs cheaper than one over a fallocated extent, which it converts (-20% on
  # NVMe): a node whose config does not name the fill zero-fills its spares.
  @community
  Scenario: A node that fsyncs every group and whose config does not name the spare fill zero-fills its spares
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 400 batches of 4000 bytes with 1 copy
    Then node 0's metrics count spare segments written with zeros
