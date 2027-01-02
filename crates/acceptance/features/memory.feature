@memory
Feature: A node stays within its memory, whatever is asked of it
  Each scenario runs real nodes under a hard memory limit (a cgroup: past it the kernel kills
  the node) and says what the node is expected to do instead of growing: put what it holds on
  disk, make the sender wait, or refuse. It ends with the same check: no node was killed or
  exited, every node answers, and no node's resident memory peaked over the stated bound.
  docs/MEMORY.md has what each of these grows with and the sizes they were run at.

  @core
  Scenario: Many streams of one batch each leave RAM for disk and come back when read
    Expected: the streams' records are summaries on disk once their segment is sealed, a read
    brings one back, and the streams in RAM stay near `hot_streams_bytes` although no
    retention pass runs meanwhile.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and:
      | tail_cache_bytes      | 4194304 |
      | retention_interval_ms | 3600000 |
    When 20000 streams named "m/" each get a batch of 100 bytes with 1 copy, 512 in flight
    Then node 0 holds at least 15000 streams only on disk
    And 5000 of those streams, read in random order from node 0, each hold their batch
    And node 0 takes no transparent huge pages, whatever the host's setting
    And no node was killed or exited, every node answers, and no node's memory passed 128 MiB

  @core
  Scenario: An event-time read of a stream larger than the node's memory
    Expected: the read keeps only the events it answers with, so it costs its answer, not the
    stream. (Before: it decoded the whole stream, and one read killed the node.) The bound is over
    the appends' peak: a cell frees a batch on another thread than allocated it, and its allocator
    holds what was freed for 250 ms (giving it back after 10 ms cost ~14% of the CPU of an append).
    Measured at 83 to 103 MiB in a debug build.
    Given a 1-node cluster of nodes limited to 128 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 200 batches of 1024 KiB to stream "big", 4 in flight
    Then an event-time read of stream "big" for 10 events is answered with at most that many, or refused
    And no node was killed or exited, every node answers, and no node's memory passed 120 MiB

  # A cell stops reading its clients once it has 64 MiB of appends in hand (`IN_HAND`, not `inflight_bytes`,
  # which it refuses as the mesh's). Without a cgroup to read a limit from, what it may hold is the 8 frames
  # its connections have begun (63 MiB), 64 MiB in hand and the batch that passes it (72), and those
  # as the log's entries (72): 207 MiB. The rest to 320 is for what was freed in the last 250 ms, which
  # the allocator has still. Measured at 239 to 267; under the cgroup, where it lets fewer frames begin, 209 to 256.
  @core
  Scenario: More bytes of appends in flight than the node's memory
    Expected: the node reads its connections only while the requests it holds are within
    its bound, so the senders wait and every append is acknowledged. (Before: 16,384
    appends in flight whatever their size.)
    Given a 1-node cluster of nodes limited to 384 MiB of memory each, with 32 MiB segments and:
      | tail_cache_bytes | 4194304  |
    When 8 connections each append 12 batches of 8000 KiB to stream "big", 12 in flight
    Then no node was killed or exited, every node answers, and no node's memory passed 320 MiB

  @core
  Scenario: Compressed batches that decompress to a thousand times their size
    Expected: the node decompresses a client's lz4 block once before it acknowledges it, and
    charges the block's raw length against `inflight_bytes` first, so blocks of zeros of
    ~130 KiB each that decompress to 32 MiB cost the budget, not a decompression on every
    worker thread at once; and the buffer goes back to the system once freed, not kept by each
    thread's arena (the Community node's glibc malloc, `large_blocks_back_at_once`). (Before:
    each was charged its ~130 KiB frame: 137 MiB on 4 cores, and the Community node 155 after
    the charge until its arenas let go, 65 since. The clustered node peaks at 79 in CI, 102 to
    108 on 4 cores under a cgroup.)
    Given a 1-node cluster of nodes limited to 384 MiB of memory each, with 32 MiB segments and:
      | tail_cache_bytes | 4194304  |
    When 16 connections each append 8 lz4 blocks of zeros of 32000 KiB to stream "big", 8 in flight
    Then no node was killed or exited, every node answers, and no node's memory passed 124 MiB

  @core
  Scenario: Readers that open every feed a connection may carry and stop reading
    Expected: a feed reads ahead only once its connection has room for it, so a connection that
    takes nothing costs what it may queue (`CONN_OUT_BYTES`, 64 MiB), not a read-ahead per
    feed. (Before: 1,024 feeds held 1 GiB a connection.)
    Given a 1-node cluster of nodes limited to 384 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 100 batches of 1024 KiB to stream "big", 4 in flight
    And 2 connections each open 1024 live feeds of stream "big" from the start and stop reading
    And 3 seconds pass
    Then no node was killed or exited, every node answers, and no node's memory passed 256 MiB

  @core
  Scenario: Hostile frames and requests
    Expected: a frame over the limit is refused on its length; a first frame over what a hello
    needs is refused before anyone has shown a token; a read that asks for everything and a
    fetch of very many ids are answered within a frame; a cursor and a position of more
    writers than a cursor may name are refused.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 40 batches of 1024 KiB to stream "big", 4 in flight
    And 100 connections each claim a frame of 4095 MiB, send 0 KiB of it and stay open
    And 100 connections each claim a frame of 16 MiB, send 15000 KiB of it and stay open
    And a client asks for all of stream "big" in one read
    And a client reads stream "big" from a cursor of 100000 writers
    And a client fetches 100000 batches of stream "big" by id in one request
    And a client commits a position of 100000 writers on stream "big"
    Then the node refused 2 of those requests
    And no node was killed or exited, every node answers, and no node's memory passed 160 MiB

  @core
  Scenario: Reader groups' positions in streams of many names stay within the node's bound
    Expected: the positions of the streams of one name have a bound, and so have those of all
    names together, which a token of the empty prefix (the cluster's) reaches: a commit that would
    start one more past it is refused, saying so, and the node holds what it took. 8 names of 40
    positions of some 670 KiB each (as the node counts them) are some 210 MiB, past the 128 MiB
    of all names, where each name's 27 MiB is under its own 32 MiB. (Before: all were taken, and
    the node was killed at its limit.) A debug build peaked at 784 MiB: the entries of the
    commits are in its log too, and a position takes more than the node counts of it.
    Given a 1-node cluster of nodes limited to 1024 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When a client commits positions of 4096 writers under 40 groups to each of 8 streams, each of a name of its own
    Then the node took at least 190 and refused at least 100 of those requests
    And no node was killed or exited, every node answers, and no node's memory passed 896 MiB

  @core
  Scenario: A log at its cap, under writers that restart, holds its memory
    Expected: once the log is at `retention_bytes`, every pass drops the oldest segment and
    keeps what stream "slow" still retains in it, and a writer that restarts begins new writer
    logs. What the node retains is then flat, and so is its memory. After a restart too, what
    retention took is still refused, not stored again: its writer's later starts closed that
    epoch (the CursorBound model in crates/models/src/cursor.rs).
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and 4 MiB retention and:
      | dedup_window_ms | 300000 |
      | tail_cache_bytes      | 4194304                              |
      | retention_interval_ms | 200                                  |
      | streams               | {"slow": {"retention_bytes": 65536}} |
    When 4 writers that start 30 times each append, at every start, 20 batches of 16 KiB to stream "fast" and 20 batches of 100 bytes to stream "slow"
    Then the first batch of writer 0's first start to stream "slow" of 100 bytes, sent again, is refused
    When node 0 is killed and restarted
    Then the first batch of writer 0's first start to stream "slow" of 100 bytes, sent again, is refused
    And no node was killed or exited, every node answers, and no node's memory passed 96 MiB

  @core
  Scenario: Dedup ids on many streams stay within the cross-stream cap
    Expected: past `dedup_max_total_entries` every stream's window shortens, as one stream's does
    at its own cap, and a map the cap empties gives its room back. Before the cap every stream
    kept its ids for the whole window (docs/MEMORY.md, dedup's row), and these 8 million ids took
    the node past its limit. The cap is named here because a runner without root has no cgroup
    for the node to read; under one, unset, it is an eighth of the limit (about 1.2 million ids
    at 256 MiB: the memory plan, `props_config`).
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | dedup_window_ms         | 600000  |
      | dedup_max_total_entries | 1200000 |
      | tail_cache_bytes        | 4194304 |
    When 4000 streams named "d/" each get 2000 events with dedup ids of their own, 256 in flight
    Then node 0's metrics count at most 2000000 dedup ids
    And no node was killed or exited, every node answers, and no node's memory passed 192 MiB

  @core
  Scenario: Dedup ids past the cross-stream cap within one second stay within it
    Expected: the cap holds after every batch, the current second's ids too: past it, once
    only that second's are left, the largest streams' indexes go whole. Before, a second's
    ids were kept whatever the cap, and a node that takes more ids a second than its cap
    (a release build at this scenario's size above: 3.5 to 4.9 million against 1.2 million)
    kept them all. A cap a debug build passes in a second makes the same case on every
    pull request; what the cap drops of the second is counted on `/metrics`, as dedup ids
    are best effort past it.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | dedup_window_ms         | 600000 |
      | dedup_max_total_entries | 20000  |
    When 200 streams named "d/" each get 2000 events with dedup ids of their own, 256 in flight
    Then node 0's metrics count at most 20000 dedup ids
    And node 0's metrics say the cap dropped dedup ids of the current second
    And no node was killed or exited, every node answers, and no node's memory passed 192 MiB

  @stress @core
  Scenario: 500,000 streams, a tenth of them written, killed under a class
    Expected: the node of docs/proposals/500k-streams.md, without its feeds: more streams than its
    budget keeps in RAM, 50,000 of them each written about every 10 s and quiet ones that wake. A
    kill loses no acknowledged append of any of them, and neither the load nor the restart takes
    it past its memory.
    Given a 1-node cluster of nodes limited to 2048 MiB of memory each, with 64 MiB segments and:
      | streams | {"m/*": {"retention_ms": 604800000}} |
    When 500000 streams named "m/" each get a batch of 200 bytes with 1 copy, 1024 in flight
    And 50000 of those streams get 5000 batches a second between them for 30 seconds, 1 in 100 to a quiet one
    And node 0 is killed and restarted
    Then every one of those streams ends on node 0 where its last append was acknowledged
    And 50000 of those streams, read in random order from node 0, each hold every batch acknowledged
    And no node was killed or exited, every node answers, and no node's memory passed 1024 MiB

  # A cell holds a batch past a gap unacknowledged (at most 1,024 a writer log): the step sends a run of
  # a thousand backwards, all in flight, and each run's first fills its gap.
  @stress @core
  Scenario: Writers that append out of order while live feeds follow them
    Expected: a batch past a gap is held once, unacknowledged, until the gap is filled, and no
    live feed of the stream holds a copy of it. Every append is acknowledged in the end. (Before: every feed held every
    batch: 240 MB behind gaps and 4 feeds took the node to 987 MiB.)
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connections each open 4 live feeds of stream "gaps" from now and stop reading
    And 8 writers each append 3000 batches of 10000 bytes to stream "gaps", the last sequence first
    Then no node was killed or exited, every node answers, and no node's memory passed 192 MiB

  @stress @core
  Scenario: Large batches in flight on many connections
    Expected: as the scenario above, at 8 GiB of appends in flight against 512 MiB.
    Given a 1-node cluster of nodes limited to 512 MiB of memory each, with 64 MiB segments and 2048 MiB retention and:
      | tail_cache_bytes | 4194304  |
    When 16 connections each append 64 batches of 8000 KiB to stream "big", 64 in flight
    Then no node was killed or exited, every node answers, and no node's memory passed 100 MiB

  @stress @core
  Scenario: Many connections of stalled feeds and reads
    Expected: 64 MiB a connection at most, whatever it asked for.
    Given a 1-node cluster of nodes limited to 1024 MiB of memory each, with 16 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 300 batches of 1024 KiB to stream "big", 4 in flight
    And 8 connections each open 1024 live feeds of stream "big" from the start and stop reading
    And 10 seconds pass
    Then no node was killed or exited, every node answers, and no node's memory passed 768 MiB

  @stress
  @cluster
  Scenario: A replaced node pulls everything, under retention and the cleaner, then a restart
    Expected: repair follows the peer's log a page at a time, and the streams it wakes on the
    peer and stores on the new node leave RAM between passes; the node cap drops segments
    while the cleaner copies forward what the class's streams retain, and the streams it
    copies for leave RAM within its pass. (Before: the pass held all 200,000: 830 MiB.)
    Given a 3-node cluster of nodes limited to 1024 MiB of memory each, with 8 MiB segments and 256 MiB retention and:
      | dedup_window_ms | 300000 |
      | streams           | {"m/*": {"retention_bytes": 1000000}} |
    When 200000 streams named "m/" each get a batch of 200 bytes with 2 copies, 2048 in flight
    And 1 connection each append 400 batches of 1024 KiB to stream "big", 4 in flight
    And node 2 is replaced by an empty one
    And repair on node 2 has nothing left to pull
    Then 20000 of those streams, read in random order from node 2, each hold their batch
    When node 0 is killed and restarted
    Then no node was killed or exited, every node answers, and no node's memory passed 768 MiB

  @stress @core
  Scenario: Frames that claim what they do not send, from many connections
    Expected: nothing is reserved for a frame over the limit, and a connection that has not
    said hello gets 64 KiB.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 2000 connections each claim a frame of 4095 MiB, send 0 KiB of it and stay open
    And 2000 connections each claim a frame of 16 MiB, send 15000 KiB of it and stay open
    Then no node was killed or exited, every node answers, and no node's memory passed 128 MiB

  @stress @core
  Scenario: Frames that a client that said hello claims and does not finish, from many connections
    Expected: the frame that a client begins is held for whole, by what it claims, of a bound of an
    eighth of the node's memory limit (and two frames at the least), before the rest of it is read: what
    does not fit waits its turn unread, so 200 connections each 15 MiB into a 16 MiB frame do not take
    the node's memory, and a frame that is not finished when it is due is closed. (Before: the bound
    was 1 GiB whatever the limit, and a node of 256 MiB was killed by the kernel.)
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 200 connections that said hello each claim a frame of 16 MiB, send 15000 KiB of it and stay open
    Then no node was killed or exited, every node answers, and no node's memory passed 160 MiB
