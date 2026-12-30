@storage
Feature: A reader catching up does not hold back the live feeds
  A reader far behind (a consumer started late, replaying a stream from its start) reads its
  backlog from the node's absorbed segments, a megabyte an answer, as fast as answers come. The
  node reads and encodes those answers on a thread of their own, not on the one that serves its
  live feeds and its appends: the live feeds keep their latency while the reader catches up.

  That thread needs a core to run on. With two cores for the node and this scenario's clients
  (a CI runner) a live batch takes about a millisecond longer while the reader runs (3.3 ms
  longer with the reads on the feeds' thread); with one core the two threads share it, and a
  live batch takes about 7 ms longer either way.
  A runner's noise is as large, so for the first scenario's reads a node test fails on their
  read and encode both made there (`a_cursor_read_is_read_off_the_thread_that_serves`), and
  here the latency is held to its bound.

  A follower far behind reads its feed on the node's own threads, and on a runner whose cores
  are taken the live batches wait for a core while it reads (tens of milliseconds at the 99th
  percentile). What it must not do is hold the node: no read of it holds the node's store,
  which every append and every feed's read waits for, for long. The node's metrics say how long
  each place in the code held it, and the third scenario holds those to 50 ms.

  @core
  Scenario: A live feed keeps its latency while a reader replays a backlog from its start
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 20000 batches of 4000 bytes to stream "history" with 1 copy
    And a client follows stream "live" with one feed
    Then batches appended to the followed stream for 3 seconds reach the feed, 99 of every 100 within 250 milliseconds
    When a reader reads stream "history" from its start, over and over
    Then batches appended to the followed stream for 5 seconds reach the feed, 99 of every 100 within 250 milliseconds, and half of them within 2 times as long as before the reader or 2000 microseconds longer, whichever is more

  @core
  Scenario: A live feed keeps its latency while another follower reads a stream far behind its end
    Given a 1-node cluster with 64 MiB segments
    When another client follows stream "history" and does not read it
    And a writer appends 20000 batches of 4000 bytes to stream "history" with 1 copy
    And a client follows stream "live" with one feed
    Then batches appended to the followed stream for 3 seconds reach the feed, 99 of every 100 within 250 milliseconds
    When that client reads its feed, 10 batches every millisecond
    Then batches appended to the followed stream for 5 seconds reach the feed, 99 of every 100 within 250 milliseconds, and half of them within 2 times as long as before the reader or 2000 microseconds longer, whichever is more

  @core
  Scenario: A live feed keeps its latency while another follower reads far behind in segments its stream fills
    Given a 1-node cluster with 16 MiB segments
    When another client follows stream "history" and does not read it
    And 16 writers each append 10000 batches of 100 bytes with 1 copy, one in 1 of them to stream "history"
    And a client follows stream "live" with one feed
    Then batches appended to the followed stream for 3 seconds reach the feed, 99 of every 100 within 250 milliseconds
    When that client reads its feed, 10 batches every millisecond
    Then batches appended to the followed stream for 5 seconds reach the feed, 99 of every 100 within 250 milliseconds, and half of them within 2 times as long as before the reader or 2000 microseconds longer, whichever is more
    And while it read, nothing held node 0's store for 50 milliseconds or more
