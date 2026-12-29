@dedup
Feature: Key-based dedup is the operator's choice
  A node drops an event whose dedup key a batch it accepted and saw acknowledged carried within
  `dedup_window_ms`, from any writer, and rebuilds that window from its log when it restarts. A config without `dedup_window_ms` (as
  `leader0-node init` writes it) leaves dedup off: every event is stored, the node holds no ids,
  and a restart rebuilds no window. An operator who wants dedup sets the window.

  @community
  Scenario: Without a dedup window, a keyed duplicate is stored twice, and a restart rebuilds no window
    Given a 1-node cluster with 4 MiB segments
    When the nodes log how far their recovery is every 1 ms
    And writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 2 events on node 0
    When node 0 is killed and restarted
    Then node 0's last start rebuilt no dedup window

  # Across a restart, the one-node binary's rebuilt window drops too: it acknowledged every
  # batch in its log at its one copy (`NodeConfig::alone`). A node of a cluster cannot know which
  # batches its log holds were acknowledged (`drop_acked_only`: below).
  @community
  Scenario: With a dedup window set, a keyed duplicate is dropped, across a restart of the one-node binary too
    Given nodes of the Community edition
    And a 1-node cluster with 4 MiB segments
    When the nodes log how far their recovery is every 1 ms
    And the operator sets "dedup_window_ms" to 300000 in node 0's config
    And node 0 is killed and restarted
    And writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 1 event on node 0
    When node 0 is killed and restarted
    Then node 0's last start rebuilt a dedup window
    When writers "c" and "d" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 1 event on node 0

  # A producer whose node froze sends to the next: the log says what was taken, so the cell stores
  # the id once through the failover, for every consumer and for the archive.
  @archive
  @cluster
  Scenario: Two writers of one dedup key on both sides of a failover: the cell stores it once, for each consumer, one restarted mid-window too, and for the archive
    Given a 3-node cluster with 4 MiB segments, archived every second to a directory
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And node 1 is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through node 0
    And node 1 is started
    And node 1 waits for no word of a peer, within 15 seconds
    And node 0 is frozen
    And 5 seconds pass
    And writer "b" appends an event with dedup key "t1" to stream "raw" through node 1
    And the frozen nodes run again
    Then stream "raw" holds 1 event on node 0
    And two consumers of stream "raw" each deliver 1 event
    And a consumer of stream "raw" restarted after its first event delivers 1 event in all
    And within 30 seconds every node's metrics say the archive holds all it is to archive
    And an empty cell restored from the archive holds every acknowledged batch once
    And stream "raw" holds 1 event on node 0

  # The same for an event the SDK cut in chunks, or could have.
  @cluster
  Scenario Outline: An event of <size> KiB of a chunked producer, sent twice across a failover, is delivered once
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And node 1 is stopped
    And a chunked producer of writer "a" sends an event of <size> KiB with dedup id "t1" to stream "raw" through node 0
    And node 1 is started
    And node 1 waits for no word of a peer, within 15 seconds
    And node 0 is frozen
    And 5 seconds pass
    And a chunked producer of writer "b" sends an event of <size> KiB with dedup id "t1" to stream "raw" through node 1
    And the frozen nodes run again
    Then a chunked consumer of stream "raw" delivers the event of <size> KiB once, and so does one restarted after it

    Examples:
      | size |
      | 4    |
      | 3072 |

  # The later copy is dropped, so a group that began inside the event is past it for good.
  @cluster
  Scenario: A reader group that began inside an event is not given a later copy of it, though sent through a failover
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And node 1 is stopped
    And a chunked producer of writer "a" sends an event of 3072 KiB with dedup id "t1" to stream "raw" through node 0
    And a chunked consumer of reader group "g" begins inside writer "a"'s event of stream "raw", delivers nothing and commits
    And node 1 is started
    And node 1 waits for no word of a peer, within 15 seconds
    And node 0 is frozen
    And 5 seconds pass
    And a chunked producer of writer "b" sends an event of 3072 KiB with dedup id "t1" to stream "raw" through node 1
    And the frozen nodes run again
    Then a chunked consumer of reader group "g" restarted on stream "raw" delivers nothing

  # The dropped event's key stays in its batch: a group reads the rest of the batch, and the id once.
  @cluster
  Scenario: A reader group is delivered each dedup id once, and the rest of a batch that repeats one
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And the third node of stream "raw" is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And writer "b" sends one batch of dedup keys "t1" and "t2" to stream "raw" through its second node, and it is acknowledged
    And the third node of stream "raw" is started and has heard its peers
    Then a consumer of reader group "g" that reads the third node of stream "raw" first delivers "a" alone, and commits
    And a consumer of reader group "g" that reads the first node of stream "raw" first delivers "t2 of b" alone, and commits
    And a consumer of reader group "g" that reads the first node of stream "raw" first delivers nothing, and commits

  @cluster
  Scenario: A consumer restarted long after its first event still delivers a dedup id sent twice across a failover once
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 15000 in node 0's config
    And the operator sets "dedup_window_ms" to 15000 in node 1's config
    And the operator sets "dedup_window_ms" to 15000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And node 1 is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through node 0
    And node 1 is started
    And node 1 waits for no word of a peer, within 15 seconds
    And node 0 is frozen
    And 5 seconds pass
    And writer "b" appends an event with dedup key "t1" to stream "raw" through node 1
    And the frozen nodes run again
    Then stream "raw" holds 1 event on node 0
    And a consumer of stream "raw" restarted 17 seconds after its first event delivers 1 event in all

  # The node that was down takes the log later than the window: it holds what the others do.
  @cluster
  Scenario: A consumer that moves to a node that caught up late delivers a dedup id sent twice once
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 15000 in node 0's config
    And the operator sets "dedup_window_ms" to 15000 in node 1's config
    And the operator sets "dedup_window_ms" to 15000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And the third node of stream "raw" is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its second node
    And 17 seconds pass
    Then a consumer of stream "raw" that delivered its first event, then reads on from its third node alone once it is started and repaired, delivers 1 event in all, and skips 0

  # The second copy is sent while node 0, which may have led, is frozen, and read long after the
  # window. A write to another stream comes first: a leader new to its term leaves no event out till
  # it has applied what the log had when it came to lead (docs/proposals/cell.md, Known limits).
  @cluster
  Scenario: A node read alone long after a dedup id was sent twice through a failover delivers it once
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 15000 in node 0's config
    And the operator sets "dedup_window_ms" to 15000 in node 1's config
    And the operator sets "dedup_window_ms" to 15000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And writer "a" appends an event with dedup key "t1" to stream "raw" through node 0
    And stream "raw" comes to hold 1 event on node 2
    And node 0 is frozen
    And writer "c" appends an event with dedup key "t0" to stream "other" through node 1
    And writer "b" appends an event with dedup key "t1" to stream "raw" through node 1
    And the frozen nodes run again
    And 17 seconds pass
    Then a consumer of stream "raw" reading node 2 alone delivers 1 event, and skips 0

  @cluster
  Scenario: A consumer resumed on a node that missed an event of its dedup window is not given the event's later copy
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And the second node of stream "raw" is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And the second node of stream "raw" is started and has heard its peers
    And writer "a" appends its second event with dedup key "t2" to stream "raw" through its second node
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its second node
    Then stream "raw" holds 2 events on its second node
    And a consumer of stream "raw" that resumes past both of writer "a"'s events delivers 0 events, whichever node it reads first

  # And an id sent again after the window is new to the write path: a consumer that reads both
  # at once, as one catching up does, delivers both.
  @community
  Scenario: An event sent again after the dedup window is delivered again, to a consumer that reads both at once
    Given a 1-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 2000 in node 0's config
    And node 0 is killed and restarted
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And 3 seconds pass
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its first node
    Then stream "raw" holds 2 events on node 0
    And two consumers of stream "raw" each deliver 2 events

  # A burst (a market's open) past `dedup_max_entries` on one stream drops the oldest quarter of
  # the seconds of ids it holds, at the next batch: its window shortens instead of memory
  # growing, and a resend from before the cut is new to the write path. The node counts the ids
  # its cap took and says which stream's window shortened, as it does for the cross-stream cap.
  # (Before: the cut stepped from the window's start, 300 s back, through seconds that held no
  # id, about 20 batches before it dropped any, and the stream kept all 4,000; and it counted
  # none.)
  @community
  Scenario: A burst past a stream's dedup cap shortens its window at once, and the node counts and logs it
    Given a 1-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_max_entries" to 1000 in node 0's config
    And node 0 is killed and restarted
    And stream "md" gets 4 batches of 1000 events with dedup ids of their own, a second apart
    Then node 0's metrics count at most 2000 dedup ids
    And node 0's metrics say the cap dropped dedup ids of a stream's window
    And node 0's log says "dedup: md past dedup_max_entries"

  # A replica records the ids of the batches it stores, and indexes them in slices between
  # appends, not when a stream is first checked: an operator reads the ids as indexed, none
  # pending, on a node no client ever appended to.
  @cluster
  Scenario: A replica indexes the dedup ids it recorded on its own, with no client appending to it
    Given a 2-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And stream "md" gets 2 batches of 500 events with dedup ids of their own, a second apart
    Then within 10 seconds node 1's metrics say it indexed 1000 dedup ids and holds none pending

  # Batch identity, not dedup: an append that cannot reach its second copy has an unknown
  # outcome, and the producer sends the same bytes again once the peer is back. A byte-identical
  # retry is a duplicate: each node holds each event once. (Kept from the A/B standby's scenario
  # of its fill, with a plain producer.)
  @cluster
  Scenario: A producer's batch of unknown outcome, sent again once its peer is back, is stored once on each node
    Given a 2-node cluster with 4 MiB segments
    When node 1 is stopped
    And a producer sends events 0 to 2 of stream "ab", and its sync fails with the outcome unknown
    And node 1 is started
    And the producer syncs
    Then stream "ab" holds events 0 to 2 once each on node 0
    And stream "ab" holds events 0 to 2 once each on node 1

  # A/B collectors were removed in peer protocol 4: a standby collector of a release before it
  # sends its events as their dedup hashes alone (frame kind 15), which the node refuses by name.
  @community
  Scenario: A hash-only append from an old standby collector is refused with an error that says why
    Given a 1-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And node 0 is killed and restarted
    And an old standby collector sends node 0 the hashes of events 0 to 5 of stream "ab"
    Then the node refuses it as a hash-only append that was removed
    And the old standby collector's next append of stream "ab" is stored on node 0

  # The log says what was acknowledged, so a later copy is dropped through a failover and after a
  # restart too, and never against a write that was not acknowledged and was lost.
  # A leader just elected drops nothing till it has applied what its log holds, hence the waits.
  @cluster
  Scenario: A duplicate through a failover or after a restart is dropped, and never against a write that was not acknowledged
    Given a 3-node cluster with 1 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And writer "a" appends an event with dedup key "t1" to stream "raw" through node 0
    And writer "b" appends an event with dedup key "t1" to stream "raw" through node 0
    Then stream "raw" holds 1 event on node 0
    When node 0 is stopped
    And 5 seconds pass
    And writer "c" appends an event with dedup key "t1" to stream "raw" through node 1
    Then stream "raw" holds 1 event on node 1
    When node 0 is started
    And node 0 waits for no word of a peer, within 15 seconds
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And writer "d" appends an event with dedup key "t1" to stream "raw" through node 0
    Then stream "raw" holds 1 event on node 0
    And two consumers of stream "raw" each deliver 1 event
    When node 1 is stopped
    And node 2 is stopped
    And writer "e" sends one batch of dedup keys "t2" and "t3" to stream "raw" through node 0, and it is not acknowledged
    And node 0 is stopped
    And node 1 is started
    And node 2 is started
    And node 1 waits for no word of a peer, within 15 seconds
    And writer "f" appends an event with dedup key "t2" to stream "raw" through node 1
    Then stream "raw" holds 2 events on node 1
    And two consumers of stream "raw" each deliver 2 events
  @cluster
  Scenario: A consumer opened while every node is frozen delivers a dedup id sent twice across a failover once
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 0 waits for no word of a peer, within 15 seconds
    And node 1 waits for no word of a peer, within 15 seconds
    And node 2 waits for no word of a peer, within 15 seconds
    And 5 seconds pass
    And node 1 is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through node 0
    And node 1 is started
    And node 1 waits for no word of a peer, within 15 seconds
    And node 0 is frozen
    And 5 seconds pass
    And writer "b" appends an event with dedup key "t1" to stream "raw" through node 1
    And the frozen nodes run again
    Then stream "raw" holds 1 event on node 0
    And a consumer of stream "raw" opened while every node is frozen, the nodes running again once it asked each of them, delivers 1 event

  # A copy keeps when it was appended: the rewrite leaves old batches in the log after the id, a
  # segment of them and more, and the restart reads the window back from before them.
  @community
  Scenario: A delete's rewrite of old batches past a dedup key's hides it from no restart within the window
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    When the operator sets "dedup_window_ms" to 20000 in node 0's config
    And the operator sets "delete_within_ms" to 2000 in node 0's config
    And the operator sets "retention_interval_ms" to 500 in node 0's config
    And node 0 is killed and restarted
    And a writer appends 5 batches of 1000 bytes to stream "gone" with 1 copy
    And a writer appends 30 batches of 100000 bytes to stream "kept" with 1 copy
    And a writer appends 5 batches of 1000 bytes to stream "gone" with 1 copy
    And a writer appends 20 batches of 100000 bytes to stream "other" with 1 copy
    And 21 seconds pass
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And stream "gone" is deleted through node 0
    And within 10 seconds node 0 has copied 30 batches or more past a delete
    And node 0 is killed and restarted
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its first node
    Then stream "raw" holds 1 event on node 0

  @node
  Scenario: A consumer reads every put of a compacted stream's key, on a node with a dedup window
    Given a 1-node cluster with 4 MiB segments, where stream "state" is compacted, where the nodes keep a dedup window
    When the SDK puts key 0 = 10 to stream "state"
    And the SDK puts key 0 = 20 to stream "state"
    Then two consumers of stream "state" each deliver 2 events
    And the SDK reads the newest values of stream "state" as 0 = 20
