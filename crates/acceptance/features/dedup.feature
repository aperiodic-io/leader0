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

  # an earlier change (crates/models/src/dedup_read.rs): dedup at the write path is each node's, and best
  # effort. A producer whose append timed out at the stream's first node (here frozen) sends it to
  # the next, which may not hold the other writer's copy yet (it was away): the log holds the id
  # twice. The SDK's consumers deliver it once, whichever nodes they read, and one restarted
  # mid-window from its cursor too. The off-site archive holds it once: a restore gives it back
  # once.
  @archive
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
