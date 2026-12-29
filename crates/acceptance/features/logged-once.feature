@logged-once
Feature: A batch sent again before it is applied is logged once
  A client that sends a batch again (after a timeout, or as a hedge to another node that gives it to the
  leader) while the leader has the first copy in its log and has not applied it, is told what the first
  copy is told, and the leader logs an alias of a few bytes for it, not the batch again.
  `leader0_appends_logged_as_alias_total` counts them. (`CellTwice` in crates/models/src/cell_twice.rs.)

  @cluster
  Scenario: Copies of a batch that come at once, to the leader or through a follower, are acknowledged, stored once and logged once
    Given a 3-node cluster with 4 MiB segments
    When a writer sends a batch to stream "again" 8 times at once through node 0
    And a writer sends a batch to stream "through" 8 times at once through node 1
    Then stream "again" holds 1 event on node 0
    And stream "through" holds 1 event on node 2
    And node 2 acknowledges the batch again as a retry
    And the nodes' metrics count from 1 to 14 appends logged as aliases
