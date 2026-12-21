@scrub
Feature: An operator's scrub finds what a node's disk damaged and restores it from a peer
  A disk can flip or lose bytes a node wrote long ago, in a segment nothing reads. A read of
  such a batch then fails on that node, and nothing else notices: repair only fetches what a
  node lacks. An operator scrubs a node when they want to know (`leader0-node scrub`): it
  rereads every batch the node holds, says how many do not read, and takes each one back from
  a peer that holds the bytes this node acknowledged. A batch no peer holds stays as it is,
  damaged and said to be. A node that restarts with a damaged batch of a sealed segment in its
  dedup window starts: the window's rebuild skips the record, warns and counts it, and the
  batch's reads still fail until a scrub restores it. (Not a batch of a compacted stream, such
  as the readers' positions: its replay still refuses the start.)

  @community
  Scenario: A scrub of a node alone says what is damaged, and that no peer holds it
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And a record of node 0's oldest sealed segment is damaged
    Then a scrub of node 0 finds 1 damaged batch and restores none
    And a scrub of node 0 finds 1 damaged batch and restores none
