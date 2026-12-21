@cursor
Feature: A reader's cursor across writer starts
  Every start of a producer is a new writer log, and a reader's position names where it
  stands in each log it has read. A producer that crash-loops starts hundreds of times a day.
  A reader of its stream reads on past any number of its starts, through a node killed and
  restarted, and so does a reader resumed from its group's commit: the epochs of a writer it
  has read to their end take one entry of its position. A group reopens at its last
  acknowledged commit whichever node its client asks first, one that missed the commit too.
  A commit behind the group's, a late or retried one, does not move it back; a rewind does,
  and a reader from before the rewind does not undo it (the Resume model's rule A).

  @node
  Scenario: A late commit does not move a group back, across a node killed and restarted
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 10 batches of 100 bytes with 1 copy
    And reader group "g" commits a position in the writer's stream at batch 9 through node 0
    And reader group "g" commits a position in the writer's stream at batch 5 through node 0
    And node 0 is killed and restarted
    Then a reader of reader group "g" whose client asks node 0 first resumes at batch 9 of the writer's stream
    And a reader of reader group "g" whose client asks node 0 first resumes at batch 9 of the writer's stream

  @node
  Scenario: A rewound group resumes where it was taken back, though a reader from before the rewind commits after it
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 10 batches of 100 bytes with 1 copy
    And reader group "g" commits a position in the writer's stream at batch 9 through node 0
    And a reader of reader group "g" resumes, and an operator rewinds the group to batch 2 of the writer's stream
    And the reader of reader group "g" from before the rewind commits batch 10 of the writer's stream
    And node 0 is killed and restarted
    Then a reader of reader group "g" whose client asks node 0 first resumes at batch 2 of the writer's stream
