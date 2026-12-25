@mesh
Feature: A producer whose clock is behind another's of its writer goes on
  A producer's epoch is its clock in nanoseconds, and a node refuses a batch of an epoch below
  the newest it holds of the writer: so a later producer fences an earlier one. A producer whose
  clock ran ahead takes an epoch ahead of every other's; a producer of the same writer name
  started after it, on a clock that is right, is refused. Refused, it asks the stream's nodes
  that answer for the writer's newest epoch and goes on past it: its first batch is refused,
  and the next is acknowledged, not one after the clock catches up.

  @cluster
  Scenario: A producer behind an epoch an hour ahead is refused once, then acknowledged
    Given a 3-node cluster with 1 MiB segments
    When a producer of writer "w" of stream "s" whose clock is 1 hour ahead syncs an event
    Then a producer of writer "w" of stream "s" on the clock is refused once, then acknowledged past the epoch ahead
    And a reader of stream "s" reads the event of the epoch ahead, then the next producer's

  @cluster
  Scenario: A producer behind an epoch ahead goes on while a node of its stream is down
    Given a 3-node cluster with 1 MiB segments
    When a producer of writer "w" of stream "s" whose clock is 1 hour ahead syncs an event
    And the third node of stream "s" is stopped
    Then a producer of writer "w" of stream "s" on the clock is refused once, then acknowledged past the epoch ahead
    And a reader of stream "s" reads the event of the epoch ahead, then the next producer's
