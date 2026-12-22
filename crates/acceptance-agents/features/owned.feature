@owned
Feature: Owned streams of the agents' build: no owner on an extents class, and forks
  A writer takes its session's stream over as its owner (`Client::own`), and its events take
  the stream's next sequence numbers. A client forks a session at any event into a stream of
  its own (`Client::fork`): the first events copied at their numbers, then an event that says
  where the fork is from.

  Scenario: An owner is refused a stream of an extents class, whose retention never keeps a checkpoint
    Given stream "tools/*" is to be an extents class
    And a 1-node cluster with 1 MiB segments, where stream "tools/*" keeps 60 seconds
    Then owner "first" taking stream "tools/run-1" over is refused, as its class's retention cuts it another way
    When owner "first" takes stream "session-9" over
    And owner "first" appends 2 events to stream "session-9"
    Then owner "first" reads every acknowledged event of stream "session-9" at its number, 2 of them

  @fork
  Scenario: The node running a fork is killed while it copies: asked again once it is back, the fork goes on to the same stream
    Given a 1-node cluster with 1 MiB segments
    When owner "writer" takes stream "big" over
    And owner "writer" appends 1600 events of 4 KiB to stream "big"
    And node 0 is killed while a client forks stream "big" at 1500 to stream "copy" through it
    And node 0 is killed and restarted
    And a client forks stream "big" at 1500 to stream "copy" through node 0
    Then a reader of stream "copy" reads the first 1500 events of stream "big" and the fork event
