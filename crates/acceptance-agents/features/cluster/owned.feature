@cluster @owned
Feature: An owned stream has one owner, who numbers its events densely
  A writer takes its session's stream over as its owner (`Client::own`): from then on its
  events take the stream's next sequence numbers, 0, 1, 2 and on, each acknowledged once a
  majority of the stream's nodes hold it. An owner that takes the stream over later (the
  session resumed elsewhere) supersedes it: it holds every event acknowledged before, at its
  number, and the owner it superseded is refused at its next batch. A delete of the stream
  deletes it for every owner that took it over before.

  @fork
  Scenario: The node running a fork is killed while it copies: asked again through another node, the fork goes on to the same stream
    Given a 3-node cluster with 1 MiB segments
    When owner "writer" takes stream "big" over
    And owner "writer" appends 1600 events of 4 KiB to stream "big"
    And node 0 is killed while a client forks stream "big" at 1500 to stream "copy" through it
    And a client forks stream "big" at 1500 to stream "copy" through node 1
    Then a reader of stream "copy" reads the first 1500 events of stream "big" and the fork event
