Feature: Clients move off a node that stops answering
  In a cluster whose nodes elect a leader, a node may say which leader it follows. A client whose
  appends a node leaves unanswered asks it, and another, and moves to the leader the other names:
  it waits for no timeout of its own. No node here elects a leader: a relay in front of each says
  whom it follows. (crates/wire/src/client/follow.rs; the Follow model.)

  @cluster
  Scenario: The appends of a node that freezes go on at the leader the others follow, well before the client's timeout
    Given a 3-node cluster with 4 MiB segments
    And clients that do not hedge, to which every node says that it follows node 0 in term 1
    When 8 producers append to node 0 for 4 seconds, it is frozen 2 seconds in, and 50 milliseconds later the others follow node 1 in term 2
    Then every one of their appends was acknowledged within 700 milliseconds
    And the nodes were asked whom they follow at most 40 times
    When the frozen nodes run again
    And repair has run on every node
    Then the clients' history checks out against what every node serves

  # A node that says nothing of a leader (every node of this repository): its clients do as they
  # did before there was anything to say.
  @cluster
  Scenario: Where no node says which leader it follows, clients wait for their timeout as before
    Given a 3-node cluster with 4 MiB segments
    And clients that do not hedge, to which every node says nothing of a leader
    When 8 producers append to node 0 for 5 seconds, and it is frozen 2 seconds in
    Then their appends in flight waited out the client's timeout, and were acknowledged
    And the nodes were asked whom they follow at most 2 times
    When the frozen nodes run again
    And repair has run on every node
    Then the clients' history checks out against what every node serves
