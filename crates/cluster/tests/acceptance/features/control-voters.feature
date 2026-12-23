@control-voters @cluster
Feature: The control plane has a fixed set of voters, and every other node is a learner
  A cluster that keeps the control plane names its voters at its first start: three by
  default (`control_voters`: 3 or 5), one of each failure domain in turn. Every other node of
  the list is a learner: it holds and applies the committed log, and never votes, leads or
  counts toward a commit, so a write of the control plane waits on a majority of the voters
  alone. An operator promotes a learner, demotes a voter, or replaces a dead voter
  (`leader0-node voters`), one voter at a time. Once a cluster has a log, the log says who
  votes, not the config: a cluster upgraded from a release where every node voted keeps every
  node a voter until an operator demotes some.

  Scenario: Of five nodes three vote, and the control plane goes on with its leader killed
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When the node that leads the control plane is killed
    Then within 30 seconds every node that is up has confirmed its copy of the control plane

  Scenario: Learners killed change nothing, and two voters killed stop the control plane whatever the learners do
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When nodes 3 and 4 are killed
    And node 0 is killed
    Then within 30 seconds every node that is up has confirmed its copy of the control plane
    When nodes 3 and 4 are started
    And node 1 is killed
    Then no node that is up confirms its copy of the control plane for 10 seconds

  Scenario: A learner is promoted after a voter dies, and the control plane goes on
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When node 1 is killed
    Then the operator is refused when it demotes voter 1 to a learner, told "would leave 2 voters"
    When the operator promotes node 3 to a voter of the control plane
    Then within 10 seconds every node that is up says the control plane's voters are nodes 0, 1, 2 and 3 and its learners are nodes 4
    And the operator is refused when it promotes node 7 to a voter, told "no learner"
    When the operator demotes voter 1 to a learner of the control plane
    Then within 10 seconds every node that is up says the control plane's voters are nodes 0, 2 and 3 and its learners are nodes 1 and 4
    When node 0 is killed
    Then within 30 seconds every node that is up has confirmed its copy of the control plane

  Scenario: A dead voter is replaced by a learner, and then taken out of the list
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When node 2 is killed
    And the operator replaces voter 2 with node 4 of the control plane
    Then within 10 seconds every node that is up says the control plane's voters are nodes 0, 1 and 4 and its learners are nodes 2 and 3
    When the operator gives the nodes that are up the list of nodes 0, 1, 3 and 4
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 4 and its learners are nodes 3
    When node 0 is killed
    Then within 30 seconds every node that is up has confirmed its copy of the control plane

  Scenario: An upgraded cluster where every node votes keeps them all until the operator demotes two
    Given a 5-node cluster with 1 MiB segments, where every node votes in the control plane
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1, 2, 3 and 4 and its learners none
    When every node is restarted with 3 control-plane voters in its config
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1, 2, 3 and 4 and its learners none
    When the operator demotes voter 4 to a learner of the control plane
    And the operator demotes voter 3 to a learner of the control plane
    Then within 10 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When nodes 3 and 4 are killed
    And node 2 is killed
    Then within 30 seconds every node that is up has confirmed its copy of the control plane

  Scenario: A voter count other than 3 or 5 is refused when the node starts
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When node 2 is killed
    And the operator sets "control_voters" to 4 in node 2's config
    Then node 2 refuses to start, saying "control_voters 4: 3 or 5"

  # An empty node cannot tell what it promised, so it takes no leader's word before a majority of the
  # voters besides itself answers; an operator reads whom it waits for in its log.
  Scenario: A voter replaced by an empty one says which node it waits for, and rejoins once that one is back
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    Then within 60 seconds every node that is up has confirmed its copy of the control plane
    When nodes 1 and 2 are killed
    And node 2's data directory is wiped
    And node 2 is started
    Then node 2's log says "waits for nodes {1}" within 60 seconds
    When node 1 is started
    Then within 60 seconds every node that is up has confirmed its copy of the control plane

  # Of two voters one is no majority: the other can lead only with the emptied one's vote, which
  # that one gives no one until a leader has cleared it. No node can end the wait, so it is said.
  Scenario: One of two voters emptied says that it waits for a leader
    Given a 2-node cluster with 1 MiB segments, where the nodes keep the control plane
    Then within 60 seconds every node that is up has confirmed its copy of the control plane
    When nodes 0 and 1 are killed
    And node 0's data directory is wiped
    And nodes 0 and 1 are started
    Then node 0's log says "waits for a leader" within 60 seconds

  # With `replace_voters_after_ms` set the leader does what `voters --replace` does, for a voter
  # it has not heard from for that long and for one the operator's list leaves out.
  Scenario: A voter that stays unreachable is replaced with no operator, and another may then die
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane, where a voter unreachable for 6 seconds is replaced
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When the operator gives every node the list of all 5 nodes
    And node 2 is killed
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 3 and its learners are nodes 2 and 4
    When node 0 is killed
    Then within 30 seconds every node that is up has confirmed its copy of the control plane
    And every node that is up goes by list 1

  # The leader, which is up: any other node left out is out of the leader's reach, and would be
  # replaced for its silence.
  Scenario: The control plane's leader, taken out of the list, gives its vote to a node of the list
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane, where a voter unreachable for 6 seconds is replaced
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When the operator gives every node the list without the node that leads the control plane
    Then within 60 seconds every node of the list says the control plane has 3 voters, all of the list

  # A setting of its own: a cluster that has its dead nodes taken out of the list
  # (`replace_after_ms`) keeps its voters as an operator left them.
  Scenario: A dead node is taken out of the list and stays a voter unless its vote is to be replaced too
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane, where a node unreachable for 6 seconds is replaced
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When the operator gives every node the list of all 5 nodes
    And node 2 is killed
    Then within 60 seconds every node that is up goes by list 2, which leaves the killed node out
    When 15 seconds pass
    Then within 10 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4

  # Turned on and off by a rolling restart, as docs/runbooks/replace-a-node.md has it.
  Scenario: An operator turns the replacement of voters on, and off again
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 2 and its learners are nodes 3 and 4
    When the nodes are restarted one by one with "replace_voters_after_ms" set to 6000
    And node 2 is killed
    Then within 60 seconds every node that is up says the control plane's voters are nodes 0, 1 and 3 and its learners are nodes 2 and 4
    When node 2 is started
    And the nodes are restarted one by one with "replace_voters_after_ms" removed
    And node 3 is killed
    And 15 seconds pass
    Then within 10 seconds every node that is up says the control plane's voters are nodes 0, 1 and 3 and its learners are nodes 2 and 4

  Scenario: A grace for voters that is shorter than three probes, or without the control plane, is refused
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When node 2 is killed
    And the operator sets "replace_voters_after_ms" to 1000 in node 2's config
    Then node 2 refuses to start, saying "replace_voters_after_ms 1000: at least 6000"
    When the operator sets "replace_voters_after_ms" to 6000 in node 2's config
    And the operator sets "control" to false in node 2's config
    Then node 2 refuses to start, saying "replace_voters_after_ms needs control"
