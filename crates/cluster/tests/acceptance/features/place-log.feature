@place
Feature: The list of nodes an operator gives is agreed once, through the control plane's log
  With `place_through_log` set on every node, `leader0-node place` commits the list to the control
  plane's log: a majority of the voters has it before any node goes by it, and every node takes
  it from the log, now or when it is back. So a list is never on some nodes and lost, nor two
  lists of one version given by two operators, and a leader that dies while it is given changes
  nothing the operator sees but how long the command takes. Without a majority of the voters no
  list is given. It is off by default: `place` hands the list to each node then. While the nodes
  differ, as when it is turned on node by node, no list is given.

  @cluster
  Scenario: A list given while a node is down is taken by that node when it is back
    Given a 3-node cluster with 1 MiB segments, where the nodes give lists through the control plane's log
    When a writer appends 30 batches of 1000 bytes to stream "session-1" with 3 copies
    And node 2 is stopped
    And the operator gives the list of all 3 nodes while node 2 is down
    And node 2 is started
    And the cluster has settled
    Then every node up goes by list 1
    And a cursor reads every batch of stream "session-1" from every node

  @cluster
  Scenario: A list given while the control plane's leader is dead is given by the next leader
    Given a 3-node cluster with 1 MiB segments, where the nodes give lists through the control plane's log
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And the node that leads the control plane is killed
    And the operator gives the list of all 3 nodes while the killed node is down
    Then every node up goes by list 2
    When the killed node is started
    And the cluster has settled
    Then every node up goes by list 2

  @cluster
  Scenario: No list is given while most of the voters are down, and it is given once they are back
    Given a 3-node cluster with 1 MiB segments, where the nodes give lists through the control plane's log
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And node 1 is stopped
    And node 2 is killed
    Then the operator forcing the list of all 3 nodes is told that no node took it
    And every node up goes by list 1
    When node 1 is started
    And the killed node is started
    And the cluster has settled
    And the operator gives every node the list of all 3 nodes
    Then every node up goes by list 2

  # The way out in docs/runbooks/replace-a-node.md: the control plane has no majority again, and
  # the streams must not wait for one.
  @cluster
  Scenario: A cluster that lost most of its voters for good is given a list once it runs without the control plane
    Given a 5-node cluster with 1 MiB segments, where the nodes give lists through the control plane's log
    When the operator gives every node the list of all 5 nodes
    And a writer appends 30 batches of 1000 bytes to stream "session-1" with 3 copies
    And the cluster has settled
    And nodes 1 and 2 are killed
    And each node that is up is restarted without the control plane
    And the operator forces the list of nodes 0, 3 and 4 on the nodes that are up
    Then every node up goes by list 2

  @cluster
  Scenario: Unless it is asked for, a list is handed to each node that is up, whatever the control plane does
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And nodes 1 and 2 are killed
    And the operator forces the list of nodes 0, 1 and 2 on the nodes that are up
    Then every node up goes by list 2

  @cluster
  Scenario: An operator turns it on node by node, and off again, and no list is given in between
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And the operator sets "place_through_log" in node 0's config
    And node 0 is killed and restarted
    Then the operator forcing the list of all 3 nodes is refused, as nodes 0 give lists through the log and nodes 1 and 2 do not
    And every node up goes by list 1
    When the nodes are restarted one by one with "place_through_log" on
    And the cluster has settled
    And node 2 is stopped
    And the operator gives the list of all 3 nodes while node 2 is down
    And node 2 is started
    And the cluster has settled
    Then every node up goes by list 2
    When the nodes are restarted one by one with "place_through_log" removed
    And the cluster has settled
    And the operator gives every node the list of all 3 nodes
    Then every node up goes by list 3

  @cluster
  Scenario: Lists through the log without the control plane are refused when the node starts
    Given a 3-node cluster with 1 MiB segments
    When node 2 is killed
    And the operator sets "place_through_log" in node 2's config
    Then node 2 refuses to start, saying "place_through_log needs control"

  # The commit this release comes from, whose nodes take a list handed to them and do not say
  # that they commit one (the build of that commit is why it is nightly).
  @nightly
  @cluster
  Scenario: Lists are given all through a rolling upgrade, to nodes of both releases
    Given nodes of the commit this release comes from
    And a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And node 0 is restarted on this release
    And the cluster has settled
    And the operator gives every node the list of all 3 nodes
    Then every node up goes by list 2
    When node 1 is restarted on this release
    And node 2 is restarted on this release
    And the cluster has settled
    And the operator gives every node the list of all 3 nodes
    Then every node up goes by list 3
    When the nodes are restarted one by one with "place_through_log" on
    And the cluster has settled
    And the operator gives every node the list of all 3 nodes
    Then every node up goes by list 4
