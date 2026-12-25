@groups
Feature: The nodes of a larger cluster are laid out in placement groups, and a stream stays in one
  Each stream shares its nodes with others; in one large pool every node ends up sharing streams
  with every other. An operator lays the nodes out in groups instead (`leader0-node place
  --groups-of`, or a `group` for each node of the list): a stream is then on nodes of one group,
  so a node that comes to a group, or leaves it, moves streams of that group alone. A list
  whose groups cannot hold a stream's copies is refused, by the command and by every node.

  @cluster
  Scenario: Nodes laid out in groups keep each stream on nodes of one group, readable through every node
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "session-1" with 2 copies
    And a writer appends 20 batches of 1000 bytes to stream "session-2" with 2 copies
    And a writer appends 20 batches of 1000 bytes to stream "session-3" with 2 copies
    And a writer appends 20 batches of 1000 bytes to stream "session-7" with 2 copies
    And the operator lays all 5 nodes out in groups of 2, with streams on 2 nodes
    And node 0 is killed and restarted
    And the writer appends 20 more batches
    And the cluster has settled
    Then stream "session-1" is stored on exactly 2 nodes
    And stream "session-2" is stored on exactly 2 nodes
    And stream "session-3" is stored on exactly 2 nodes
    And stream "session-7" is stored on exactly 2 nodes
    And the streams are in more groups than one, each stream in one
    And the operator laying the 5 nodes out again, in a file that names no groups, is refused, told "node 0 is in group 0, and the file does not say so"
    And a cursor reads every batch of stream "session-1" from every node
    And a cursor reads every batch of stream "session-7" from every node
    And every node's metrics say it goes by list 1 and hands off no stream

  @cluster
  Scenario: A node added to a group takes streams from that group, and the other group's stay where they were
    Given a 4-node cluster with 1 MiB segments
    When the operator gives every node the list of nodes 0 and 1 in group 0 and nodes 2 and 3 in group 1, with streams on 2 nodes
    And the cluster has settled
    And 24 streams each get a batch of 1000 bytes with 2 copies
    And 1 node is added to the cluster
    And the operator gives every node the list of nodes 0 and 1 in group 0 and nodes 2, 3 and 4 in group 1, with streams on 2 nodes
    And the cluster has settled
    Then node 4 is one of the nodes of streams of group 1, and no stream of group 0 moved

  @cluster
  Scenario: A list whose groups cannot hold a stream's copies is refused, and the nodes stay on theirs
    Given a 5-node cluster with 1 MiB segments
    When the operator gives every node the list of all 5 nodes
    And the cluster has settled
    Then the operator giving the list of nodes 0, 1 and 2 in group 0 and nodes 3 and 4 in group 1 is refused, told "group 1 has nodes in 2 failure domains, and a stream is on 3 nodes"
    And every node refuses that list handed to it past the command, naming the group
    And every node refuses a list of a placement scheme it does not know, naming the scheme
    And every node up goes by list 1

  # GroupReplace rule floor (crates/models/src/groups.rs, MC_group_replace_floor_cluster)
  @cluster
  Scenario: A dead node is replaced only where its own group keeps as many nodes as a stream is on
    Given a 5-node cluster with 1 MiB segments, where the nodes keep the control plane, where a node unreachable for 6 seconds is replaced
    When the operator gives every node the list of nodes 0, 1 and 2 in group 0 and nodes 3 and 4 in group 1, with streams on 2 nodes
    And the cluster has settled
    And node 4 is killed
    And 15 seconds pass
    Then every node that is up goes by list 1
    When node 4 is started
    And the cluster has settled
    And node 2 is killed
    Then within 60 seconds every node up goes by list 2, of nodes 0, 1, 3 and 4

  # LabelPlace rule zones_first (crates/models/src/labels.rs)
  @cluster
  Scenario: A zone lost whole takes no stream with it where the operator names zones
    Given a 5-node cluster with 1 MiB segments
    When the operator gives every node a list of one group, nodes 0, 1, 2 and 3 in zone "eu/a" and node 4 in zone "eu/b", with streams on 2 nodes
    And the cluster has settled
    And 24 streams each get a batch of 1000 bytes with 2 copies
    And nodes 0, 1, 2 and 3 are killed
    Then node 4 alone still has the batch of each of the 24 streams

  @cluster
  Scenario: A list of zones is refused if a group is in two regions, and taken with a word if its zones are few
    Given a 5-node cluster with 1 MiB segments
    When the operator gives every node a list of one group, nodes 0, 1 and 2 in zone "eu/a" and nodes 3 and 4 in zone "eu/b", with streams on 3 nodes and is told "group 0 has nodes in 2 zones: of a stream on 3 nodes, some share a zone"
    And the cluster has settled
    Then the operator giving a list of one group, nodes 0, 1 and 2 in zone "eu/a" and nodes 3 and 4 in zone "us/a", is refused, told "group 0 has nodes in regions eu and us"
    And the operator giving a list of one group, nodes 0, 1 and 2 in zone "eu/a" and nodes 3 and 4 in zone "b", is refused, told "gives each as region/zone/rack"
    And every node up goes by list 1
