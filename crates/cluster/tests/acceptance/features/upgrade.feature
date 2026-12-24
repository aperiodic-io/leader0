@upgrade
Feature: The nodes of a cluster are of one release
  Before v1.0 a cluster is upgraded with every node stopped: nodes of two releases that speak
  another peer protocol take nothing of each other, and say so by name, rather than read each
  other's answers short.
  (The previous release is the newest `vX.Y.Z` tag before the commit under test, which
  `scripts/previous-node.sh` builds.)

  @cluster
  Scenario: A node of this release and nodes of the previous one refuse each other by name
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When node 1 is restarted on this release
    Then node 1's log says "a node of peer protocol 11" within 60 seconds
