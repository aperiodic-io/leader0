@tokens
Feature: A tenant's token reaches its own streams and nothing else
  Tenants share a cluster. A tenant's token reads and writes the streams under its prefixes on
  every node, and nothing else: not another tenant's stream, not the cluster's state, not a feed
  of every stream. Nodes replicate among themselves with a token of their own, so no client
  token passes for a node.

  @node
  Scenario: A tenant works within its prefix on every node, through a node's restart
    Given a 1-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 30 batches of 500 bytes to stream "acme/session-1" with 1 copies
    Then the tenant "acme" reads 30 batches of stream "acme/session-1" from every node
    When node 0 is killed and restarted
    Then the tenant "acme" reads 30 batches of stream "acme/session-1" from every node

  @node
  Scenario: A token whose prefix reaches the usage ledgers is refused when the node starts
    The gateway keeps every tenant's meter in the cluster, under `_usage/`. A tenant's token
    whose prefix reaches it ("_") would read and write every tenant's meter.
    Given a 1-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When node 0 is stopped
    And node 0's config gives tenant "acme" the prefix "_"
    Then node 0 refuses to start, saying "usage ledgers"
