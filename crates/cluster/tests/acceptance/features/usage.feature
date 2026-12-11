@usage @enterprise
Feature: What a tenant stores is read from every node
  A tenant is billed for the bytes it stores. Each node says what the streams under a prefix
  hold on it, counted from the streams themselves: the same on every node that stores them,
  across a restart, and without a deleted stream.

  Scenario: Every node says what a tenant's streams hold, through a restart and a delete
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 4 batches of 1000 bytes to stream "acme/session-1" with 3 copies
    And the tenant "acme" appends 2 batches of 1000 bytes to stream "acme/session-2" with 3 copies
    And a writer appends 5 batches of 1000 bytes to stream "other/session-9" with 3 copies
    Then the operator's command says every node stores 2 streams of at least 6000 bytes under "acme/"
    When node 1 is killed and restarted
    Then the operator's command says every node stores 2 streams of at least 6000 bytes under "acme/"
    When the tenant "acme" deletes stream "acme/session-1" through node 0
    Then the operator's command says every node stores 1 streams of at least 2000 bytes under "acme/"

  # The session leaves RAM before its age limit (its segment sealed by the writer's batches),
  # so a node counts it from its summary on disk, by the age the tenant's class gives it.
  @usage-expired
  Scenario: What a tenant stores leaves out its session past the age its class keeps, idle on disk
    Given a 3-node cluster with 1 MiB segments, where idle streams leave RAM, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator has tenant "acme" keep its streams 15 seconds
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When a writer appends 1100 batches of 1000 bytes to stream "s" with 3 copies
    Then the operator's command says every node stores 1 streams of at least 2500 bytes under "acme/"
    When 17 seconds pass
    Then the operator's command says every node stores no stream under "acme/"
