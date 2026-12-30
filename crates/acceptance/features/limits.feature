@limits
Feature: A tenant's appends are held to its rate, and no one else's
  A token may carry an append rate. Over it, the tenant's appends wait their turn; past what an
  append may wait they are refused before anything is stored, with an answer the client
  retries. Nothing acknowledged is lost, and a writer without a limit is not held. The rate is
  one for the cluster: one node counts it, whichever gateway or node the appends come by.

  @cluster
  Scenario: A tenant over its rate is slowed, then refused and retried, and loses nothing
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" at 40 KiB a second and peers have their own token
    When the tenant "acme" appends 16 batches of 10000 bytes to stream "acme/session-1" through node 0, one at a time
    Then that took at least 800 ms
    And the nodes' metrics count appends under "acme/" that waited for its rate
    When the tenant "acme" appends 150 batches of 1000 bytes to stream "acme/session-2" through node 0, all at once
    Then the nodes' metrics count appends under "acme/" that were refused for its rate
    And the tenant "acme" reads 16 batches of stream "acme/session-1" from every node
    And the tenant "acme" reads 150 batches of stream "acme/session-2" from every node

  @cluster
  Scenario: A writer without a limit is not held while a tenant is over its rate
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" at 40 KiB a second and peers have their own token
    When the tenant "acme" appends 150 batches of 1000 bytes to stream "acme/session-1" through node 0, all at once
    And a writer appends 100 batches of 1000 bytes to stream "other/session-9" with 2 copies
    Then the nodes' metrics count appends under "*" that neither waited for nor were refused for a rate
    # (acknowledged on 2 nodes: the third has it once its copy arrives or repair brings it)
    When repair has run on every node
    Then a cursor reads every batch of stream "other/session-9" from every node

  @cluster
  Scenario: A tenant appending through two nodes at once is held to its one rate, with a node down
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" at 40 KiB a second and peers have their own token
    When node 2 is killed
    And the tenant "acme" appends batches of 1000 bytes through nodes 0 and 1 at once for 4 seconds
    Then what was acknowledged in those seconds is at most 40 KiB a second with its burst, and at least half of that

  @cluster
  Scenario: A tenant behind two gateways that forward its token is held to the one rate the nodes give it
    The operator gives the tenant's token its rate in the nodes' config, and has each gateway
    forward the token a tenant presents (`forward_tokens`): the nodes count the tenant once,
    however many gateways its requests come through.
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" at 40 KiB a second and peers have their own token
    And two gateways before the nodes, each forwarding the token tenant "acme" presents for "acme/"
    When clients with no SDK post events of 1 KiB as tenant "acme" through both gateways at once for 4 seconds
    Then what was acknowledged in those seconds is at most 40 KiB a second with its burst, and at least half of that
