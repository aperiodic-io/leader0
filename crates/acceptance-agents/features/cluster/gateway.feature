@cluster @gateway
Feature: Tenants reach the cluster through the gateway and nothing else
  A tenant is given the gateway's address and a token. Its SDK talks to the gateway as it
  would to a node: it appends, reads, lists and deletes the streams under its prefix. The
  gateway holds nothing: a node may die behind it and the gateway itself may be killed, and
  what was acknowledged is still read back. The nodes themselves do not know the tenant.

  Scenario: A tenant's sessions survive a node's death and the gateway's restart
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 20 batches of 500 bytes to stream "acme/session-1" with 2 copies
    Then the tenant "acme" reads 20 batches of stream "acme/session-1" from every node
    And the tenant "acme" lists streams "acme/session-1" under "acme/" through every node
    And no node takes the token of tenant "acme" itself
    When node 1 is stopped
    And the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-2" with 2 copies
    Then the tenant "acme" lists streams "acme/session-1, acme/session-2" under "acme/" through every node
    When node 1 is started
    And the gateway is killed and restarted
    Then the tenant "acme" reads 20 batches of stream "acme/session-1" from every node
    And the tenant "acme" reads 10 batches of stream "acme/session-2" from every node

  Scenario: A batch sent again after its answer was lost is stored once, and its sender told it was stored already
    A client that hears nothing sends its batch again. It is told that the batch is stored, and
    that it was before: a gateway that counts what a tenant stores counts it once.
    The node the gateway asks first about the stream is down: another says so in its place.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends a batch of 500 bytes to stream "acme/session-1" and loses its answer
    And node 1, the one the gateway asks first about stream "acme/session-1", is stopped
    And the tenant "acme" sends that batch of 500 bytes to stream "acme/session-1" again
    Then the tenant is told the batch is stored, and was before it was sent again
    When node 1 is started
    Then the tenant "acme" reads 1 batches of stream "acme/session-1" from every node

  Scenario: A tenant follows more streams than its feeds would hold, with one feed, past a node's death
    A tenant's feeds are 4,096 at most, one a stream: a feed of several streams is one for any
    number of them. When the node it is on dies it ends, and the tenant opens it again with
    the streams it holds.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" follows 5000 streams under "acme/follow-" with one feed
    Then a batch appended to each of 50 of those streams reaches the tenant's feed
    When the node the tenant's feed is on is killed
    Then the tenant's feed ends, and opened again with its streams it holds them all
    And a batch appended to each of 50 of those streams reaches the tenant's feed

  # `feed_wake_batch_ms`: a feed of several streams woken from idle waits a little before it
  # reads, so one pass takes every member that woke meanwhile.

  Scenario: A tenant's feed of several streams that waits after each wake still gets every batch, past a node's death
    Given nodes whose feeds of several streams wait 300 ms after a wake before they read
    And a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" follows 500 streams under "acme/follow-" with one feed
    Then a batch appended to one of those streams reaches the tenant's feed no sooner than 300 ms after its append began
    And a batch appended to each of 100 of those streams reaches the tenant's feed
    When the node the tenant's feed is on is killed
    Then the tenant's feed ends, and opened again with its streams it holds them all
    And a batch appended to each of 100 of those streams reaches the tenant's feed

  @fault
  Scenario: A tenant appends and reads while the node the gateway asks first is frozen
    A frozen node takes a connection and answers nothing. The tenant's SDK waits for the gateway
    as long as the gateway waits for a node, so the gateway goes on to the stream's other nodes
    before that.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And the node the gateway asks first about stream "acme/session-1" is frozen
    And the tenant "acme" appends 20 batches of 500 bytes to stream "acme/session-1" with 2 copies
    Then the tenant "acme" reads 20 batches of stream "acme/session-1" from every node

  @fault
  Scenario: A tenant lists and deletes its streams as soon as a node is frozen
    The node that takes a list or a delete asks every other node. A frozen one answers nothing,
    and the tenant's SDK waits 1.5 s in all.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And a node the gateway does not ask first about stream "acme/session-1" is frozen
    And the tenant "acme" deletes stream "acme/session-1" with one request
    Then the tenant "acme" reads 0 batches of stream "acme/session-1" from every node
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-2" with 2 copies
    Then the tenant "acme" lists streams "acme/session-2" under "acme/" through every node

  Scenario: A delete a node took and did not answer is said unknown, and not sent to another node
    A delete forgets the writers a stream has when it is applied. Sent again after a node took
    it, it would also forget a writer that started in between, whose batches were acknowledged.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 3 copies
    Then the tenant "acme" reads 10 batches of stream "acme/session-1" from every node
    When the node the gateway asks first about stream "acme/session-1" is frozen
    Then the tenant "acme"'s delete of stream "acme/session-1" is said to be of unknown outcome
    And every node but the one the gateway asks first about stream "acme/session-1" still serves its 10 batches
    When the frozen nodes run again
    Then within 30 seconds stream "acme/session-1" holds no batch on any node

  # A reader's empty poll says that it read every acknowledged batch. The tenant's SDK takes the
  # gateway for all of the stream's nodes, and one that was down for the batches has none.
  Scenario Outline: Through the gateway, a reader is not told it read everything by node <node>, which missed the batches
    Given a 3-node cluster with 4 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When node <node> is stopped
    And a writer appends 2 batches of 2000 bytes to stream "acme/s" with 2 copies
    And the operator sets "repair_interval_ms" to 3600000 in node <node>'s config
    And node <node> is started
    And node <node> says it has heard its peers since it started, within 10 seconds
    Then the SDK of tenant "acme" reads both events of stream "acme/s" and commits past them

    Examples:
      | node |
      | 0    |
      | 1    |
      | 2    |

  # A reader whose position names many writers shortens it by what the stream's nodes say they
  # hold, and drops a writer's older start once it read all of it: by every node's word.
  Scenario Outline: Through the gateway, a reader's long position is not shortened past an event node <node> missed
    Given a 3-node cluster with 4 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When group "g" of tenant "acme" reads and commits an event each of writer "w" and 1100 others of stream "acme/s"
    And node <node> is stopped
    And writer "w" of stream "acme/s" sends a second event, which 2 nodes take
    And the operator sets "repair_interval_ms" to 3600000 in node <node>'s config
    And node <node> is started
    And node <node> says it has heard its peers since it started, within 10 seconds
    And writer "w" of stream "acme/s" starts again and sends an event, which 3 nodes take
    Then group "g" of tenant "acme", resumed, reads writer "w"'s second event of stream "acme/s" and the one after its start

    Examples:
      | node |
      | 0    |
      | 1    |
      | 2    |

  # A tenant's SDK asks the gateway as one node, and its frames door merges the stream's nodes as
  # the SDK does.

  Scenario Outline: Through the gateway, the newest values hold a put that node <node> missed
    Given a 3-node cluster with 4 MiB segments, where stream "acme/state" is compacted
    And a gateway where tenant "acme" holds a token for "acme/"
    When the SDK of tenant "acme" puts key 0 = 10 to stream "acme/state"
    And node <node> is stopped
    And the SDK of tenant "acme" puts key 1 = 11 to stream "acme/state"
    And the operator sets "repair_interval_ms" to 3600000 in node <node>'s config
    And node <node> is started
    Then the SDK of tenant "acme" reads the newest values of stream "acme/state" as 0 = 10, 1 = 11

    Examples:
      | node |
      | 0    |
      | 1    |
      | 2    |
