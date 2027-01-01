@gateway
Feature: Tenants reach the node through the gateway and nothing else
  A tenant is given the gateway's address and a token. Its SDK talks to the gateway as it
  would to a node: it appends, reads, lists and deletes the streams under its prefix. The
  gateway holds nothing: the node may die behind it and the gateway itself may be killed, and
  what was acknowledged is still read back. The node itself does not know the tenant.

  Scenario: A tenant's sessions survive the node's death and the gateway's restart
    Given a 1-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 20 batches of 500 bytes to stream "acme/session-1" with 1 copy
    Then the tenant "acme" reads 20 batches of stream "acme/session-1" from every node
    And the tenant "acme" lists streams "acme/session-1" under "acme/" through every node
    And no node takes the token of tenant "acme" itself
    When node 0 is killed and restarted
    And the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-2" with 1 copy
    Then the tenant "acme" lists streams "acme/session-1, acme/session-2" under "acme/" through every node
    When the gateway is killed and restarted
    Then the tenant "acme" reads 20 batches of stream "acme/session-1" from every node
    And the tenant "acme" reads 10 batches of stream "acme/session-2" from every node

  Scenario: A batch sent again after its answer was lost is stored once, and its sender told it was stored already
    A client that hears nothing sends its batch again. It is told that the batch is stored, and
    that it was before: a gateway that counts what a tenant stores counts it once.
    Given a 1-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends a batch of 500 bytes to stream "acme/session-1" and loses its answer
    And node 0 is killed and restarted
    And the tenant "acme" sends that batch of 500 bytes to stream "acme/session-1" again
    Then the tenant is told the batch is stored, and was before it was sent again
    And the tenant "acme" reads 1 batches of stream "acme/session-1" from every node

  Scenario: A tenant follows more streams than its feeds would hold, with one feed, past a node's death
    A tenant's feeds are 4,096 at most, one a stream: a feed of several streams is one for any
    number of them. When the node dies it ends, and the tenant opens it again with the
    streams it holds.
    Given a 1-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" follows 5000 streams under "acme/follow-" with one feed
    Then a batch appended to each of 50 of those streams reaches the tenant's feed
    When the node the tenant's feed is on is killed
    And the killed node is started
    Then the tenant's feed ends, and opened again with its streams it holds them all
    And a batch appended to each of 50 of those streams reaches the tenant's feed

  # `feed_wake_batch_ms`: a feed of several streams woken from idle waits a little before it
  # reads, so one pass takes every member that woke meanwhile.
  Scenario: A tenant's feed of several streams that waits after each wake still gets every batch, past a node's death
    Given nodes whose feeds of several streams wait 300 ms after a wake before they read
    And a 1-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" follows 500 streams under "acme/follow-" with one feed
    Then a batch appended to one of those streams reaches the tenant's feed no sooner than 300 ms after its append began
    And a batch appended to each of 100 of those streams reaches the tenant's feed
    When the node the tenant's feed is on is killed
    And the killed node is started
    Then the tenant's feed ends, and opened again with its streams it holds them all
    And a batch appended to each of 100 of those streams reaches the tenant's feed

  Scenario: A gateway whose config gives a tenant's token twice does not start
    One token is one tenant: a gateway checks its tokens once,
    for whichever doors it opens, and one with only its HTTP door refuses them as one with
    both does.
    Given a 1-node cluster with 1 MiB segments
    When the operator starts the service's gateway with only its HTTP door and tenant "acme"'s token given twice
    Then the gateway refuses to start, saying "a tenant's token is given twice", and nothing listens on its HTTP port

  Scenario: A gateway in front of a node of a protocol too old answers that it cannot serve, and logs which
    A gateway and its nodes are processes of their own and may be of different releases. One
    that cannot speak to its node says so to whoever runs it, with the node's number, and tells
    a client to come back: nothing of what it sent is taken for stored.
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a node that says peer protocol 17 takes the place of node 0
    Then an event of tenant "acme" for stream "acme/session-1" is answered 503
    And the gateway's log says "a node of peer protocol 17"
    When node 0 is back in its place
    Then an event of tenant "acme" for stream "acme/session-1" is answered 200

  Scenario: The gateway refuses what is not the tenant's
    Given a 1-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When a writer appends 5 batches of 500 bytes to stream "other/session-9" with 1 copy
    Then the tenant "acme" is refused an append to stream "other/session-1" and nothing is stored
    And the tenant "acme" is refused a read and a live feed of stream "other/session-9"
    And the tenant "acme" is refused the status of every node and a live feed of every stream
    And the tenant "acme" is refused a list of the streams under "other/"
    When the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-1" with 1 copy
    Then the tenant "acme" commits a position in stream "acme/session-1" at its writer's batch 2, and is refused one that names a writer the stream does not have

  Scenario: A tenant claiming an owned stream through the gateway is refused
    An owner counts a majority of the stream's nodes, and the gateway is one door to them all:
    through it an owner would count one node's promise as a majority's. The gateway refuses
    the owner's requests, before any node takes one.
    Given a 1-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    Then the tenant "acme" taking stream "acme/session-1" over is refused, as the gateway serves no owned stream, and no node took a promise

  # This gateway serves the tokens the operator writes in its config, each with its prefixes; a
  # tenant's rate, quotas and usage ledger, and the trace router, are for a gateway with its own admission.
  Scenario: The Community gateway refuses a tenant's rate, its usage and a router section, saying they need a gateway with its own admission
    Given a 1-node cluster with 1 MiB segments
    When the operator starts the Community gateway with tenant "acme"'s token at 64 KiB a second
    Then the gateway refuses to start, saying "append_bytes_per_s", and nothing listens on its HTTP port
    When the operator starts the service's gateway with a router section for tenant "acme"
    Then the gateway refuses to start, saying "the agent trace router runs in a gateway with its own admission", and nothing listens on its HTTP port
    Given the service's gateway where tenant "acme" holds a token for "acme/"
    Then the HTTP door answers 200 to a append of stream "acme/session-1" as tenant "acme"
    And a usage request as tenant "acme" is answered 404, saying "own admission"

  Scenario: A node and the gateway sent SIGTERM exit with status 0 within seconds
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a writer appends 40 batches of 1000 bytes to stream "session-1" with 1 copy
    Then node 0 sent SIGTERM exits with status 0 within 5 seconds
    And the gateway sent SIGTERM exits with status 0 within 5 seconds
    When node 0 is started
    Then node 0 holds exactly the writer's 40 batches

  @cluster
  Scenario: A tenant's appends go on while the node the gateway sends them to is frozen
    Given a 3-node cluster with 8 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 5 batches of 1000 bytes to stream "acme/session-1" with 2 copies
    And the node the gateway asks first about stream "acme/session-1" is frozen
    And the tenant "acme" appends 10 batches of 1000 bytes to stream "acme/session-1" with 2 copies
    And the frozen nodes run again
    Then the tenant "acme" reads 10 batches of stream "acme/session-1" from every node
