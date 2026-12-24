@metrics
Feature: A node's metrics and its readers' positions do not grow with the number of sessions
  With a stream per session, a series per reader group and stream would grow for as long
  as the node runs, and so would a position per group and stream. Readers of a class's streams
  are counted under the class, each tenant's traffic under its token's prefixes, and a position
  expires with its stream's age limit.

  @node
  Scenario: A tenant's traffic is counted under its prefix, and no token is in the metrics
    Given a 1-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 1 copies
    Then node 0's metrics count the tenant's appends under "acme/" and name no token

  @community
  Scenario: A node counts what its index holds in RAM
    What a node's memory grows with besides its dedup ids is its index: its writer logs, their
    and their streams' ranges per sealed segment, and the batches of the active segment
    (nothing said which of them grew).
    Given a 1-node cluster with 1 MiB segments
    When 3 writers each append 4 batches of 500 bytes with 1 copies
    Then node 0's metrics count 3 writer logs and 12 batches in its index

  @community
  Scenario: A node says what its appends waited for and who held it up
    An append that is slow while the disk is not waited for a lock, and nothing said which, nor
    what held it: here the checkpoints and evictions of many small streams.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and:
      | hot_streams_bytes | 1048576 |
    When 10000 streams named "m/" each get a batch of 100 bytes with 1 copy, 512 in flight
    Then node 0's metrics count the waits for its store's lock and name what held it longest
    And node 0's metrics count no wait for a dedup lock, which it was not configured for

  @community
  Scenario: A scrape names a thousand readers of streams no class covers, counts the rest and wakes no idle stream
    Each had two series of its own, and each scrape woke all of their streams to count their
    lag, under the lock appends wait for. The lag of an idle stream's readers is said all the
    same, from the node's start on.
    Given a 1-node cluster of nodes limited to 512 MiB of memory each, with 1 MiB segments and:
      | hot_streams_bytes | 262144 |
    When 1003 sessions of 3 batches are written under "free/" and a reader group commits a position in each through node 0
    And 2000 streams named "m/" each get a batch of 1000 bytes with 1 copy, 512 in flight
    Then node 0 holds at least 1500 streams only on disk
    And a scrape of node 0 names 1000 readers' lag, counts 3 more and wakes no stream
    When node 0 is killed and restarted
    Then a scrape of node 0 names 1000 readers' lag, counts 3 more and wakes no stream

  @community
  Scenario: Clients that connect to the metrics port and send nothing do not hold it
    The metrics port takes no token. A client that connected and sent nothing held a task of
    the node for good, and as many as it opened.
    Given a 1-node cluster with 1 MiB segments
    Then 50 clients that connect to node 0's metrics port and send nothing are let go within 10 seconds, and a scrape is answered meanwhile

  @mesh-cost @core
  Scenario: Peers omit frontiers outside the asking node’s placement
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When a writer appends 3 batches of 1000 bytes to stream "session-1" with 3 copies
    And repair has run on every node
    Then the repair metrics show peer requests and no discarded frontiers

  # Every node asks every peer, each repair pass, which list of nodes it goes by
  # (crates/models/src/list_pull.rs): a peer that goes by the asker's own says so in place of
  # sending it, or the bytes a quiet cluster sends grow with the cube of its nodes.
  @mesh-cost @cluster
  Scenario: Peers send a list of nodes only to a node that goes by another, and a node killed through a change still learns it
    Given a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    Then 5 more repair passes of every node bring it no list of nodes
    When node 2 is killed
    And the operator gives the list of all 3 nodes while node 2 is down
    And node 2 is started
    And the cluster has settled
    Then every node up goes by list 2
    And node 2's metrics say a peer sent it a list of nodes
    And 5 more repair passes of every node bring it no list of nodes

  # A node keeps no connection to a peer it has nothing to ask of (crates/models/src/peer_link.rs):
  # a socket and its tasks at both ends, for each two nodes of the cluster. The peer still reads as
  # up, or an alert on it would fire for each idle one.
  @mesh-cost @cluster
  Scenario: A node closes its idle connections to its peers, says they are up, and opens them again for an append
    Given a 3-node cluster with 1 MiB segments
    When the operator sets "repair_interval_ms" to 3600000 in node 0's config
    And the operator sets "peer_idle_ms" to 500 in node 0's config
    And node 0 is killed and restarted
    And a writer appends a batch to stream "s" through node 0 with 3 copies
    Then within 20 seconds node 0's metrics count 0 open connections to peers and 2 peers up
    When a writer appends a batch to stream "t" through node 0 with 3 copies
    Then within 20 seconds node 0's metrics count 0 open connections to peers and 2 peers up
