@metrics
Feature: A node's metrics and its readers' positions do not grow with the number of sessions
  With a stream per session, a series per reader group and stream would grow for as long
  as the node runs, and so would a position per group and stream. Readers of a class's streams
  are counted under the class, each tenant's traffic under its token's prefixes, and a position
  expires with its stream's age limit.

  @community
  Scenario: Clients that connect to the metrics port and send nothing do not hold it
    The metrics port takes no token. A client that connected and sent nothing held a task of
    the node for good, and as many as it opened.
    Given a 1-node cluster with 1 MiB segments
    Then 50 clients that connect to node 0's metrics port and send nothing are let go within 10 seconds, and a scrape is answered meanwhile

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
