@metrics
Feature: A node's metrics and its readers' positions do not grow with the number of sessions
  With a stream per session, a series per reader group and stream would grow for as long
  as the node runs, and so would a position per group and stream. Readers of a class's streams
  are counted under the class, each tenant's traffic under its token's prefixes, and a position
  expires with its stream's age limit.

  @enterprise
  Scenario: Readers of a class's streams are one series, however many sessions there are
    Given a 3-node cluster with 1 MiB segments, where stream "acme/*" retains 2 MiB
    When 5 sessions of 20 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 5 positions under class "acme/*"
    And the number of series in node 0's metrics is noted
    When 20 more sessions of 20 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 25 positions under class "acme/*"
    And node 0's metrics have as many series as noted

  @enterprise
  Scenario: A tenant's traffic is counted under its prefix, and no token is in the metrics
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    Then node 0's metrics count the tenant's appends under "acme/" and name no token
    And node 1's metrics count the tenant's appends under "acme/" and name no token

  @enterprise
  Scenario: A reader's position expires with its stream's age limit, on every node
    Given a 3-node cluster with 1 MiB segments, where stream "acme/*" keeps 5 seconds
    When 3 sessions of 5 batches are written under "acme/" and a reader group commits a position in each through node 1
    Then node 1's metrics count 3 positions under class "acme/*"
    And within 20 seconds no node holds a position of the reader group in a stream under "acme/"
    When node 1 is killed and restarted
    Then within 20 seconds no node holds a position of the reader group in a stream under "acme/"

  @community
  Scenario: A node counts what its index holds in RAM
    What a node's memory grows with besides its dedup ids is its index: its writer logs, their
    and their streams' ranges per sealed segment, and the batches of the active segment
    (nothing said which of them grew).
    Given a 1-node cluster with 1 MiB segments
    When 3 writers each append 4 batches of 500 bytes with 1 copies
    Then node 0's metrics count 3 writer logs and 12 batches in its index

  @community
  Scenario: Clients that connect to the metrics port and send nothing do not hold it
    The metrics port takes no token. A client that connected and sent nothing held a task of
    the node for good, and as many as it opened.
    Given a 1-node cluster with 1 MiB segments
    Then 50 clients that connect to node 0's metrics port and send nothing are let go within 10 seconds, and a scrape is answered meanwhile

  @mesh-cost
  Scenario: Peers omit frontiers outside the asking node’s placement
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When a writer appends 3 batches of 1000 bytes to stream "session-1" with 3 copies
    And repair has run on every node
    Then the repair metrics show peer requests and no discarded frontiers

  @mesh-cost
  Scenario: A caught-up repair asks for inventory without fetching matching lists
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When repair has run on every node
    Then the next repair asks each peer for inventory without asking for placement
