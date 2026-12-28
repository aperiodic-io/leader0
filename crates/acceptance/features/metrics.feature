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
