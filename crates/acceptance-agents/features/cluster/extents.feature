@cluster @extents
Feature: A session's re-sent context is stored once
  Every request of an agent repeats the conversation so far. An extents producer stores each
  request as a zstd frame with the request before it as its prefix, and an extents reader puts
  the requests back together. The broker stores the result as any events: they replicate, repair
  and survive a restart as such, and its retention trims them as such.

  Scenario: A session's requests take a tenth of their bytes and come back whole, through a node's restart
    Given a 3-node cluster with 8 MiB segments
    When the SDK sends a session of 200 requests to stream "acme/session-1" as an extents producer
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    And stream "acme/session-1" holds less than a tenth of the bytes the session sent
    When node 1 is killed and restarted
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    And an extents SDK reader that stops inside the session and resumes from its position reads every request of stream "acme/session-1" once
    And a reader without the SDK's state gets request 150 of stream "acme/session-1" from a node, byte for byte

  Scenario: A class of sessions keeps a request with its bytes and closes a session gone idle
    Given stream "acme/*" is to be an extents class
    And a 3-node cluster with 1 MiB segments, where stream "acme/*" keeps 12 seconds
    When the SDK sends a session of 30 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And 7 seconds pass
    Then the extents producer's next request fails, and it refuses every request after it
    When the SDK sends a session of 30 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And 7 seconds pass
    And retention has run on every node
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte

  Scenario: A request one node's retention took ahead of the others is read from a node that holds it
    # (the SDK asks node 0 first for this stream's requests)
    Given a 3-node cluster with 1 MiB segments
    And class "acme/*" of node 0 keeps at most 400000 bytes a stream
    When the SDK sends a session of 200 requests to stream "acme/session-0" as an extents producer that resets every 8 requests
    And retention has run on node 0
    Then a reader without the SDK's state gets request 0 of stream "acme/session-0" from a node, byte for byte

  Scenario: A request only a node that is down still holds reads as gone, and is read once it is back
    Given a 3-node cluster with 1 MiB segments
    And class "acme/*" of node 0 keeps at most 400000 bytes a stream
    And class "acme/*" of node 1 keeps at most 400000 bytes a stream
    When the SDK sends a session of 200 requests to stream "acme/session-0" as an extents producer that resets every 8 requests
    And retention has run on node 0
    And retention has run on node 1
    And node 2 is killed
    Then a node answers that request 0 of stream "acme/session-0" is gone
    When node 2 is started
    Then a reader without the SDK's state gets request 0 of stream "acme/session-0" from a node, byte for byte
