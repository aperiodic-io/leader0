@export
Feature: An export class's sessions are rows of a Delta table
  A node's derived export (crates/cluster/tests/acceptance/features/export.feature) writes a class's events
  as Parquet files that engines read with no Leader0 decoder: a trace-codec session goes there
  as the requests its producer sent.

  Scenario: A trace-codec session exports as the requests its producer sent
    Given stream "acme/*" is to be an extents class
    And a 1-node cluster with 1 MiB segments
    And the operator exports class "acme/*" of node 0 to a directory every 200 ms
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And node 0 is killed and restarted
    Then within 30 seconds the export table holds stream "acme/session-1"'s session, its requests byte for byte, each once
