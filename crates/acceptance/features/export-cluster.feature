@export
Feature: A cluster's export: each stream's archiver exports it, and another takes over when it dies
  An Enterprise cluster archives each stream from one of its nodes, the first of the stream's
  list whose heartbeat in the object store is fresh; the export follows it, to the table of the
  stream's tenant (`<url>/<tenant>`, the others' at `<url>/_`). When that node dies another
  node's heartbeat is the first fresh one, and it exports from the table's watermark on: each
  event is in the table once, the dead node's last commit and the new exporter's alike. Spans
  the gateway stored can be exported as an `otel_traces` table, which DuckDB queries by trace
  id and service name: every attribute a map (a convention's typed), events and links as
  columns, and log records found with their spans by trace and span id. A tenant's traces are
  two tables, `<tenant>/spans` and `<tenant>/messages`: each call's span names its messages by
  hash, in order, and each distinct message of a conversation is stored once a day, so a
  conversation's repeated history is stored once and rebuilt by a join. The examples of
  the design notes, the page that shows how to query them, run as printed against them.

  @cluster
  Scenario: The node exporting a stream dies mid-export, and another node of the stream finishes the table, each event once
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And every node exports class "raw.*" to the export table every 200 ms
    When a writer appends 60 batches of 100 bytes to stream "raw.trades.binance" with 2 copies
    And the node that exports stream "raw.trades.binance" is killed once the export table holds a file of it
    And the writer appends 60 more batches within 30 seconds
    Then within 60 seconds the export table holds the writer's 120 events of stream "raw.trades.binance", each once

  @cluster
  Scenario: The node exporting a stream loses its disk, and no copy of a dedup id is exported again
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And every node exports class "raw" to the export table every 200 ms, with a dedup window of 300 seconds
    When writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then within 60 seconds the export table holds 1 event of stream "raw", with dedup key "t1"
    When the node that exports stream "raw" is replaced by an empty one
    And writers "c" and "d" each append an event with dedup key "t1" to stream "raw"
    And writers "e" and "f" each append an event with dedup key "t2" to stream "raw"
    And within 60 seconds the export table holds 2 events of stream "raw"

  # A batch past a gap is held unanswered till the gap fills, so no log gets far ahead of itself.
  @cluster
  Scenario: In a cell, a writer log held at a gap does not stop the other streams' export
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "edge" of node 0 to a directory every 200 ms
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When the writer of stream "edge" sends its batch 5 with 1 copy, and it is not acknowledged yet
    And a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    Then within 30 seconds the export table holds the writer's 20 events of stream "raw.trades.binance", each once
