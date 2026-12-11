@export @enterprise
Feature: A cluster's export: each stream's archiver exports it, and another takes over when it dies
  An Enterprise cluster archives each stream from one of its nodes, the first of the stream's
  list whose heartbeat in the object store is fresh; the export follows it, to the table of the
  stream's tenant (`<url>/<tenant>`, the others' at `<url>/_`). When that node dies another
  node's heartbeat is the first fresh one, and it exports from the table's watermark on: each
  event is in the table once, the dead node's last commit and the new exporter's alike. Spans
  the gateway stored can be exported as an `otel_traces` table, which DuckDB queries by trace
  id and service name: every attribute a map, the GenAI ones typed, events and links as
  columns, and log records found with their spans by trace and span id. A tenant's traces are
  two tables, `<tenant>/spans` and `<tenant>/messages`: each call's span names its messages by
  hash, in order, and each distinct message of a conversation is stored once a day, so a
  conversation's repeated history is stored once and rebuilt by a join. The examples of
  the design notes, the page that shows how to query them, run as printed against them.

  Scenario: The node exporting a stream dies mid-export, and another node of the stream finishes the table, each event once
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And every node exports class "raw.*" to the export table every 200 ms
    When a writer appends 60 batches of 100 bytes to stream "raw.trades.binance" with 2 copies
    And the node that exports stream "raw.trades.binance" is killed once the export table holds a file of it
    And the writer appends 60 more batches within 30 seconds
    Then within 60 seconds the export table holds the writer's 120 events of stream "raw.trades.binance", each once

  Scenario: A deleted tenant's table is emptied, its files deleted from the export directory
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory
    And every node exports class "acme/*" to the export table every 200 ms
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When within 60 seconds the export table holds 5 events of stream "acme/session-1"
    And the operator deletes tenant "acme"
    Then within 60 seconds no Parquet file of stream "acme/session-1" is left in the export directory
