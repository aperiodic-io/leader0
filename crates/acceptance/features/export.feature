@export @community
Feature: An export class's streams are a Delta or Iceberg table of Parquet files that engines read
  An operator gives a node an export table (`export`, a directory or a bucket) and marks a
  class to go there (`export: true`). The node writes the class's events as Parquet files under
  `topic=<stream>/dt=<day>/`, each once, and commits them in a Delta log of its own, so DuckDB's
  `delta_scan`, DataFusion, Spark or Trino read the topic with no Leader0 decoder. The table holds
  each event once across a crash, each dedup id once although the log holds it twice, nothing
  of a stream deleted, and a trace-codec session as the events its producer sent. An operator
  may promote JSON fields to typed columns and partition by a key under the topic; past
  `max_open_partitions` a commit's events go to `_other`, so a key of many values cannot turn a
  commit into as many PUTs. A partition's small files are merged into one (`compact_files`), and
  the Delta log is checkpointed (`checkpoint_interval`), so a reader's cost stays bounded.

  Scenario: DuckDB reads the exported topic, partitioned by topic and day
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When a writer appends 50 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    Then within 30 seconds DuckDB's delta_scan of the export table reads stream "raw.trades.binance"'s 50 events once each, under topic "raw.trades.binance" and day "1970-01-01", the one with no event time under the day it was accepted

  Scenario: A node killed while it exports resumes with no event twice and none lost
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When a writer appends 30 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And node 0 is killed once the export table holds a file of stream "raw.trades.binance"
    And node 0 is started
    And the writer appends 30 more batches within 30 seconds
    Then within 30 seconds the export table holds the writer's 60 events of stream "raw.trades.binance", each once

  Scenario: A deleted stream leaves the Delta table and the directory
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And a writer appends 20 batches of 100 bytes to stream "raw.trades.okx" with 1 copy
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And stream "raw.trades.binance" is deleted through node 0
    Then within 30 seconds the export table holds no event of stream "raw.trades.binance" and 20 of stream "raw.trades.okx"
    And within 30 seconds no Parquet file of stream "raw.trades.binance" is left in the export directory

  Scenario: Each dedup id is in the table once although the log holds it twice
    Given a 1-node cluster with 4 MiB segments
    And the operator exports class "raw" of node 0 to a directory every 200 ms
    When writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 2 events on node 0
    And within 30 seconds the export table holds 1 event of stream "raw", with dedup key "t1"
    When node 0 is killed and restarted
    And writers "c" and "d" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 4 events on node 0
    And within 30 seconds the export table holds 1 event of stream "raw", with dedup key "t1"

  Scenario: A restarted node skips a copy of a dedup id without reading the table's files
    Given a 1-node cluster with 4 MiB segments
    And the operator exports class "raw" of node 0 to a directory every 200 ms
    When writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then within 30 seconds the export table holds 1 event of stream "raw", with dedup key "t1"
    When node 0 is stopped
    And every Parquet file of the export table is gone from the directory
    And node 0 is started
    And writers "c" and "d" each append an event with dedup key "t1" to stream "raw"
    Then within 30 seconds node 0's metrics count 2 copies skipped by the export, and no failed pass

  Scenario: A cardinality bomb lands in _other, and a commit's PUTs stay bounded
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms, partitioned by the JSON field "/symbol" as "symbol" with at most 4 partitions a commit, with the double "price" from "/price"
    When a writer appends 10 batches of 50 JSON events, each of another symbol, to stream "raw.trades.binance"
    Then within 30 seconds the export table holds stream "raw.trades.binance"'s 500 events, each with its price, in at most 4 "symbol" partitions a commit and the rest under "_other"
    And node 0's metrics count 500 rows exported, in at most 5 files a commit

  Scenario: A node killed as it compacts the table leaves each event once, the partition merged
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 100 ms, merging a partition's files once it holds 2
    When a writer appends 10 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And node 0 is killed 6 times at a moment of its passes as it compacts the export table, the writer appending 5 batches a pass apart before each, and started again
    Then within 30 seconds the export table holds the writer's 40 events of stream "raw.trades.binance", each once
    And within 30 seconds each of the export table's partitions of stream "raw.trades.binance" is one file

  Scenario: A compactor beside the node merges the table's files, killed as it does and started again
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to the S3 stand-in every 100 ms, merging a partition's files once it holds 0
    When a writer appends 10 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And the operator runs the export's compactor with node 0's config, merging a partition's files once it holds 2
    And the compactor is killed 6 times at a moment of its passes, the writer appending 5 batches a pass apart before each, and started again
    Then within 30 seconds the export table holds the writer's 40 events of stream "raw.trades.binance", each once
    And within 30 seconds each of the export table's partitions of stream "raw.trades.binance" is one file
    And node 0's metrics count no merge of its own and no failed pass

  Scenario: A compactor is refused a table in a directory, which has one writer
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 100 ms, merging a partition's files once it holds 0
    When the operator runs the export's compactor with node 0's config, merging a partition's files once it holds 2
    Then within 10 seconds the compactor ends, saying "a file:// directory has one writer"

  Scenario: What was deleted leaves the table that a compactor beside the node merges
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to the S3 stand-in every 100 ms, merging a partition's files once it holds 0
    When the operator runs the export's compactor with node 0's config, merging a partition's files once it holds 2
    And a writer appends 20 batches of 100 bytes to stream "raw.trades.okx" with 1 copy
    And a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And stream "raw.trades.binance" is deleted through node 0
    Then within 30 seconds the export table holds no event of stream "raw.trades.binance" and 20 of stream "raw.trades.okx"
    And within 30 seconds each of the export table's partitions of stream "raw.trades.okx" is one file
    And within 30 seconds no Parquet file of stream "raw.trades.binance" is left in the export directory

  Scenario: A node exports on after a compactor's merge and the log's cleanup, each event in the table once
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to the S3 stand-in every 100 ms, merging a partition's files once it holds 0, with a checkpoint every commit
    When a writer appends 10 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And within 30 seconds the export table holds 10 events of stream "raw.trades.binance"
    And the writer appends 10 more batches within 30 seconds
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And the operator runs the export's compactor with node 0's config, merging a partition's files once it holds 2
    Then within 30 seconds each of the export table's partitions of stream "raw.trades.binance" is one file
    When within 30 seconds the export table's Delta log holds a checkpoint, and its commits up to it are deleted as Delta's log cleanup does
    And the writer appends 10 more batches within 30 seconds
    Then within 30 seconds the export table holds the writer's 30 events of stream "raw.trades.binance", each once

  Scenario: DuckDB and a restarted node read the table from its checkpoint, the commits before it deleted
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms, with a checkpoint every commit
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And within 30 seconds the export table's Delta log holds a checkpoint, and its commits up to it are deleted as Delta's log cleanup does
    And node 0 is killed and restarted
    And the writer appends 20 more batches within 30 seconds
    Then within 30 seconds DuckDB's delta_scan of the export table reads stream "raw.trades.binance"'s 40 events once each
    And within 30 seconds the export table holds the writer's 40 events of stream "raw.trades.binance", each once

  Scenario: A restarted node reads a table whose commits end with no final newline, as delta-rs writes them
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And node 0 is stopped
    And the export table's commits are rewritten as delta-rs writes them, with commitInfo and no final newline
    And node 0 is started
    And the writer appends 20 more batches within 30 seconds
    Then within 30 seconds the export table holds the writer's 40 events of stream "raw.trades.binance", each once

  Scenario: A node whose export table holds a damaged checkpoint says so at each pass, goes on serving, and leaves the table as it was
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms, with a checkpoint every commit
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And node 0 is stopped
    And one byte of the export table's newest checkpoint is damaged where the Parquet reader panicked on it
    And node 0 is started
    And the writer appends 20 more batches within 30 seconds
    Then node 0's log says "a damaged Parquet file" at 3 passes within 30 seconds
    And the export table's Delta log holds what it held when its checkpoint was damaged

  Scenario: A node whose export table holds a file that says it inflates to gigabytes refuses it by name, and goes on serving
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms, with a checkpoint every commit
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And node 0 is stopped
    And the export table's newest checkpoint is replaced by one whose page says it holds 2 GiB
    And node 0 is started
    And the writer appends 20 more batches within 30 seconds
    Then node 0's log says ".checkpoint.parquet: column c: a page that says it inflates to 2147483647 bytes" at 3 passes within 30 seconds
    And the export table's Delta log holds what it held when its checkpoint was damaged

  Scenario: A stream numbered past a Delta long, trimmed by retention, does not stop the other streams' export
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "edge" of node 0 to a directory every 200 ms
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    And class "edge" of node 0 keeps at most 2500 bytes a stream
    When a writer of stream "edge" sends its batch 9223372036854775806 with 1 copy
    And the writer of stream "edge" sends its batches 9223372036854775807 to 9223372036854775811 late
    And retention has run on node 0
    And the writer of stream "edge" sends its batches 9223372036854775812 to 9223372036854775812 late
    And a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    Then within 30 seconds the export table holds the writer's 20 events of stream "raw.trades.binance", each once
    And node 0 serves no batch 9223372036854775808 of stream "edge"

  Scenario: DuckDB reads the exported topic as an Apache Iceberg table
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms as "iceberg"
    When a writer appends 50 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    Then within 30 seconds DuckDB's iceberg_scan of the export table reads stream "raw.trades.binance"'s 50 events once each, under topic "raw.trades.binance" and day "1970-01-01", the one with no event time under the day it was accepted

  Scenario: A node killed while exporting Iceberg resumes with no event twice and none lost
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms as "iceberg"
    When a writer appends 30 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And node 0 is killed once the export table holds a file of stream "raw.trades.binance"
    And node 0 is started
    And the writer appends 30 more batches within 30 seconds
    Then within 30 seconds the export table holds the writer's 60 events of stream "raw.trades.binance", each once

  Scenario: A deleted stream leaves an Iceberg table
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms as "iceberg"
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And a writer appends 20 batches of 100 bytes to stream "raw.trades.okx" with 1 copy
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And stream "raw.trades.binance" is deleted through node 0
    Then within 30 seconds the export table holds no event of stream "raw.trades.binance" and 20 of stream "raw.trades.okx"

  Scenario Outline: A node refuses an export format it does not write, before it starts
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And node 0's config exports to a directory with the format "<format>"
    Then node 0 refuses to start, saying "<said>"

    Examples:
      | format  | said                                |
      | parquet | is not supported: it was measured   |
      | orc     | is unknown: use                     |
