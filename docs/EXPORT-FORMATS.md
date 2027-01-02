# Export formats: Delta and Iceberg

`export.format` chooses the table the export writes: `delta` (the default) or `iceberg`. The
default keeps existing tables unchanged; no wire format or node storage format changed. A
table's format is fixed: a node refuses a table root that holds the other format's table (a
second table beside the first would export every event again), and `export.format = "parquet"`
is refused at config load (see "Immutable Parquet" below). Moving a table between formats means
a new prefix and a fresh export.

## Recommendation

- **Delta stays the default.** It has the full lifecycle (deletes, retention, compaction,
  checkpoints, shared writers, `Ext` hooks) and the longest acceptance and model history.
- **Choose Iceberg when engines or catalog tooling want Iceberg.** The native v2 writer uses the
  node's own Parquet writer and `apache-avro` (no Arrow or Iceberg runtime in the node). It
  writes identity partitions (topic, key, day, hour), typed scalar columns, dedup, stream
  deletes, remote retention and compaction. DuckDB's `iceberg_scan` and the Apache Iceberg Rust
  0.10.1 reader both read the result.

## Iceberg: what is written

- `metadata/v0.metadata.json` (the empty table), then `v<N>.metadata.json` per snapshot;
  `metadata/<snapshot>-m<rand>.avro` manifests; `metadata/snap-<snapshot>-0-<rand>.avro`
  manifest lists; `data/<rand>-<min_epoch>-<max_epoch>-<max_accept_ms>-<rows>.parquet` data
  files (the oldest and newest epoch of their rows). A table with a name of another shape is
  refused at load, naming the file.
- Schema: envelope field ids 1..8, promoted scalar columns next (config order), then the
  identity partition columns. Data files carry the Iceberg field ids. The schema and partition
  spec are fixed for a table: a config that differs is refused on load.
- Each snapshot's summary holds every log's watermark (`leader0.watermarks`) and the files
  removed but not yet deleted (`leader0.removed`). The node reads the current snapshot only, so
  an engine's `expire_snapshots` loses nothing. The metadata keeps the newest 100 snapshots.
- Physical data files are deleted `compact_grace_ms` after a snapshot stopped listing them, and
  only under `data/`.

### Commit and crash rules (modelled in `ExportIceberg`)

- The next metadata version is created with `PutMode::Create`. A refused create reloads the
  newest version and goes on only if every log this pass read still has the watermark it read;
  else the pass is read again from the table. A commit adds its files and moves the watermark in
  one snapshot, and a compaction moves no watermark.
- A node loads by listing `metadata/` and reading the newest version, never by the hint. A crash
  after the data files and before the metadata leaves orphan files, never a lost or repeated
  row; a commit whose answer is lost is seen on reload with its watermark.
- A manifest is read at the length its list records, with the file count it records, and the
  snapshot's `total-data-files` must be the files read: a cut Avro file is refused, not read as
  fewer files.
- `metadata/version-hint.text` is a reader convenience. It is only raised, conditionally where
  the store has validators, and put at the newest version when a node loads the table. On a
  store without validators two writers racing can lower it; a reader then sees an older, whole
  snapshot until the next commit. The table's single exporter (the stream's archiver) makes
  this rare. A store without conditional create refuses to commit, loudly.
- Limits found in review and left open: the node needs every `v<N>.metadata.json` from `v0`
  (do not delete old metadata versions, and do not run an age-based lifecycle rule or
  `remove_orphan_files` on `metadata/` or `data/`: current manifests and data files are old);
  a data file is deleted `compact_grace_ms` after it left the current snapshot, so time travel to
  an older kept snapshot may find files gone; the metadata is rewritten from the fields this node
  models, so refs (tags, branches) and statistics an engine adds are not kept, and a snapshot
  older than the newest 100 goes even if a tag names it; every kept snapshot repeats the
  watermark map, so metadata grows with the number of logs times 100.
- Not supported: map and list columns, `export.kind` other than the default, schema evolution,
  time travel past the kept snapshots, deleting orphans (nothing does; see the limits above before adding a lifecycle rule).
- A file of the table is read within bounds (`spec/README.md`): a Parquet page
  inflates to 512 MiB at most and an Avro file's deflated blocks to 128 MiB, a Parquet file decodes to 1 GiB or 128
  times its size, and only the PLAIN, RLE and dictionary encodings are read. A file past them
  is refused by name. A commit writes, and a compaction merges, at most 512 MiB of events to one file
  (Delta's too); a compaction leaves a file it cannot read as it is, and says so in the log. A file
  merged by an earlier version that is past these bounds is refused too: the
  export goes on, and compaction leaves it out (but a spans file so of the agents' export stops that table
  while a messages file of its topic and day is due for removal: the spans that stay are read
  for the messages they name); a messages file so (the agents'
  export reads them before it writes there) stops that table's export, every topic of it, on each
  pass that writes its topic and day, until a Delta commit with a `remove` action for the file
  takes it out of the table (deleting the object alone leaves it listed, and the passes fail on
  the missing file). Removing it loses its messages: spans already exported name hashes that
  then match nothing, and the node deletes the object after `compact_grace_ms`, so copy it
  first. The `remove` needs `path` (as the log lists it), `deletionTimestamp` and `dataChange`
  (the node requires all three), and the commit file ends with a newline; a commit this node
  cannot read stops the table too. An event
  whose one row is past 512 MiB of values (millions of list items) is left out, logged and counted
  in `leader0_export_skipped_total`.
- A key value that starts with `_` is stored with one more `_` (Delta's rule too), so
  `WHERE key = '_x'` finds nothing; `_other` is the overflow partition.

## A deleted stream's rows (both formats)

A file whose rows are all of a deleted stream is removed. One that holds a later writer's rows too
is written again without the deleted ones, at the next pass, whatever `export.compact_files` is
(the file it replaces is deleted `compact_grace_ms` later). The agents' messages table does the
same with a file of messages that deleted spans and others name. If a file it must read for this is
damaged or gone, the node says so in its log once and leaves what it would replace as it is, deleted
rows and all, until it restarts; the export goes on (the agents' export aside, where a damaged spans
file shares its topic and day with a messages file of deleted or expired spans alone: as above, that
stops the table). In a cluster, the node that exports the stream does it, so the rows wait while no
node does.

## A compactor beside the nodes (Delta, prototype)

By default a node merges the small files of the table it exports. `leader0-export-compactor` does
it in a process of its own instead, on any machine that reaches the table, so a merge takes none
of a broker's CPU or memory (the nodes still write a file again to drop a deleted stream's rows, as
above). Build it from source (no release ships it yet), and set
`export.compact_files` to 0 on the nodes:

It is a second writer of the table, so use it with a table in an object store: a `file://`
directory has one writer process, and the compactor refuses a `file://` table by name. Where the
nodes keep a table a scope (`<url>/<scope>`), give it the same url.

```sh
cargo build --release -p leader0-export --features export --bin leader0-export-compactor
leader0-export-compactor --config node.json --compact-files 10
```

It reads the `export` section of a node's config (or that section alone) for the table and its
store, and connects to no node: the table's log tells it all. After a delete a node commits the
epoch the stream is deleted below as a Delta `txn` (`leader0-floor:<stream>`), and the compactor
drops what is under it. `--once` makes one pass and exits, for a cron job. Killed at any moment it
loses nothing; two of them, or one beside nodes that compact too, waste work and merge no file twice.

- Delta tables of events only: no Iceberg, and not the agents' tables. Where the nodes keep a
  table a scope (`<url>/<scope>`, a tenant's id or `_`), the compactor finds each at every pass
  and merges it; one that does not read is reported and stops no other's. A node stamps a scope's
  table's metaData (`configuration` `leader0.scope`, the scope's name) when it makes it, and only a
  directory whose table says its own name is a scope's: a copy of one under another name, and a
  table made before the stamp, are left alone (a node alone's table, at the url, is merged as it is).
- It does not know a class's `remote_retention_ms`. It merges only files whose newest events were
  accepted on the same day (UTC), so an expired event may stay up to a day longer than its class
  says. The nodes still remove what expires.
- It logs each pass that fails (and with `RUST_LOG=debug` each merge), and serves no metrics.

## Delta reader compatibility

The Delta reader accepts what Delta Kernel and delta-rs write, using `delta-kernel-rs` 0.31 as
the reference and, for two pure pieces, as adapted source (Apache-2.0; `NOTICE`):

- Hadoop/RFC 2396 URI path encoding for `add` paths (`export/delta.rs`). Paths this node writes
  stay byte-identical; non-canonical escapes from elsewhere are refused.
- The `_delta_log/` file-name grammar: commits and classic checkpoints are read; CRC, staged and
  compacted files and nested paths are ignored; UUID and multi-part checkpoints are refused by
  name rather than skipped.
- Checkpoint rows in any order (protocol and metaData are applied first); `name`, `description`
  and null maps (`tags`, `configuration`) are accepted; a complete final commit line without a
  trailing newline is accepted while cut, blank and duplicate-action commits are refused.
- Table features, deletion vectors, row tracking, clustering, non-parquet formats and unknown
  actions or fields fail closed.

`delta_kernel` is not linked into the node: in a benchmark it matched append commits and cost
about twice the binary and memory (32.2 MB vs 10.5 MB stripped, 57.9 MiB vs 21.3 MiB peak RSS),
and an adapter would still need this node's tags, watermark checks, dedup and deletion policy.

## Measurements

Release build on one 16-vCPU host, the same WAL for each format, default 128 MiB target, no
compaction or checkpoint; 1, 100 and 1,000 logs with five minutes of 600-event batches each
(3,000 rows a log), and 5,000 logs with one minute (600 rows a log); payloads about 200 bytes.
DuckDB 2.0.1, median of five warm runs, one observation per cell. Milliseconds.

| Logs | Format | Publish | Reopen | Files | Parquet MB | EXPLAIN | Aggregate | Writer filter |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | delta | 22.78 | 0.93 | 1 | 0.125 | 10.65 | 17.07 | 17.89 |
| 1 | iceberg | 46.52 | 1.46 | 1 | 0.126 | 2.95 | 4.73 | 4.49 |
| 100 | delta | 671.36 | 1.33 | 1 | 10.17 | 13.93 | 38.70 | 23.11 |
| 100 | iceberg | 586.15 | 2.19 | 1 | 10.17 | 3.35 | 28.93 | 8.23 |
| 1,000 | delta | 5029.00 | 5.99 | 6 | 101.57 | 11.33 | 104.34 | 46.72 |
| 1,000 | iceberg | 5893.97 | 13.07 | 6 | 101.58 | 3.48 | 57.07 | 9.63 |
| 5,000 | delta | 10521.03 | 50.01 | 6 | 100.99 | 26.51 | 164.45 | 39.14 |
| 5,000 | iceberg | 7344.32 | 45.49 | 6 | 101.01 | 3.36 | 121.22 | 9.41 |

Iceberg's commit path is close to Delta's (faster at 5,000 logs, slower at 1,000: single-run
noise, not a fixed speedup), its output is within 0.02% of Delta's bytes, and DuckDB's
`iceberg_scan` was faster than `delta_scan` on these tables. The official Iceberg Rust reader read
a 100-log fixture to the exact row count and sum.

### Immutable Parquet: measured and dropped

An append-only format of immutable Parquet segments, one object per log and range, published by
conditional create, was built and measured against the same fixtures, then dropped. It is cheap
at one log (publish 11.5 ms, reopen 10.3 ms) but its cost grows with the number of logs:

| Logs | Publish ms | Reopen ms | Files | Parquet MB | DuckDB aggregate ms |
|---:|---:|---:|---:|---:|---:|
| 100 | 1319.06 | 1047.08 | 100 | 12.55 | 24.93 |
| 1,000 | 15361.68 | 11343.35 | 1,000 | 125.52 | 158.93 |
| 5,000 | 116291.59 | 31368.43 | 5,000 | 134.60 | 984.44 |

Files multiply a thousandfold, publish is 11x slower than Delta at 5,000 logs, a restart replays
the chain (31 s), a scan is 6x slower, and it has no deletes, retention or compaction. A table
format gives more for less, so `export.format = "parquet"` is refused at config load.
