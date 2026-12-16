# Export format choice: Delta, Iceberg and immutable Parquet

Status: prototype with an operator setting, default `delta`. `ExportConfig::format` chooses
`delta`, `iceberg` or `parquet`; the default keeps existing tables unchanged. No wire format or
node storage format changed. The Iceberg and immutable-Parquet paths are smaller than the Delta
path and listed with their limits below; the Delta path remains the default because it has the
full lifecycle and the existing acceptance/model history.

### Delta reader compatibility and Delta Kernel subset

The Delta replay reader was hardened using `delta-kernel-rs` 0.31 as reference and, for two pure
pieces, as adapted source (Apache-2.0; attribution in `NOTICE`):

- **Adapted from `delta_kernel/src/path_encoding.rs`:** Hadoop/RFC 2396 URI path encoding and
  decoding in `crates/node/src/export/delta.rs`. `uri`/`un_uri` use it and require the canonical
  encoding. Leader0-escaped partition directories contain only unreserved bytes and `%XX`, so the
  Hadoop encoding agrees with the previous `%`-only escaping on every path this node writes and
  existing table paths stay byte-identical; non-canonical or raw escapes from elsewhere are
  refused.
- **Adapted from `delta-kernel`'s log-path grammar (`path.rs`/`log_path.rs`):** relative paths
  under `_delta_log/` recognize commit, classic checkpoint, UUID checkpoint (`parquet` or `json`),
  multi-part checkpoint, CRC, compacted commit and staged commit (`_staged_commits/<version>.<uuid>.json`)
  names. Classic single-file checkpoints are read, CRC/staged/unknown files and nested non-log
  paths are ignored, and UUID or multi-part checkpoints are refused by name instead of silently
  skipped.
- **Checkpoint action order and standard fields:** checkpoints are snapshots, not ordered logs.
  `Table::of_checkpoint` validates every row and applies `protocol`/`metaData` first, preserving
  data-action order, so Kernel/delta-rs checkpoints with adds before metadata read correctly.
  Standard Kernel metadata fields (`name`, `description`, null feature lists) are accepted and
  preserved when this node writes its checkpoint; non-parquet formats, non-empty format options,
  unknown fields and non-empty feature lists are refused.
- **Trailing newline and strict action validation:** `Table::apply` accepts a complete final JSON
  action with no trailing newline (delta-rs writes one) while still refusing empty, blank,
  duplicate-action or truncated commits. Line action/field validation fails closed for unsupported
  table features (`readerFeatures`/`writerFeatures`, feature configuration keys), deletion vectors,
  row tracking, clustering providers, metadata format changes and unknown actions/fields;
  `commitInfo` lines are ignored as protocol metadata. Tests are in `export::delta::props` and
  `export::props` (`a_commit_without_a_final_newline_and_reordered_checkpoint_rows_read_back`,
  `unsupported_delta_features_and_actions_are_refused`,
  `uuid_and_multipart_checkpoints_are_refused_by_name`).

We did not link `delta_kernel` into the node: the benchmark in `bench/delta` showed comparable
append commits but ~2x build/binary/RSS cost (32.2 MB vs 10.5 MB stripped, 57.9 MiB vs 21.3 MiB
peak RSS) and an Engine/Arrow adapter would still need Leader0's custom tags, watermark checks,
dedup, deletion policy and `Ext` hooks. Its partition serialization/Hive escaping and full
action/schema modules were not copied because Leader0's partition columns are all strings and its
existing path escaping is format-fixed.

## TL;DR recommendation

- **Delta remains the default.** It has the mature delete, retention, compaction, checkpoint,
  shared-writer and `Ext` hook surface, and existing tables keep working.
- **Choose Iceberg when engines or catalog tooling want Iceberg semantics and time travel and
  scalar promoted columns are enough.** The native v2 writer uses the node's own Parquet writer
  (no Arrow/iceberg runtime dependency), supports identity partitions by topic/key/day/hour,
  typed scalar columns, dedup, stream deletes, remote retention, compaction and optimistic
  conditional metadata commits. DuckDB `iceberg_scan` and the official Iceberg Rust 0.10.1
  reader both read the result.
- **Choose immutable Parquet segments for a raw, append-only SQL sink with no table lifecycle
  (no deletes, retention, compaction or snapshots) where files-per-log is acceptable.** The
  existing segments protocol is reused; publication is conditional create per
  `(stream, writer, epoch, from_seq)` and the scheduled pass caches each log's validated end.
  Immutable Parquet is not a drop-in replacement for a table: file count and scan cost are much
  higher, and no event may be published while a conflict on its log is unresolved.
- Keep `delta` unless an operator has a concrete consumer requirement. Measure with
  `bench/formats` before changing an existing deployment; migrating between formats means a
  fresh prefix/replay or a separate migration job (never point two formats at one directory).

## What was built

`ExportConfig::format` (`crates/node/src/export.rs`):

| Value | Writer | Commit / progress | Lifecycle |
|---|---|---|---|
| `delta` (default) | unchanged Delta log + Parquet | versioned `_delta_log/v.json`, conditional create | deletes, retention, compaction, checkpoints, shared writers |
| `iceberg` | Iceberg v2 metadata JSON, Avro manifest list/manifests, Parquet data under `data/` | `metadata/v<N>.metadata.json` conditional create + best-effort `version-hint.text` | identity partitions, scalar columns, dedup, deletes, remote retention, compaction; optimistic catch-up |
| `parquet` | immutable Parquet segments under `segments-v1/topic=.../log-<writer>-<epoch>/<from_seq>.parquet` | conditional create per segment start; footer digest/chain validation | append-only; no deletes/retention/compaction/dedup/snapshots; unresolved conflicts hold the log and late conflict below published data is an error |

All three reuse `Exporter::read_log` / `source_batches` (durable WAL below `Wal::sync`, PCAP cold
reads, skipped counting), `rows_of`/`write_rows` and the upload limit. Iceberg adds
`apache-avro` (no Apache Iceberg crate and no Arrow runtime); the official Iceberg Rust crate is
used only by the POC in `bench/iceberg` for cross-reader verification. The ported PR #43 segment
code and benchmark are under `export/segments.rs` and `bench/segments`.

### Immutable Parquet conflict rule

`export/segments.rs::segment_conflict` checks `LocalNode::hidden_end(log)` before every read and
again before every PUT. If a contested batch is hidden at or after the log's current start, the
log waits and is not marked done (`pass_inner_segments` leaves it dirty); `contest` now notes the
log dirty so a quiet conflict is noticed. If a conflict is discovered below data already
published, the pass fails loudly (`immutable Parquet segments cannot be rewritten`) and reads it
again from the start; no object is overwritten or removed. A filter change requires a new
generation/prefix. This is modelled by `ExportSegments` (`crates/models/src/export.rs`):
disabling `conflict_gate` violates `NoConflict`; disabling create violates `Once`; disabling
winner adoption violates `Once`.

### Iceberg details

- Table layout: `metadata/v0.metadata.json` (empty table), `v<N>.metadata.json` per snapshot,
  `metadata/<snapshot>-m<rand>.avro` manifests, `metadata/snap-<snapshot>-0-<rand>.avro` manifest
  lists, `data/<rand>-<max_epoch>-<max_accept_ms>-<rows>.parquet`.
- Schema: envelope fields ids 1..8, promoted scalar columns next, then identity partition fields
  for `topic`, optional key, `dt`, optional `hr`; Parquet files carry Iceberg field ids and repeat
  the partition columns (required except optional key) so readers can project either the
  manifest partition tuple or the data file. Field ids and Iceberg JSON use `schema-id`, and
  Avro map fields preserve `logicalType: map` (apache-avro's text parser drops it, so
  `mark_logical_maps` restores it) — both were found by DuckDB POC failures.
- Manifests are incremental for appends and rewritten only when files are removed/compacted;
  entries carry inherited snapshot/sequence numbers for existing files. Snapshot summary carries
  `leader0.watermarks` changes (changed app ids only) and `leader0.removed` tombstones for purge
  after `compact_grace_ms`. Physical data files are deleted after grace by `purge_iceberg`.
- Refused metadata create loads the winner, verifies every log read this pass kept its old
  watermark, retries at the next version with removes/adds re-filtered, or stops with
  `another node ...` so the pass resets and re-reads. Compaction rechecks picked files are still
  live. This reuses the `ExportShared` CAS/watermark rules from the Delta path; the bounded
  `ExportSegments` model covers the immutable path.
- Limits: total/metrics maps in a data-file manifest entry are empty arrays (readers use
  Parquet column statistics and partition summaries); scalar columns only (map/list columns are
  refused); identity partitions only; no snapshot expiry/metadata cleanup yet (metadata JSON keeps
  snapshot history); later metadata file cleanup/tenancy-specific hooks/`Ext` are not included;
  `checkpoint_interval` is not used by Iceberg; version-hint CAS on non-file stores is
  best-effort by Update on stores that expose validators. `ExportConfig::check` refuses named
  `Ext` kinds for non-Delta formats.

## POCs and measurements

Local Linux host (AMD EPYC-Rome, 16 vCPU), release build, `FORMAT_BENCH` fixture from
`crates/node/tests/export_formats_bench.rs`, DuckDB 2.0.1 (`bench/formats/query.py`). Cases:
1 or 100 or 1,000 logs with five minutes of 600-event batches per log (3,000 rows/log), and
5,000 logs with one minute (600 rows/log); payloads ~200 B. Each format tested on the same WAL
with default 128 MiB target, no compaction/checkpoint. Millisecond wall times, one observation
per cell; `files` counts Parquet data objects.

| Logs | Format | Publish ms | Reopen ms | Files | Parquet MB |
|---:|---|---:|---:|---:|---:|
| 1 | delta | 22.78 | 0.93 | 1 | 0.125 |
| 1 | iceberg | 46.52 | 1.46 | 1 | 0.126 |
| 1 | parquet | 11.52 | 10.34 | 1 | 0.126 |
| 100 | delta | 671.36 | 1.33 | 1 | 10.17 |
| 100 | iceberg | 586.15 | 2.19 | 1 | 10.17 |
| 100 | parquet | 1319.06 | 1047.08 | 100 | 12.55 |
| 1,000 | delta | 5029.00 | 5.99 | 6 | 101.57 |
| 1,000 | iceberg | 5893.97 | 13.07 | 6 | 101.58 |
| 1,000 | parquet | 15361.68 | 11343.35 | 1,000 | 125.52 |
| 5,000 | delta | 10521.03 | 50.01 | 6 | 100.99 |
| 5,000 | iceberg | 7344.32 | 45.49 | 6 | 101.01 |
| 5,000 | parquet | 116291.59 | 31368.43 | 5,000 | 134.60 |

DuckDB 2.0.1 scan times (ms; median of five warm runs; all formats matched row count and hash):
`EXPLAIN` / aggregate / writer filter:

| Logs | Format | EXPLAIN | Aggregate | Writer filter |
|---:|---|---:|---:|---:|
| 1 | delta | 10.65 | 17.07 | 17.89 |
| 1 | iceberg | 2.95 | 4.73 | 4.49 |
| 1 | parquet | 2.54 | 3.51 | 6.22 |
| 100 | delta | 13.93 | 38.70 | 23.11 |
| 100 | iceberg | 3.35 | 28.93 | 8.23 |
| 100 | parquet | 6.32 | 24.93 | 16.77 |
| 1,000 | delta | 11.33 | 104.34 | 46.72 |
| 1,000 | iceberg | 3.48 | 57.07 | 9.63 |
| 1,000 | parquet | 45.60 | 158.93 | 96.84 |
| 5,000 | delta | 26.51 | 164.45 | 39.14 |
| 5,000 | iceberg | 3.36 | 121.22 | 9.41 |
| 5,000 | parquet | 235.84 | 984.44 | 879.61 |

Observations:

- Iceberg's metadata/commit path is close to Delta at scale (about 30% faster at 5,000 logs
  here, about 17% slower at 1,000 in this run; reopen 5-13 ms) and its DuckDB scan is faster
  than `delta_scan` in DuckDB 2.0.1 on these fixtures. Its Parquet output is within ~0.02% of
  Delta's bytes. This is a viable performant option; the variance at 1,000 logs is single-run
  noise, not a claim of a fixed speedup.
- Raw immutable segments are exact-by-log and cheap at tiny scale, but publish time scales with
  log count (conditional PUT per log and re-creation of many objects), files multiply 1,000x, and
  DuckDB glob/planning cost dominates broad scans. A downstream rewrite/compaction is needed for
  analytics; see `docs/IMMUTABLE-PARQUET.md`.
- Reopening a fresh immutable exporter replays the chain from zero (validated digests), which is
  why its reopen time grows; an exporter that stays up resumes from its cached cursor.

### Cross-reader POCs (`bench/iceberg`)

```sh
cd bench/iceberg
cargo run --offline --release -- read /path/to/leader0-iceberg-table
cargo run --offline --release -- write /tmp/official-iceberg 1000
```

- Official Apache Iceberg Rust 0.10.1 (`StaticTable` + Arrow scan) read our 100-log fixture:
  `rows=300000 seq_sum=449850000`, exactly the fixture's count and sum; it also reads the table
  DuckDB reads.
- The official crate's `fast_append` POC wrote a one-file/1,000-row table that DuckDB
  `iceberg_scan` read (`count=1000`, `sum(seq)=499500`), confirming the format conventions on
  both sides. Official writer + Arrow/parquet-58 build is heavy (fresh release build ~112 s,
  stripped 24 MB binary) versus our dependency only on `apache-avro`; this motivated the native
  lightweight writer in `crates/node` rather than linking the official crate into the node.

## Reproduce

```sh
export FORMAT_BENCH=$(mktemp -d)
CARGO_PROFILE_RELEASE_DEBUG=0 FORMAT_BENCH=$FORMAT_BENCH FORMAT_LOGS=1,100,1000 \
  cargo test --release --offline -p leader0-node --features export \
  --test export_formats_bench -- --ignored --nocapture
python3 -m venv "$FORMAT_BENCH/venv"
"$FORMAT_BENCH/venv/bin/pip" install duckdb==2.0.1
"$FORMAT_BENCH/venv/bin/python" bench/formats/query.py "$FORMAT_BENCH"
CARGO_PROFILE_RELEASE_DEBUG=0 FORMAT_BENCH=$FORMAT_BENCH FORMAT_LOGS=5000 \
  cargo test --release --offline -p leader0-node --features export \
  --test export_formats_bench -- --ignored --nocapture
```

POC scripts and commands:

- `crates/node/src/export/segments.rs::model_segments` (CAS race, stale winner adoption,
  conflict gate/scheduling/restart) and `export/iceberg.rs::model_iceberg` (round trips,
  partitions/columns/dedup, delete/retention/compaction, reopen, refused commit catch-up and
  stale-watermark stop).
- Acceptance: `export.feature` adds `as "iceberg"` (DuckDB `iceberg_scan`, crash recovery,
  deleted stream) and `as "parquet"` (DuckDB `read_parquet`, crash recovery) scenarios.

## Formal verification and limits

- `crates/models/src/export.rs`: `ExportSegments` (5 configs, 28 states) checks immutable
  segments: no overlapping/duplicate events, no hidden-conflict publication, and failing gates
  for conflict-gate off (`NoConflict`), conditional create off (`Once`) and winner adoption off
  (`Once`), plus reachability (`Reached`). Iceberg commit CAS reuses the existing `ExportShared`
  / `ExportFenced` shared-table model rules; its metadata/manifest/Avro codecs and damage
  refusals are covered by `export::iceberg::model_iceberg` tests (codec round trips, truncated
  manifest/list refusal, schema/metadata mismatch refusal) and the node's `props` formal-coverage suite.
- Not verified yet for the new paths: crash between manifest PUT and metadata PUT (orphans are
  not read by the snapshot; cleaned by bucket lifecycle like Delta); snapshot expiry/time travel
  cleanup; S3 conditional Update semantics for `version-hint.text` under concurrent writers
  (handled by listing metadata on reopen; hint should be treated as a reader convenience);
  schema evolution or map/list columns for Iceberg; immutable Parquet principal deletion/retention
  protocol (deliberately out of scope; keep source/output or discard the whole prefix with writers
  stopped). The Iceberg writer refuses map/list columns and named `Ext` kinds rather than
  silently diverging.
