# Immutable Parquet writer segments

Status — integrated as the opt-in `export.format = "parquet"` choice, with `delta` still the
default. The scheduled pass now drives the immutable segment protocol (`pass_inner_segments`),
caches each log's validated end in memory, and refuses to export a log with an unresolved hidden
conflict (`export/segments.rs::segment_conflict`); a conflict discovered below published data is
an error rather than a rewrite. The file-count measurements rule out raw segments as the
default. For the format comparison, Iceberg integration, cross-reader POCs and recommendation,
see [docs/EXPORT-FORMATS.md](EXPORT-FORMATS.md). For a direct comparison of the existing table
code with Delta Kernel and delta-rs, see the [Delta library benchmark](../bench/delta/README.md).
The [shared Delta experiment](#shared-delta-experiment) below tests whether electing one writer
per table simplifies the current shared commit path.

## Reproduce

Run from the repository root with a local filesystem supporting conditional creation.

```sh
cargo test --locked -p leader0-node --features export --lib model_segments
```

The test opens a real local node, appends three keyed events and opens independent
exporters over the same temporary file store. It orders two creates deliberately so the
shorter proposal wins. The second proposer must observe 1 even though it has rows through
2. A fresh exporter must find 3. Inspect the two objects before the temporary directory
drops to see the raw rows. The payload's numeric field is promoted to a Parquet long.
The repeated key is deliberate.

For the integrated path, set `"format": "parquet"` in the node's `export` config. The node's
scheduled pass drains each export class's logs into segments, skipping a log while it has a
hidden conflict and keeping its cursor in memory. `exporter.export_segments(&node, &log)` remains
available for the standalone single-log experiment on a fresh URL: each call drains one log,
flushing a short tail immediately. The target counts key and payload bytes plus 32 per event,
checked after each row. This is a soft target, not a memory budget; encoded objects are capped at
256 MiB. It uses the normal store options, deadlines, upload admission when attached, Zstd writer
and typed projections. It ignores table partition, checkpoint, delay, compaction and dedup
settings (key/hour partitions are refused at config check). No new crate for this path.

## Contract and argument

Use one trusted scope, one fixed projection and one non-reused namespace. All proposers
must have a common origin of zero, unique log identities and contiguous readable history.
The store must linearize conditional creates for a key and expose the complete winner
on read. Prohibit overwrites, lifecycle expiration and removal. Writers must follow the
protocol. Readers see individual files, with no atomic view of a directory.

```text
segments-v1/topic=trades/log-collector-123/00000000000000000000.parquet
segments-v1/topic=trades/log-collector-123/00000000000000000001.parquet
```

Stream and writer use the export escape function before object-store path encoding.
The final dash separates the epoch. Treat the column inside the file as authoritative
for the original stream. Neither the end, event time, partition pressure, payload,
node identity, PCAP pack location nor a random suffix can affect the key.

1. Begin at zero. GET that exact key. On a hit validate and advance. No LIST ordering
   or local cursor is trusted.
2. On absence, read from the synced WAL or tier archive. Share the existing export
   batch reader, including acceptance-time fallback. Stop on no data. Reject a visible
   gap, known missing history, contested data or an ineligible log. Never jump to the
   local low watermark. An empty read alone cannot prove the epoch has ended.
3. Build a nonempty interval [start, end). PUT with Create. A successful response
   establishes end. On **any** error read the same key. If absent, propagate the error.
   If a winner exists, validate it even when its end exceeds the local proposal.
   A failed read leaves progress unknown. Retry the whole call later.
4. Recompute the footer from the actual rows, checking log identity, sequence continuity,
   checked arithmetic, row count and exact metadata. Replay the winner's range from
   source irrespective of local target. Fail on missing rows or different source digest.
   Resume at the validated exclusive end. A crash before PUT leaves no progress. A crash
   after publication is indistinguishable from another proposer winning.

Induct on the chain length. Only zero is initially reachable. If all reachable starts
through S name unique predecessors, at S at most one object can become visible. Every
successful continuation takes its strictly greater end. A stale proposal can only fail
or follow that same edge. Thus no two published intervals overlap for one log. This is
a safety argument under the assumptions above, not a liveness or replica consensus proof.
A proposer lacking the winner's suffix must wait for repair. Replacing a missing first
file [0,1) with [0,3) while [1,3) survives immediately breaks the argument.

## Footer v1 and source truth

All keys have prefix `leader0.`. Values are strings. Version 1 fixes field order.
`schema_version` is 1, `columns` is JSON for the ordered projection including sources,
`stream` and `writer` are original strings, and `epoch`, `from_seq`, `next_seq` and
`max_accept_ms` are decimal integers. `source_digest` is lowercase BLAKE3 hex over
each row in order, concatenating seq, event_time_us, key length, key, payload length,
payload. Integers are little-endian u64. Identity is compared separately. Acceptance
times can differ by replica so they are observations of the winner. The digest covers
source events, not derived cells, acceptance times or authentication of the object.

This is first-observed history. A synced append can still lose to a later repair.
A subsequent pass seeing different content stops at the conflicting object. Preserve
both sources for investigation. Never overwrite the winner. If canonical history is
required, block rollout until the broker exposes a finality boundary or publish a
corrected generation and explicitly switch readers. A change during a pass can escape
detection until replay. There is no global schema lock across logs. Change projections
by changing generation, even for an additive column.

## What readers get

Each file stands alone. A scan can mix moments, miss concurrent arrivals or see only
part of a writer's history. There is no time travel, atomic stream delete, multi-file
commit, table checkpoint, live-file manifest, global order or synchronous semantic
deduplication. PCAP remains the broker's recovery format. This dataset serves SQL.

For example, on a local copy in DuckDB, inspect metadata and derive a view only if
nonempty keys are permanent business identifiers within each stream.

```sql
SELECT * FROM parquet_kv_metadata('segments-v1/**/*.parquet');

CREATE VIEW raw_events AS
SELECT * FROM read_parquet('segments-v1/**/*.parquet', hive_partitioning = true);

CREATE VIEW trades AS
SELECT * FROM raw_events WHERE octet_length(key) = 0
UNION ALL
SELECT * FROM raw_events WHERE octet_length(key) > 0
QUALIFY row_number() OVER (
  PARTITION BY stream, key ORDER BY accept_ms, writer, epoch, seq
) = 1;
```

This keeps unkeyed rows and picks one redundant collector deterministically. Reusable
keys need a separate domain rule. A rolling suppression window may depend on the last
admitted event, so fixed time buckets cannot generally reproduce it.

## Rollout plan and decision gates

1. **Approve semantics.** Identify users requiring snapshots, immediate erasure,
   decoded traces, dedup windows or repaired history. Keep those on a managed sink
   until each dependency has a replacement. Decide whether first observation suffices
   for every remaining class. Keep the existing default throughout evaluation.
2. **Harden the reader.** Pin a durable frontier per bounded pass, yield fairly across
   writers and bound memory including decompression and promoted values. Exercise
   PCAP-only recovery, repacking, archive replacement, WAL rollover during reads,
   nonzero origins, gaps, ambiguous timeouts, damaged metadata and conflicting epochs.
   The current full replay costs one whole-object GET and source reread per segment
   plus a miss at the tail, with repeated WAL syncs. Long hot logs can monopolize a
   call. Add footer range reads and a validated per-log cursor with periodic full
   audits. Losing a cache must never permit a different starting key.
3. **Prove takeover.** Model two writers with unequal prefixes, crash before and after
   create, delayed replies, repair and stale reads. Check strict progress, no overlap
   and no skipping. Disable common origin, immutability and winner adoption individually
   and preserve counterexamples. Run process-kill tests during PUT and failover against
   each intended store. Verify concurrent Create, response loss, permissions and
   read-after-create there. The local test also races byte targets 1 and the default,
   checks the physical union, and replays against a second node with conflicting bytes.
   It does not simulate network loss or establish provider semantics.
4. **Design retention before enabling deletion.** Persist a monotonic per-log anchor
   naming generation, first retained sequence and predecessor digest. Advance it by
   compare-and-swap only over a verified chain of whole expired files. Publish a
   stream tombstone before removing an epoch. Require writers to refresh floors at
   restart and before create. Never interpret absence below the floor as permission
   to publish. Sweep stale objects below it repeatedly after a reader grace period.
   A paused writer can still PUT after checking the floor. Eventual deletion requires
   stale writers to stop and cleanup to keep running. Strict deletion requires fencing
   at storage or readers enforcing floors. Raw globs cannot promise it. Until this
   protocol is modeled and deployed, keep both source and output forever or discard
   the entire experiment with all writers stopped.
5. **Measure files and cost.** Benchmark 1, 100 and 1,000 active logs, sparse bursts
   and sustained traffic, 200-byte and large events, with size and 1/5/15/60-minute
   delay triggers. Add a per-log age trigger before testing delay. At 1,000 active
   logs × 10 events/s × 200 bytes, a five-minute flush produces 600,000 payload bytes
   per file and 288,000 files/day if size never triggers. This is arithmetic, not a
   benchmark. Compare ingest p99, export lag, peak RSS, PUT/GET/LIST volume, restart
   time, bytes scanned and DuckDB planning and execution for topic/hour and broad
   scans against Delta. Build hour/day compaction in a different prefix from a pinned
   set of input intervals. Validate counts and digests before switching a view. Never
   glob both generations. Keep table transactions in an optional external sink.
6. **Integrate explicitly.** Introduce a separate operator mode, generation and
   tenant-scoped URLs with independently enforced credentials. Refuse incompatible
   settings and mixed schema fingerprints. Wire background upload limits, scheduling,
   cancellation and metrics for blocked starts, conflicts, source lag, file sizes and
   divergence. Audit each Ext implementation for decoding across batch boundaries,
   zero or multiple output rows, side tables and commit callbacks. Keep these out
   of this one-row-per-sequence protocol until their own commit semantics are defined.
7. **Migrate and roll back.** Freeze a Delta version and protect its files from GC.
   Inventory only live adds after replaying checkpoints and removes. Record writer
   watermarks, schema, retention floors and outstanding repairs. Never remove
   `_delta_log` or glob that directory. It can contain orphans and retired files.
   Prefer rebuilding from complete source into a fresh generation. When history is
   missing, retain a read-only snapshot and start each log at a validated exclusive
   cut using the future anchor mechanism. A watermark alone cannot recover suppressed
   rows. Label that history as filtered. Verify coverage and business counts on both
   sides of each cut, shadow queries, then switch consumers as a unit. Keep Delta
   current during the rollback window. Revert the reader pointer on mismatch. Remove
   Delta-specific code only after the last dependent consumer and hook has moved.

## Gate 5 first pass — file count and cost

**Keep the draft experimental.** At three million events with a new epoch each
minute, raw segments took 7.1× as long to publish as Delta, used 33% more Parquet
bytes and took 9.6× as long to scan. A single downstream rewrite brought the
aggregate from 548 to 71 ms for a one-time cost of 2.05 s. On this workload about
five broad scans recover that rewrite time. Keeping both copies adds about 101 MB
and the rewrite does nothing for the original 5,000 creates or exporter recovery.

First test a validated cursor against repeated passes as history grows. Reopening
on just five minutes of steady data already spent 10.3 seconds validating history.
A cursor must preserve the predecessor chain and allow audits to find divergence.
For broad scans compare the separate compacted dataset with the existing table.
For known-writer queries, narrowing the path helps substantially but still walks
directories with this glob. A strict single-writer table would also need fencing
and atomic input progress. This experiment measures a file rewrite alone.

### Measurements

Local filesystem on an AMD EPYC-Rome host. Elapsed milliseconds, rounded.
Each pair is **Delta / segments**. Files and decimal MB count Parquet data only.

| Writer logs | Rows | Files | MB | Publish ms | Reopen ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 3,000 | 1 / 1 | 0.125 / 0.126 | 18 / 10 | 0.63 / 11.84 |
| 100 | 300,000 | 1 / 100 | 10.17 / 12.55 | 540 / 1,181 | 1.44 / 983 |
| 1,000 | 3,000,000 | 6 / 1,000 | 101.57 / 125.52 | 6,202 / 12,032 | 9.12 / 10,328 |
| 5,000 | 3,000,000 | 6 / 5,000 | 101.00 / 134.60 | 5,182 / 36,670 | 39.11 / 13,188 |

DuckDB 2.0.1, milliseconds. The first three comparisons follow the same pair
order. The last three columns use segments as input.

| Logs | EXPLAIN | Aggregate | Writer filter | Writer path | Rewrite | Aggregate after rewrite |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2.8 / 1.7 | 3.2 / 2.9 | 2.0 / 3.4 | 1.6 | 9 | 2.1 |
| 100 | 2.1 / 5.3 | 14.9 / 18.5 | 5.3 / 11.9 | 2.4 | 246 | 12.9 |
| 1,000 | 1.3 / 39.9 | 54.7 / 153.4 | 7.1 / 96.2 | 6.4 | 1,434 | 59.7 |
| 5,000 | 1.6 / 193.3 | 57.3 / 548.1 | 7.6 / 461.8 | 24.8 | 2,053 | 71.4 |

All count and hash checks passed. These measurements include no cloud requests,
live ingest contention, cold archive reads, long-running scheduling, multi-node
failover or table snapshot loading by DuckDB. File count measures successful data
creates only. Provider operations and costs, payload sensitivity, age triggers,
ingest p99 and the rest of gate 5 remain open.

### Reproduce the file-count experiment

Run from the repository root with a fresh local directory and several GiB free.
DuckDB is only used by the measurement script.

```sh
export SEGMENT_BENCH=$(mktemp -d)
CARGO_PROFILE_RELEASE_DEBUG=0 cargo test --release --locked -p leader0-node \
  --features export --test segments_bench -- --ignored --nocapture
python3 -m venv "$SEGMENT_BENCH/venv"
"$SEGMENT_BENCH/venv/bin/pip" install duckdb==2.0.1
"$SEGMENT_BENCH/venv/bin/python" bench/segments/query.py "$SEGMENT_BENCH"
```

One local Core node appends a five-minute backlog at a simulated 10 events/s per
writer. Each batch covers one minute. Payloads contain 32 pseudorandom bytes and
168 repeated bytes. The two 3M-row cases use the same event times and payloads.
The second changes epoch each minute, creating five times as many logs. This
simulates log churn without restarting processes. No dedup keys or promoted columns.

Time one release-mode export of that WAL with Delta first and segments second,
then open fresh exporters and time a second pass without appends. Include exporter
open and exclude ingestion. The node stays up. Both use the default 128 MiB
target and flush the tail. Segment calls run serially per log. Disable Delta
compaction and checkpoints to isolate the initial layout. Timing is one observation
per case, sensitive to cache state and ordering. The fixture refuses existing
case directories.

DuckDB reads the resulting local Parquet layouts directly with four threads and
Hive inference off. Only this fresh, successful Delta fixture with no removals,
orphans or checkpoints permits that shortcut. Production Delta readers need
the snapshot. Check row count and an order-independent XOR of hashes of all
eight fields against Delta for each layout, including the separate DuckDB Zstd
rewrite. This is a sanity check, not a proof of equality. Report median wall
time of five warm executions after one warm-up, including query planning.
The query sums sequence and payload length, either across the dataset or for
one writer. EXPLAIN includes glob expansion, planning and rendering. The direct
path query narrows the glob to that writer's epochs before executing the aggregate.

## Shared Delta experiment

**Retain the existing shared writer.** One fenced writer took 59% longer to
publish the steady three-million-row workload and 73% longer with epoch churn.
The two existing writers can encode concurrently on this host. Neither layout
had a consistent scan advantage. Both stored about 101 MB at three million
rows. All transaction, sequence and content checks passed.

Local release results in milliseconds. Each pair is **shared / fenced**.
Takeover measures only the fenced successor after the lease becomes available.

| Logs | Rows | Files | Publish | DuckDB aggregate | Writer filter | Takeover |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3,000 | 1 / 1 | 12.80 / 19.59 | 2.34 / 2.50 | 1.92 / 2.20 | 8.20 |
| 100 | 300,000 | 2 / 2 | 318.15 / 549.32 | 14.01 / 13.58 | 5.28 / 5.01 | 8.36 |
| 1,000 | 3,000,000 | 6 / 7 | 3,045.12 / 4,830.14 | 53.07 / 59.58 | 6.82 / 6.91 | 16.21 |
| 5,000 | 3,000,000 | 6 / 7 | 3,020.39 / 5,225.71 | 60.49 / 54.79 | 7.19 / 6.75 | 48.07 |

In the separate one-event kill test the successor elected, replayed and
published in 15.17 ms on local files and 33.23 ms on local S3-compatible
Silo. These exclude failure detection, lease wait and node startup.

**Code size relative to the segment draft at `b9c2431`.** Zero lines removed from
`export.rs` or `ExportShared`. Fenced data creates bypass rebasing. Ordinary commits
and compaction still call `catch_up`. The two function bodies including signatures
for `catch_up` and `missed` occupy 27 lines together. The test experiment adds
42 lines of hooks to `export.rs` and 353 lines in `export/fenced.rs`, of which
131 cover the lease and commit helpers. The model adds 141 lines beside
`ExportShared`. The other shared-table rules and tests still matter, particularly
when a writer takes responsibility for logs it has never read. These numbers
describe the prototype diff, not an estimate of a production rewrite.

### What is fenced

The POC is compiled only for node unit tests. A candidate explicitly calls
`elect` for one table with its node ID, clock and fixed term. A node outside
that call has no role in this experiment. There is no operator setting or
mixed-writer migration. Never point this and an ordinary writer at the same table.
Both nodes must hold all the source logs. Electing a node missing a log would
strand that log. The current per-stream assignment does not require that.

1. Acquire `_leader0/writer` containing generation, node and expiry with Create
   or, after expiry, Update with the observed validator. The local object-store
   backend refuses Update. For that backend only, hold an exclusive OS lock on
   a separate inode across read and replacement. All local participants must
   share the same lock semantics. Never delete or reset the lease object.
2. Open the snapshot after election. Tag version zero or conditionally create
   a transaction-only version with `appId=leader0:writer` and the new generation.
   The marker and a delayed data commit compete for the **same** Delta version.
   If the data wins before the marker, the new candidate must stop and a later
   attempt must replay that data. After the marker, an older candidate cannot
   install a lower generation or rebase a refused write. This makes the marker
   the point where takeover completes. Expiry alone cannot cancel a sent PUT.
3. Tag each data commit with the generation. The ordinary per-log transactions
   still advance atomically with adds. On any failed create, read exactly that
   version and adopt only byte-identical actions. Matching just the generation
   could accept different watermarks. On mismatch or an unreadable outcome,
   stop locally and leave the lease to expire. No conditional delete can
   accidentally release another candidate's lease.
4. The POC checks identity and time at pass start. Simulated expiry admits a new
   candidate mid-pass. A stalled old pass can still win before the marker.
   No automatic renewal, bounded takeover latency, retry scheduler, compaction,
   checkpointing, tenant routing or derived tables are included. Source selection
   is unchanged. The protocol cannot establish replica finality.

See [ExportFenced](../spec/README.md#shared-delta-experiment--exportfenced)
for the bounded model and the four failing variants. In particular, reusing an old
watermark with a current version duplicates rows. An intact old snapshot alone
loses its conditional create.

### Measurement method

The same Gate 5 payload generator feeds two local nodes with separate WALs.
Each receives identical encoded batches using direct append. No network
replication is timed. The writers alternate between two streams because the
existing shared exporter routes whole streams. The one-log case has one active
stream. Two Tokio tasks publish concurrently to the same initialized shared
table, each responsible for one stream. The fenced timing includes election,
a refused second candidate, table creation and publication from node zero.
The shared timing excludes version-zero bootstrap. Shared runs first. Time
successor election through an empty pass from node one after simulated expiry.
Exclude waiting for expiry. Timings are single observations on a local disk.

Check every transaction end against both the expected log length and the shared
baseline. DuckDB checks counts, dense unique sequences per log and a content hash
excluding replica-local acceptance time. The scan method and payload size match
Gate 5. Only fresh tables without orphans or removes enter this scan.

The kill test starts a separate process, waits for its Parquet upload and kills
it before its Delta data create. A second node holding the event takes over.
It checks generation two, watermark one and exactly one live file and row via
the Delta snapshot. The orphan is deliberately left outside that snapshot.
This exercises a process death at a deterministic boundary. A duplicate create
test separately simulates losing the reply to a successful write.

### Reproduce

```sh
cargo run --release --locked -p leader0-models -- pr export_fenced
cargo test --locked -p leader0-node --features export --lib export::fenced -- --nocapture
export FENCE_BENCH=$(mktemp -d)
CARGO_PROFILE_RELEASE_DEBUG=0 cargo test --release --locked -p leader0-node \
  --features export --lib export::fenced::compare_shared -- --ignored --nocapture
python3 -m venv "$FENCE_BENCH/venv"
"$FENCE_BENCH/venv/bin/pip" install duckdb==2.0.1
"$FENCE_BENCH/venv/bin/python" bench/segments/query.py "$FENCE_BENCH" --fenced
```

For the additional kill test, use an isolated disposable S3-compatible bucket,
set the store's AWS environment variables including endpoint and region, and set
`FENCE_S3=s3://bucket/test-prefix` before the second command. Each run leaves
a random child prefix for inspection. The local run used a single-drive Silo
server in Docker. No public cloud behavior was tested.
