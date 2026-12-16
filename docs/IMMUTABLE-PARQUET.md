# Immutable Parquet writer segments

Status — experiment under the existing `export` build feature. The configured node still
runs Delta. No change to the default, network protocol or existing tables is proposed in
this patch. The decision to make after the experiment is whether a raw archival product
can give up a consistent table snapshot and export-time business deduplication.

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

For an embedded experiment, open a separate `Exporter::open(&config)` on a fresh URL,
enable export on the source stream and call `exporter.export_segments(&node, &log).await?`.
Use a Core node with no scheduled Delta exporter pointed at that URL. Each call drains
one log, flushing a short tail immediately. Schedule calls externally. The target counts
key and payload bytes plus 32 per event, checked after each row. This is a soft target,
not a memory budget. The POC caps encoded objects at 256 MiB. It uses the normal store
options, deadlines, upload admission when attached, Zstd writer and typed projections.
It ignores table partition, checkpoint, delay, compaction and dedup settings. No new crate.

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

The POC adds a second path to allow comparison. It measures neither production line
savings nor throughput. The decision to replace Delta requires results from these gates.
