# Can Delta Kernel replace Leader0's table code?

**Yes for the append path tested here. Prototype Kernel behind the existing exporter
before switching writers.** At 5,000 logs, a Kernel commit took essentially the
same time as Leader0's. Checking all watermarks on reopen cost another 22 ms
relative to Leader0 and checkpointing cost another 12 ms. Both are small in
absolute terms on this host. The larger costs are memory, compilation and a
one-way compatibility issue. Keep the existing per-stream assignment, Parquet
writer and broker policies. No production code or dependency changed in this run.

This experiment compares the Delta layer on the [Gate 5 data](../../docs/IMMUTABLE-PARQUET.md#gate-5-first-pass--file-count-and-cost).
It does not compare the immutable layout, election, encoding speed or end-to-end
ingest throughput. It isolates the work we might delegate.

## Measurements

Release builds on local Linux storage, AMD EPYC-Rome, Rust 1.97.0, four Tokio
workers, DuckDB 2.0.1. Milliseconds, medians of 11 warm samples per cell.
Each triple is **Leader0 / Delta Kernel Rust 0.31.0 / delta-rs 1.1.5**.

| Writer logs | Commit | Open and count files | Open, count and recover all watermarks | Checkpoint |
|---:|---:|---:|---:|---:|
| 1 | 2.88 / 3.82 / 3.81 | 0.69 / 3.00 / 3.10 | 0.69 / 4.81 / 6.71 | 6.13 / 10.84 / 6.44 |
| 100 | 2.98 / 4.21 / 4.07 | 0.63 / 2.95 / 3.53 | 0.64 / 4.93 / 6.90 | 5.72 / 10.79 / 6.40 |
| 1,000 | 5.84 / 5.87 / 7.49 | 2.84 / 7.73 / 8.61 | 2.99 / 15.51 / 18.59 | 8.80 / 14.04 / 9.83 |
| 5,000 | 10.83 / 10.81 / 21.59 | 4.66 / 12.08 / 16.18 | 4.98 / 26.67 / 39.42 | 10.99 / 22.89 / 23.66 |

The two largest fixtures hold three million events each across six files.
All implementations use hard links to the same data. The benchmark opens a
copy of the original version zero and packs all adds and final transaction
versions into a single new commit. A writer can span multiple input versions,
so keep its last version only. The commit timer includes conversion from
parsed JSON values, serialization, publication and the adapter's normal state
update. The native adapter uses Leader0's action encoder, create-only bucket
PUT and Table::apply. It excludes gathering WAL events, file writes and the
surrounding exporter loop. Kernel uses the Arrow default engine with a shared
multithread executor. delta-rs uses CommitBuilder with application transactions
and DataFusion disabled. Checkpoints are explicitly timed after reopening the
new table. Original table open and recovery use the unmodified multi-version
history. Recovery includes open, so do not sum those columns.

**Do not fetch one transaction at a time.** In a separate fresh-process run,
opening the original 5,000-log table and looking up all application IDs
serially took 8.68 ms / 12,387 ms / 13,144 ms. The two library lookup paths
can replay the log per ID. The fast path in [bulk.rs](src/bulk.rs) instead
consumes the reconciled checkpoint stream once, without writing a checkpoint.
For delta-rs that requires direct use of its underlying buoyant_kernel 0.28.1
and opening that snapshot at the same version. Kernel shares its snapshot.
Both adapters validate the resulting map against every source watermark.
Before using this approach on other tables, verify their protocol features,
transaction expiry and support for standalone checkpoint generation.

| Standalone harness | Peak RSS at 5,000 logs | Stripped executable | Approx. build time |
|---|---:|---:|---:|
| Leader0 | 21.3 MiB | 10.5 MiB | 204 s |
| Kernel | 57.9 MiB | 32.2 MiB | 351 s |
| delta-rs | 50.3 MiB | 37.8 MiB | 386 s |

RSS is the Linux process high-water mark including fixtures, racing writers
and repeated runs. These are isolated binaries, not incremental costs in a
linked broker. Three builds shared the host with separate empty target
directories, four Cargo jobs each and a warm registry. Approximate times sum
active Cargo invocations. Leader0 includes a final harness rebuild and delta-rs
includes a failed adapter compile followed by a relink after exposing the
already compiled kernel dependency. Treat these as rough build costs. The
resulting three binaries matched the measured executables byte for byte.

Local durability differs. A separate `strace -f -c -e fsync,fdatasync` run on
the one-log fixture with two iterations counted 15 fsync calls each for
Leader0 and Kernel with local fsync enabled, zero for delta-rs's default local
backend. The timings reflect those settings. No cloud requests, power cuts,
long histories, delete races, compaction, mixed protocols, high-contention
throughput or steady-state memory under load were measured.

## Compatibility and concurrency

- Each adapter regenerated the last commit of a copy of each original table
  from its preceding snapshot. At both large sizes this means continuing
  after five existing data commits. File counts and every transaction matched.
  DuckDB independently checked file paths, both custom tags and watermarks
  in each implementation's checkpoint against the source. The adapters kept
  the existing application IDs and versions. Kernel sets its own transaction
  timestamp, which would matter under transaction expiry.
- Two tasks opened the same version zero, staged identical writer positions
  with different paths and raced at a barrier. Exactly one succeeded in all
  twelve races. At 5,000 logs both calls finished in 16.49 / 14.59 / 26.81 ms
  (one observation each, excluded from medians). The native path stops at
  the version collision. This measures a conflicting create, excluding
  broker-level retry and rebase. It does not establish safety for disjoint
  writers, compaction or lost responses.
- After dropping version zero from each 5,000-log scratch table, both library
  readers recovered all three implementations' checkpoints. At the time of
  this run Leader0 read its own but rejected both library checkpoints because
  they put adds before metadata. The reader now validates checkpoint rows and
  applies protocol/metaData first (`Table::of_checkpoint`), accepts a complete
  final commit action without a trailing newline (delta-rs), refuses
  UUID/multi-part checkpoints and unsupported protocol features/deletion
  vectors by name, and uses the Hadoop URI encoding adapted from
  `delta-kernel-rs`. See `docs/EXPORT-FORMATS.md` and the regression tests in
  `export::delta::props` and `export::props`.
- **Mixed-writer rollback still needs a copied-prefix check** before publishing
  with these benchmark tools or two writers of different implementations:
  unsupported features are now refused loudly, and the known ordering/newline
  incompatibilities are fixed, but the benchmark harnesses are not migration
  tools. Never use them to publish to a live table.

## What could go away

Zero production lines were removed. The obvious candidates in `export.rs`
at 1f5b6a2 total roughly 440 lines including comments and whitespace
(actions and encoding 745–823, apply and checkpoint codecs 895–1200,
checkpoint publication 2288–2309, replay 2687–2719). That is a gross surface
area, not net savings. Kernel's adapter and shared bulk reader here take
111 lines and cover only this workload. A real integration still needs
Leader0's storage limits, watermark conflict checks, schema and partition
validation, deduplication, deletion policy and extension hooks. Verify those
against the existing exporter suite and models before retiring any code.

## Reproduce

From the repository root, with GNU time, Python 3 and a local filesystem
supporting hard links. Reuse an existing clean Gate 5 fixture by setting
`SEGMENT_BENCH` and skipping the first two commands. Each input must be
an append-only Leader0 table without compaction or orphaned versions.

```sh
export SEGMENT_BENCH=$(mktemp -d)
CARGO_PROFILE_RELEASE_DEBUG=0 cargo test --release --locked -p leader0-node \
  --features export --test segments_bench -- --ignored --nocapture
cd bench/delta
bin=$(mktemp -d)
for engine in native kernel rs; do
  cargo build --locked --release --features "$engine" || exit 1
  cp target/release/compare-delta "$bin/$engine"
done
python3 -m venv "$bin/python"
"$bin/python/bin/pip" install duckdb==2.0.1
"$bin/python/bin/python" run.py "$SEGMENT_BENCH" "$bin"
```

The Python driver uses temporary directories under the fixture root. It
reports the known compatibility errors separately. For cold compilation
timing use separate empty `CARGO_TARGET_DIR` values and `-j4` per feature.
