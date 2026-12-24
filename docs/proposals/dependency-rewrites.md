# Proposal: replace the heaviest dependencies with our own code

Status: proposed, 2026-12-24. Nothing here is built. Lines are of `ecef0f7`. Every number is
measured, with its command [below](#how-it-was-measured), unless marked *estimate*.

This names the dependencies of `leader0-node` and the gateway that cost the most in speed, memory,
binary size or build time, picks four to replace with code written for what we use, and gives each
a brief that can be started from. It also says which heavy ones stay, and why.

## Summary

| | Replace | Why it is first, second... | What it costs today | Size |
|---|---|---|---|---:|
| 1 | **redb** (`streams.redb`, `state.redb`) with a small store of our own | The only one on a hot path | 27% of a node's CPU on owned appends, and one to two fsyncs of its own for each of the log's; a checkpoint of 25,000 streams writes 103 MB for 2.8 MB of rows and takes 0.19 s of CPU | 10 to 14 h |
| 2 | **parquet and apache-avro** with a writer and a reader of our tables' files | Some speed, much size, and guards we would not need | 30 crates, 83 of 685 unit-seconds, 2.0 MiB of code; 44% of the time to write a file is not compression | 8 to 11 h |
| 3 | **object_store and reqwest** with an S3 and a file client | Size and build time only | 65 crates, 106 unit-seconds, 2.2 MiB; two crates under unmaintained advisories | 6 to 9 h |
| 4 | **openraft** with a Raft core of our own, modelled first | Largest cost in our own biggest build unit, and by far the largest risk | 23% of the code the compiler generates for `leader0-cluster`, 1.5 MiB; nothing at run time | 16 to 24 h |

- **Start 1, 2 and 3 now, side by side. Start 4 after 1**, whose store it needs, and only if its
  model passes. If one is to be dropped, it is 4.
- **Only 1 makes a node faster in general.** 2 makes exports cheaper. 3 and 4 make the build and the
  binary smaller, and that is all: neither was seen in a profile of a hot path.
- **Not to be rewritten:** rustls, ring, tokio, zstd, serde_json, hyper's server. The reasons are
  [below](#heavy-and-kept).
- **No file or message of before is carried.** The owner decided on 2026-12-23 that no compatibility
  with older releases is kept before v1.0, and old formats are refused by name
  ([one-node-binary.md](one-node-binary.md#the-owners-answers)). That makes 1 and 4 cheaper now than
  they will ever be again. A pick that lands after v1.0 needs a carry, which its hours do not hold.
- **Five cheaper changes** need no rewrite and should not wait for one
  ([below](#worth-doing-without-a-rewrite)).

Hours are *estimates* of an agent session's time, tests and gates included. Most of it is waiting for
builds, mutants and models, not writing.

## What was measured

On 4 vCPUs, 15 GiB of RAM and an SSD whose fsync takes about 0.05 ms. A slower disk makes the fsyncs
count for more and the CPU for less. Each number is of one run unless it says otherwise.

### Build

A clean `cargo build --release` of `leader0-node` takes **243 s** and compiles 250 crates; the
gateway after it takes 179 s more. The table sums the time of each compile unit ("unit-seconds",
685 in all, four at once, so they are not wall time).

| Unit | Unit-seconds | | Crates only it brings | With those |
|---|---:|---|---:|---:|
| `leader0-cluster` | 114 | | | |
| `leader0-node` | 101 | | | |
| parquet | 39 | with apache-avro (13) and miniz_oxide (2) | 31 | **85** |
| object_store | 34 | with reqwest (19) | 65 | **106** |
| zstd-sys (C) | 37 | | | |
| redb | 26 | | 1 | 26 |
| tracing-subscriber | 6 | with regex-automata (10) | 9 | 24 |
| openraft | 14 | | 19 | 21 |
| rustls | 20 | | | |
| clap | 14 | | 11 | 14 |
| tokio | 14 | | | |
| ring | 12 | | | |

- The four picks and what only they bring are 139 crates and 253 of 685 unit-seconds.
- **Our own two crates are the longest, and generic dependencies are part of why.** Of the
  2.81 million lines of LLVM IR that `leader0-cluster` generates, 22.6% name openraft, 13.5% serde
  and 13.1% tokio. Of the 2.47 million of `leader0-node`, 19.0% name serde, 8.9% parquet or avro,
  7.3% tokio and 5.7% redb. (One line can name two.)
- Without the `export` feature the node builds in **202 s** instead of 243. That takes our own export
  code out with the libraries, so it is an upper bound for pick 2.

### Binary

`leader0-node` is 25.8 MB stripped, and 22.5 MB without `export` (again with our own code). Code whose
symbol names a library, type arguments included, so that the rows overlap:

| | `leader0-node` | gateway |
|---|---:|---:|
| object_store, reqwest, hyper, h2, quick-xml, url and the rest of that stack | 2,193 KiB | 3,006 KiB |
| parquet, apache-avro and theirs | 2,018 KiB | 47 KiB |
| serde and serde_json | 1,704 KiB | 3,019 KiB |
| openraft and its crates | 1,507 KiB | 0 |
| redb | 1,197 KiB | 978 KiB |
| clap, tracing-subscriber, regex | 918 KiB | 785 KiB |

Code is 17.9 MiB in all by the same count. `cargo bloat` was not used: it gives a generic function to
one crate, which hides openraft.

### Run time

Share of one node's CPU, from `perf`. "Kernel" is network, disk and scheduling.

| Load (three nodes unless said) | Rate | Kernel | Dependencies that show |
|---|---:|---:|---|
| Appends, fsync before the ack, 6 producers | 448,000 msg/s | 58% | tokio 6%, xxhash 3%, crc32c 2% |
| Write caching, batches of 1, 128 producers | 52,000 msg/s | 23% | tokio 11%, futures 2% |
| Write caching, batches of 100 | 1,143,000 msg/s | 49% | xxhash 7%, crc32c 6%, tokio 6% |
| **Owned streams, 12 producers** | 173,000 msg/s | 53% | **redb 27% with the kernel work under it**, serde_json 3% |
| 500,000 streams, 5,000 appends/s, one node | 5,000/s | 24% | redb 11%; our own eviction is 40% |
| Loading 500,000 streams, one node | 46,600/s | 26% | redb 7% |
| Start after `kill -9`, 500,000 streams, 3.2 s | | 28% | redb 19%, our decoding of its rows included |
| Export to Delta or Iceberg, 19,700 events/s, one node | | 44% | zstd 9%, parquet 2 to 3% and part of 6% of comparing |
| HTTP door, one 220 B event a request, one node inside | 29,400 req/s | 37% | malloc and the rest of libc 18%, tokio 10%, zstd 4%, hyper 3% |

The data path is mostly the kernel and our own code. No dependency but redb takes a share of it that
a rewrite could give back.

### Memory

A hot stream is 1.9 KB, all of it ours ([500k-streams.md](500k-streams.md)); no dependency holds
anything a stream. What does count is redb's page cache, 64 MiB (`summary_cache_bytes`), of the
526 MiB a node of 500,000 streams holds, and an export pass, which holds its events as rows, then
again as the library's values, then as pages.

## 1. redb

**What we use it for.** 89 lines name it, in `summary.rs`, `owned.rs`, `export/ids.rs` and
`consensus.rs`.

| Table | Written | Read |
|---|---|---|
| `streams`, `retired`, `meta`: summaries of dormant streams and the checkpoint | each checkpoint, up to every stream changed since the last | one row as a stream wakes; all of it, in order, at a start and for a list |
| `owned`: a node's copy of each owned stream | **on the append path**, a commit a group | one row before each write |
| `remote`, `pack_names`: what the object store holds | each tier pass | ranges by log |
| `compact`: positions | each retention pass | at a start |
| `export_ids`, `export_marks` | a row an event exported, where a dedup window is set | at a start |
| `state.redb`: Raft's log, vote and snapshot | each control command | at a start |

One writer, whole transactions, no savepoints, no multimaps, one process. The values carry a version
and a CRC-32C of our own already.

**What it costs.** The same rows through redb as we use it, and as one frame appended to a
preallocated log with one `fdatasync`:

| Commit of | redb p50 / p99 | CPU | Written | A log p50 / p99 | CPU | Written |
|---|---|---:|---:|---|---:|---:|
| 1 row of 120 B, of 22,000 | 0.30 to 0.33 / 1.0 ms | 181 to 194 µs | 41.6 KB in 12 writes | 0.05 / 0.2 to 0.3 ms | 25 µs | 157 B |
| 32 rows | 1.0 to 1.1 / 2.2 ms | 566 µs | 213 KB in 54 writes | 0.05 to 0.06 / 0.2 to 0.4 ms | 31 to 36 µs | 4.5 KB |
| 25,000 rows of 100 B, of 500,000 | 239 to 252 / 274 to 329 ms | 185 ms | **103 MB** in 25,000 writes | 2.2 to 2.3 ms | 4 ms | 3.0 MB |

The log is a floor, not a store: it has no index and never merges. Part of the difference comes back
as merging.

In a node, traced with `strace` for 3 s: with one producer on an owned stream, for each fsync of the
segment log **two of `streams.redb`** and 14 writes, 62 KB against the log's 27. With 12 producers the
copies share commits, and it is one for one: 1,279 beside the log's 1,318, and 25 KB against 27.

**The file grows** while a read is open, since a copy-on-write page cannot be used again until the
last reader lets go: 272 to 544 MiB for 1 to 32 owned streams within ten seconds. A one-line fix is
planned (PR 15 of [500k-streams.md](500k-streams.md)); it does nothing for the cost of a commit.

**Two other plans say to leave the file alone**, [500k-streams.md](500k-streams.md) and
[node-scale-up.md](node-scale-up.md). Both are about plain streams and splitting the file in two,
where its commits are off the lock. This does not split it: it stays one store. It is for the
owned path, and for the disk that a checkpoint takes from the log beside it.

**Keep:** atomic commits over several tables; ordered tables with point reads and ranges both ways;
readers that never block the writer; a bounded cache; fail closed on damage. **Drop:** savepoints,
multimaps, typed keys, several processes, non-durable commits, repair by walking the file, and reads
that pin old pages.

**Shape:** a write-ahead log of self-validating frames, a sorted table in RAM, and immutable sorted
files of checksummed blocks merged in the background, named by a manifest. A commit is one write and
one `fdatasync`.

**Expected, all *estimates*:** 15 to 20% less node CPU for an owned append; one fsync a commit of the
copies in place of two, so about 1 ms less a batch on a disk whose fsync takes 1 ms; 25,000 summaries
in 10 to 20 ms of CPU; 5 to 10 times less written with merging counted; a cache of 16 MiB in place of
64; 1 MiB less code and about 20 unit-seconds less. Point reads may be slower than redb's 0.8 to 1.2
µs: a stream that wakes can afford 10.

**Risks.**
- *Ack means durable, and fail closed.* This holds fences and the adopted list of nodes, which no
  log can rebuild. A lost commit is a lost promise. It is the reason for the model and the crash
  tests, and why this must not be a quick job.
- *Formats.* A new one, versioned from its first byte. A directory that holds `streams.redb` or
  `state.redb` is refused by name with nothing written, as the owner's decision has it.
- *Merging takes disk from the segment log.* It is paced, as readying a segment is.
- *Overlap.* PRs 11, 14, 15 and 16 of the 500k plan change the same files, and #42, #179, #180 and
  #181, open now, change what an owned stream's copy is.

## 2. parquet and apache-avro

**What we use them for.** `export.rs`, `export/iceberg.rs`, `export/bounds.rs` and the agents' export
write one shape of Parquet file: one row group, columns of strings, bytes, 64-bit integers, doubles
and booleans, maps and lists of strings, zstd, a Bloom filter on ids, statistics a chunk. The node reads
back its own files (compaction, a restart, a Delta checkpoint) and checkpoints by other engines. Avro
is two record types, Iceberg's manifest and manifest list, stored plain or deflated.

**What it costs.** Beyond the build and the binary above:

| 50,000 rows, 16.4 MB, zstd 1 | Time |
|---|---:|
| `write_rows` | 84 ms |
| zstd alone over the same bytes | 47 ms |
| `parquet_rows`, reading it back | 77 ms |

So 44% of a write is not compression: each value is copied into a `Vec` and then a `ByteArray`, and
dictionaries are tried on columns that never repeat. A read makes a `Row` of boxed fields an event.
At zstd 3 it is 114 and 60 ms.

**A cost that is not in a profile:** 789 lines of `bounds.rs` stand between these libraries and a
file others can write, because the Parquet reader panics on some damaged files and allocates what a
header declares. `parquet_rows` also catches its panics.

**Keep:** the schemas we write, byte for byte in meaning; PLAIN, RLE and dictionary encodings; data
pages of both versions; zstd and uncompressed; Avro's deflate, which other engines write, through miniz_oxide as now; Bloom
filters; statistics; field ids; every limit in `bounds.rs`, now inside the decoder. **Drop:** Arrow,
other codecs, INT96, decimals, nested types past a list or map of strings, page indexes, encryption,
async, any Avro schema but the two (with columns added by engines skipped, not decoded), schema
resolution, Avro logical types.

**Expected, all *estimates*:** a third less time to write a file, and half to read one; columns built
from the batches without a row an event, so that a pass holds about half the memory; up to 1.7 MiB
less code; 60 to 70 unit-seconds less, and up to 30 s of wall time.

**Risks.**
- *Interoperability is the feature.* A file that only we can read is a bug. DuckDB, Spark's
  reader, delta-rs and pyarrow each read every shape written, on every pull request.
- *Files by others.* A checkpoint from another engine may be snappy, which is refused by name, as the
  libraries built as they are today cannot read it. Data pages of version 2 are read today and stay read.
- *Damage.* Decoders of untrusted bytes: Kani where it finishes, and the fuzz targets we have.
- *The tables are the operator's, in formats that are not ours.* The rule that old files may be refused
  is for a node's directory: a table begun by the libraries is still read and added to.
- *Overlap.* #123 and #192, open now, change the same code.

## 3. object_store and reqwest

**What we use it for.** S3 and `file://`, through `obj::Bucket`: `get`, `get_range`, `put` (create,
overwrite, or only over a given ETag), `delete`, `list` and list after a name. 84 lines name it.
reqwest is also the client of the gateway's provider proxy, its trace router and the `leader0` command.

**What it costs.** Nothing at run time that matters. Against a stand-in for S3 on loopback:

| | object_store, p50 / CPU | Bare HTTP/1.1 with the same signing |
|---|---|---|
| PUT 4 KiB | 78 / 63 µs | 42 / 28 µs |
| GET 64 KiB | 95 / 71 µs | 63 / 39 µs |
| PUT 4 MiB | 4.3 / 4.3 ms | 4.5 / 4.3 ms |

A node makes few requests, and at S3 the network's milliseconds hide these microseconds. A large PUT is all
SHA-256, in both. The cost is the 65 crates, 106 unit-seconds and 2.2 MiB (3.0 in the gateway):
HTTP/2, which S3 does not speak, Unicode tables for host names, an XML library, a date library, and
two crates that `deny.toml` excuses from an advisory because of it (chrono, humantime; the gateway
uses chrono itself).

**Keep:** S3 with Signature Version 4, conditional PUTs, ranges, paged lists, retries with a
deadline, path and virtual-host addressing, custom endpoints; credentials that are static, of a
session, of a web identity, of a container or of the instance, renewed before they lapse; `file://`
with its fsyncs; an in-memory store for tests. **Drop:** HTTP/2, Azure and Google (not built in
today), multipart, redirects, proxies unless the environment names one, cookies, and options we do
not list in the docs, which are refused by name.

**rustls and ring stay.** This is a client over them. It writes no cryptography; the signing is a page
of calls to ring's HMAC and SHA-256.

**Expected, all *estimates*:** 1.5 to 2 MiB less of node and gateway; 80 to 90 unit-seconds less;
about 60 crates fewer to audit; 35 µs less CPU a request, which nobody will notice.

**Risks.**
- *A wrong signature or a missed credential source stops an archive.* AWS's published test vectors,
  and a run against MinIO in the acceptance suite. An option dropped is refused at the start, not at
  the first PUT.
- *A PUT answered is a batch dropped.* The node drops local batches on that answer. The file store
  must sync the object and then its directory, and a cut response is an unknown outcome, never a
  success.
- *HTTP parsing is a security surface* (response splitting, smuggled lengths, a body with no end). It
  is a client of a store the operator chose, HTTP/1.1 only, with strict limits, fuzzed.
- *Certificates.* The roots and checks must be the ones reqwest uses now.
- *The gateway's proxy talks to providers' servers*, streams long answers, and may be using HTTP/2.
  It moves last, on its own evidence, or not at all. Without it the gateway keeps most of the stack.

## 4. openraft

**What we use it for.** The control plane's log: a few commands a minute, three voters by default,
the rest learners. `consensus.rs` (2,397 lines before its tests) gives it a log, a vote, snapshots
and a network, and wraps membership changes one voter at a time, leadership transfer and confirmed
reads. The rules that are ours (`Voters`, `VoterSwap`, `WipedVoter`, `KeyLease`, `Propose`) are
modelled.

**What it costs.** It does not show in any profile above. **636,000 of the 2.81 million lines of IR
of `leader0-cluster`**, the longest unit of the build, 21 unit-seconds for its own 19 crates, and
1.5 MiB. It is generic over a type config that we fill in once.

**Keep:** elections with leases and a pre-vote or its equal, log matching, commit by majority,
learners, one-voter changes, snapshots in one message, transfer, ReadIndex. **Drop:** joint
consensus over arbitrary sets, runtimes other than ours, streaming replication, metrics we do not
read, and the generics.

**Shape:** a state machine with no I/O, `step(Event) -> Vec<Action>`, as `owned/replica.rs` is, and a
driver of a few hundred lines. The model checks the design, and a model test checks the code against
it after every step.

**Expected, all *estimates*:** 1.2 MiB less, 20 unit-seconds less of its crates and 20 to 25 less of
`leader0-cluster`. No request gets faster.

**Risks.**
- *A wrong Raft loses the cluster's control state or elects two leaders*, and most bugs of that kind
  are found years later. openraft has had those years. This is the reason it is last.
- *Upgrades.* Until v1.0 a cluster is stopped whole, so two kinds of Raft never meet: the new messages
  and log take new versions, and the old are refused by name. After v1.0 a cluster would run both for a
  while, which is a second project.
- *For it:* a checker with voter models already written, 24 random histories a pull request against
  the real code, a deterministic simulation, and a Jepsen suite. Few projects are as ready. If those do
  not all pass on the first full version, keep openraft.

## Heavy, and kept

| | Its cost | Why it stays |
|---|---|---|
| **rustls, ring, webpki** | 20 and 12 unit-seconds for the first two, about 1 MiB | **Must not be rewritten.** TLS and cryptography of our own would be a liability whatever it saved: constant time, protocol downgrades and certificate checks are not things our tests can show. |
| **tokio** | 14 unit-seconds, 3 to 11% of CPU | Most of what it does is the kernel's work, which any runtime would ask for. hyper and rustls sit on it. A rewrite touches every file for a few percent. |
| **serde, serde_json** | 1.7 MiB (3.0 in the gateway), 19% of the node's IR; 3% of CPU on owned appends, under 1% at the HTTP door | The cost is the code generated for 104 derives, over the wire's JSON, which every SDK reads. The data frames are binary already. Fewer instances of the control messages' decoder would win more than another library. |
| **zstd** | 37 unit-seconds of C, 0.6 MiB, 4 to 9% of CPU | It is the best there is at what it does. |
| **hyper's server** | 3% of CPU at the door | An HTTP server that faces the internet is a security surface, for little. |
| **clap, tracing-subscriber, regex** | 38 unit-seconds, 0.9 MiB | The next candidate: small, safe, dull. Worth 3 to 4 h (*estimate*) after these, with an argument parser and a log filter of our own. No speed. |
| **mimalloc, crc32c, xxhash, lz4_flex, blake3** | 1 to 7% of CPU | Already the fast versions. |

## Worth doing without a rewrite

1. **`Db::stream` closes its read** (PR 15 of the 500k plan). It stops the growth of the file today.
2. **The gateway should not build `export`.** It compiles parquet and apache-avro (44 unit-seconds for
   the two alone) through `node-agents`, and 47 KiB of them are in the binary.
3. **mimalloc in the gateway.** `leader0-gateway-community` runs on glibc's malloc, which is at
   least 11% of its CPU at the HTTP door. What mimalloc would take there was not measured.
4. **`quick_repair` off** halves a small commit (0.30 to 0.16 ms, one fsync fewer) and does nothing
   for a checkpoint. The price is a walk of the whole file after a kill. Not worth it if pick 1 goes
   ahead.
5. **Compaction by copying columns.** Files of one schema can be merged by copying their compressed
   chunks as row groups of one file, with nothing decoded. The library can do it
   (`append_column`), so it can come before pick 2. It fits only files with no row to drop.

## Order, and what overlaps

- **1, 2 and 3 touch different files**, but for `export/ids.rs` (1) and the `object_store` types in
  `export.rs` and `iceberg.rs` (2 and 3). 3 keeps the names `Path`, `ObjectMeta`, `PutMode` and `Error`,
  so that 2 can go on beside it.
- **1 and the 500k plan** share `summary.rs` and `owned.rs`. Its PR 15 goes in first. PRs 11 and 16
  wait for pick 1's first full version, or are written on the seam that its first step makes.
- **4 starts when 1 holds what `state.redb` held.**
- **Each lands behind the call sites it has now**, in steps that each pass every gate, and the old
  library leaves in the last one.

---

# The briefs

Each stands alone. All of them follow [AGENTS.md](../../AGENTS.md): the test fails first, a scenario
for what an operator can see, the formal-coverage gate, mutants, `spec/README.md` in the same pull
request. All of them compare with the merge base on one machine, runs alternating, and put the numbers
in the pull request. **Stop at the POC if its bar is not met, and say so: that is a result.**

## Brief 1: a store in place of redb

**Goal.** A crate `crates/db` (`leader0-db`) that holds what `streams.redb` and `state.redb` hold, with
one write and one `fdatasync` a commit, and redb gone from the workspace.

**Read first.** `crates/node/src/summary.rs` (`Db`), `owned.rs` (`Group`, `Copies::drive`),
`export/ids.rs`, `crates/cluster/src/consensus.rs` (`Log`, `Machine`), `crates/storage/src/record.rs`
and `log.rs` (frames, recovery, `drop_cached`), and the models `OwnedGroup`, `Dormant` and `storage.rs`.

**POC.** The write-ahead log, the sorted table in RAM and one level of sorted files, with `commit`,
`get`, `range` and a recovery. Put it behind `Copies` alone, on a branch.

**Go on if**, against the merge base:
- `leader0-bench owned --producers 12`: node CPU a message down 15% or more, ack p50 no worse, and
  p50 down with an `fdatasync` slowed by 1 ms;
- `strace` shows one fsync a commit of the copies where there were two;
- 500,000 rows, 25,000 a commit: under 40 ms of CPU a commit and under 15 MB written, merging
  counted, over 60 s;
- opening 500,000 rows after `kill -9` takes under 0.5 s, and RAM stays within a cache of 16 MiB and
  what is not yet flushed;
- a random `get` is under 10 µs from the page cache.

**The POC met them** (#200, its numbers there). The model of step 2 is `DbLog` (`crates/models/src/db_log.rs`), the store of step 3 `crates/db`.

**Steps.**
1. A seam: `Db` and `Log` stop handing out `redb` types. A pure refactor, on its own.
2. The model, before the store: `DbLog` in `crates/models`, with commit, flush, a merge, a manifest
   change, a removal and a crash between any two of them, and a switch for each rule: the frame is
   synced before the answer; a sorted file and its directory are synced before the manifest names it;
   the manifest is synced before a log is dropped; a file is removed only when no manifest names it.
   Each one turned off must lose or bring back a row.
3. The store: frames with magic, length, CRC-32C, generation and start offset, as the segment log's
   are; a torn last frame is cut, damage before a later frame is refused.
4. Merging, paced beside the segment log, with a bound on what is waiting.
5. `streams.redb` moved table by table, then `state.redb`.
6. redb removed. A directory with its files is refused by name, before anything is written; the
   changelog and the runbook say so. (If v1.0 is out by then: a carry first, each old file read once,
   written in one durable commit, then removed and its directory synced, with redb linked for that
   alone.)

**Tests.** A property test against a `BTreeMap` with random commits, ranges, reopenings and crashes
that cut or damage the last write; every bit of a small file flipped, refused or read right; the store
on the simulated disk (`sim_disk.rs`); a commit whose fsync fails fences the node, and nothing after
it is answered; shuttle for a reader beside a flush and a merge. **Kani:** the frame, the block and
the manifest decoder. **Fuzz:** opening a file. **Scenarios:** `recovery`, `dormant`, `owned`,
`damage`, `formats`, `lostwrites` and `diskfull.feature`, and one for the refusal of an old directory.

**Must not break.** Ack means durable, for the copies and the placement above all. A failed write
fences the node, and is never tried again. Tables that change together stay in one commit (the export's
marks and ids, the summaries and the checkpoint). A fence is never forgotten: a row that does not
decode is an error, not an empty one. The million-stream memory scenario stays under its limit.

## Brief 2: Parquet and Avro of our own

**Goal.** A crate `crates/tables` that writes and reads the export's Parquet files and Iceberg's Avro,
and parquet and apache-avro gone from the shipped crates (miniz_oxide stays, for deflated Avro).

**Read first.** `export.rs` from `props` to `parquet_rows_within`, `checkpoint_actions`,
`export/bounds.rs`, `export/iceberg.rs` from "Avro encoding", `crates/node-agents/src/export.rs`, and
[EXPORT-FORMATS.md](../EXPORT-FORMATS.md).

**POC.** `write_rows` alone: the envelope and scalar columns, dictionary and PLAIN, zstd, statistics,
Bloom filters, the Thrift footer. The same signature, the library kept to read the result back.

**Go on if**
- DuckDB, pyarrow, delta-rs and Spark read the POC's files to the same rows as the library's;
- 50,000 rows at zstd 1 take 60 ms or less where the library takes 84, and the file is no more than 2%
  larger;
- the most memory a write takes beyond its input is under half of the library's.

**Steps.**
1. The writer, and the export's own tables on it, with maps, lists and the Iceberg schema. The
   columns are built from the batches, not from a `Row` an event.
2. The Delta checkpoint's writer.
3. The reader, with the limits of `bounds.rs` inside it: no length is believed before it is held
   against the file. It answers in columns. Then `bounds.rs` goes.
4. The Avro writer and reader for the two record types. A field that is not ours is skipped by the
   file's own schema.
5. Compaction copies column chunks where no row is dropped and the schemas match.
6. The libraries become dev-dependencies: the reference in the tests.

**Tests.** Property tests both ways: what we write the library reads, and what the library writes with
our settings we read. Every bit flip of a file is refused or read, never a panic or an allocation past
its bound (the test exists). The fuzz targets `delta_log`, `iceberg_manifest` and `iceberg_metadata`
go on, and one is added for a data file. **Kani:** the Thrift integers, the RLE and bit-packed runs, a
page header, Avro's varints. **Models:** none changes, as the commit protocol does not: `Export`,
`ExportIceberg`, `ExportCompactor` must still pass. **Scenarios:** `export.feature`,
`export-cluster.feature`, each read by an engine that is not ours.

**Must not break.** A table the libraries wrote is read and added to, and other engines read it after.
No event is lost or repeated by a compaction. Every bound in `spec/README.md` stands. A file we do not
read is refused by name, and the export goes on where it does today.

## Brief 3: an S3 client of our own

**Goal.** object_store and reqwest gone from the nodes, over rustls and ring as now, with every store
an operator has configured still working.

**Read first.** `crates/node/src/obj.rs`, `tier.rs`, `crates/cluster/src/archive.rs`,
`crates/wire/src/transport.rs` (TLS), `object_store.feature`, `tiered.feature`, `archive.feature`,
the stand-in store of `crates/acceptance/src/object_store.rs`, and the `object_store` sections of
[ARCHITECTURE.md](../ARCHITECTURE.md).

**POC.** An HTTP/1.1 client over a tokio stream and rustls with a small pool; Signature Version 4;
`put` with a condition, `get_range` and a paged list, with static keys. Nothing else.

**Go on if**
- AWS's published signing vectors pass, and MinIO and one more server accept create-only and
  ETag-conditional PUTs, ranges and lists of over 1,000 names;
- the object store scenarios pass with it;
- a node built without the two crates is 1.2 MB smaller or more stripped, and a clean build is 15 s
  shorter or more. *If not, stop: there is no other reason to do this.*

**Steps.**
1. A module of our own names (`Path`, `ObjectMeta`, `PutMode`, `Error`, a `Store` with S3, file and
   memory), re-exporting the library's types at first, so that no call site changes twice.
2. The file store: write aside, sync, rename or link for create-only, sync the directory.
3. S3: retries only where a repeat is safe. A create-only PUT whose answer was lost is read back, as
   `tier.rs` does now.
4. Credentials: static and session keys, a web identity, a container, the instance. Renewed early, and
   an error that names the source.
5. The nodes and the compactor on it. The options we take are listed in the docs; any other is refused
   at the start.
6. The gateway's proxy and router, then the `leader0` command: measured apart, and moved only if
   streaming, HTTP/2 use and the guard against private addresses are all shown to hold. Otherwise
   reqwest stays there. (`a2a.rs` and `obj.rs` use only its URL parser.)

**Tests.** Property tests of the request encoder and the response reader (split at every byte, cut,
chunked, a length that lies); the canonical request against the vectors and random names; a list
document read or refused; the file store against the memory one, with crashes. **Kani:** the status
line, header and chunk-size decoders. **Fuzz:** a response, a list. **Models:** `Tiered`,
`Archive` and `ArchivePack` stay as they are; add the lost answer of a conditional PUT if none has it.
**Scenarios:** the object store ones, over TLS too, and a store that cuts a response.

**Must not break.** A PUT is answered only when the object is stored, and on a file store synced with
its directory. An unknown outcome is an error. No key or signature is in a log or an error. A plain
`http://` endpoint needs the option it needs now. Certificates are checked as now. **No cryptography is
written here.**

## Brief 4: Raft of our own

**Goal.** openraft gone from `leader0-cluster`, and `Consensus` as it is to its callers. **Start after
brief 1's store holds what `state.redb` held.**

**Read first.** All of `consensus.rs` with its tests,
`crates/models/src/{voters,voter_swap,control}.rs`, "The control plane's log" in `spec/README.md`,
`crates/node/src/owned/replica.rs` for the shape, and
`jepsen/README.md`.

**POC.** The model first: `Raft` in `crates/models`, with elections, appends, commits, snapshots, one
change of voter at a time, a transfer, crashes, lost and repeated messages, and a switch for each rule
(a vote is durable before it is answered; one vote a term; a candidate's log is up to date; only an
entry of its own term commits by count; a change waits for an entry of the term; a snapshot never goes
back; a lease ends before another leader can be elected). Each one off must break an invariant. Then
`step(Event) -> Vec<Action>` for three voters, with no I/O, checked against it.

**Go on if**
- the model passes at three voters, two terms and four entries within the pull request job's minutes,
  and at bigger bounds overnight, and every switch fails as it should;
- the core passes the random histories of `consensus::model`, all 400 cases;
- a build of `leader0-cluster` with openraft stubbed out is 15 s shorter or more, and the binary 1 MB
  smaller.

**Steps.**
1. The core, then learners, membership, transfer, ReadIndex and leases, each in the model first.
2. The driver: timers from the clock seam, storage through brief 1's store, the `Wire` as it is.
3. The messages and the stored log, each with a new version. A peer or a directory of the old one is
   refused by name, on both sides of a dial. (If v1.0 is out by then, stop and plan the mixed cluster.)
4. Both side by side in the tests: the same histories, the same answers.
5. The switch, then openraft removed.

**Tests.** The storage tests that openraft's suite makes, kept as our own; a model test of the code
against the model after every step; the deterministic simulation; Jepsen with partitions, kills and
clock skew for hours, not minutes. **Kani:** the decoders of messages and entries.
**Scenarios:** `control-voters.feature`, `core-cluster.feature`, `replace.feature`,
`formats.feature`.

**Must not break.** A vote or an entry is on disk before it is answered for. A node that lost its disk
votes for no one until it is let back (`WipedVoter`). A revoked key stops working within its lease. An
answer that is not known is said to be unknown. **If any run ever shows two leaders of a term or a
committed entry lost, stop and keep openraft.**

---

## How it was measured

2026-12-24, `ecef0f7`, rustc 1.97.0; a VM of 4 vCPUs, 15 GiB and an SSD. Nodes and client share it. The
VM has no hardware counters, so `perf` samples the CPU clock (`-e cpu-clock`), and work done with
interrupts off is charged to where they come back on.

```
cargo tree --locked -p leader0-cluster -e normal,build [--prune DEP]    # the crates only DEP brings
cargo build --release --locked -p leader0-cluster --bin leader0-node --timings
cargo build --release --locked -p leader0-gateway-community --timings   # after it, same target
cargo build ... --bin leader0-node --no-default-features --features enterprise,mimalloc --timings
nm -CS --defined-only leader0-node        # sizes, by the crates each symbol names
cargo llvm-lines --release -p leader0-cluster --lib    # and leader0-node, features export,enterprise
leader0-bench mesh --copies 2 --producers 6            # and --producers 128 [--batch 1], flush_delay_ms 100
leader0-bench owned --producers 12
leader0-bench streams --steps load --streams 500000    # and mix; the driver of #190
perf record -e cpu-clock -F 299 --call-graph fp -p PID # a build with frame pointers
```

- **Shares.** A crate's share is of samples in its own functions, but for redb's, openraft's and
  serde_json's in the run-time table, which are of samples with one of its functions anywhere on
  the stack. Those come from a build with frame pointers: 761 samples for the owned streams, 2,347 for
  the 500,000. Code inlined into another crate is counted as that crate's.
- **redb against a log** is a program of 200 lines with redb 4.6.0, a cache of 64 MiB and quick repair
  on, as the node opens it. Two runs of 3 to 6 s each. "Written" is what the program wrote; a disk
  writes at least a block, 4 KiB.
- **Parquet** is `export::write_rows` and `parquet_rows` over made-up JSON events of about 280 B with
  two promoted columns. The runs differed by up to half (84 to 127 ms): read the ratio. The zstd line
  compresses the larger columns in pages of 1 MiB.
- **S3** is `obj::open_store` against a server of threads on loopback, without TLS. The bare client
  does the hashes and the HMAC a signature needs, and is not a full signer.
- **Export** is four streams of 5,000 events/s each to a `file://` store for 15 s, a pass a second.
- **The HTTP door** is `leader0-gateway-community dev` with 64 connections, one event a request.
- **Not measured:** wall time saved by each pick (only the export's upper bound), a node under real S3,
  the gateway's proxy, idle clusters, and any machine but this one.
