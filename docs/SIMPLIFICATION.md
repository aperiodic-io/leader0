# Simplification plan

Measured on main `31eef78`. This is a plan, not a change. Its aim is to cut the code a reader has to
know before 1.0, and to do it before any new feature lands. Nothing here keeps compatibility with
0.10 or earlier. No one runs leader0 in production, and no release before 1.0 supports a rolling
upgrade.

Line counts are physical lines of `.rs` files, comments and blanks included. *Code* means lines
outside tests. *Formal* means `props`, `model` and `proofs` modules. *Test* means `#[cfg(test)]`
modules, `tests/`, `benches/` and `examples/`. Where a figure is an estimate, the text says so.

## 1. What there is

### Crates

| Crate | All | Code | Formal | Test | Who links it | Reached from a shipped binary |
|---|---:|---:|---:|---:|---|---|
| `crates/node` (old engine) | 84,871 | 26,108 | 43,176 | 5,743 | cell (`export`), node-agents, acceptance (`test-util`), bench (dev), acceptance-agents (dev) | yes: `leader0-node-single` ships; parts of it are linked into `leader0-node` (below) |
| `crates/cell` (the engine) | 59,820 | 20,654 | 31,612 | 2,051 | none (it is the `leader0-node` binary) | yes |
| `crates/models` | 50,621 | 38,382 | — | 2,773 | none | no (CI only) |
| `crates/wire` | 17,362 | 5,390 | 8,540 | 768 | everything | yes |
| `crates/acceptance` | 16,905 | 14,078 | 516 | 138 | acceptance-agents | no (tests) |
| `crates/gateway` | 15,214 | 4,694 | 8,347 | 233 | gateway-community and its products, cli | yes |
| `crates/storage` | 12,500 | 3,153 | 2,246 | 5,821 | cell (its WAL), node, models, acceptance, bench | yes |
| `crates/acceptance-agents` | 9,186 | — | — | 8,612 | none | no |
| `crates/kafka` | 8,400 | 3,635 | 3,865 | — | gateway | yes, through the gateway |
| `crates/node-agents` | 6,812 | 1,347 | 3,142 | 1,797 | none; its binary `leader0-node-single-agents` | not released; every gateway test, `testkit` and `dev` start it |
| `crates/agents`, `durable`, `otlp`, `proxy` | 20,902 | 6,602 | 12,050 | 197 | gateway-community | yes |
| `crates/object` | 4,640 | 1,900 | 2,213 | — | cell, node, node-agents | yes |
| `crates/gateway-community` | 4,326 | 315 | 329 | 3,451 | none | yes (its own binary) |
| `crates/router` | 3,257 | 1,010 | 1,868 | — | **acceptance-agents (dev) only** | **no** |
| `crates/bench`, `cli`, `testkit`, `wire-agents` | 3,500 | 1,981 | 754 | 273 | | partly |

`release.yml` builds and ships two binaries: `leader0-node` (the cell) and `leader0-node-single`
(the old engine's Community node). It also publishes the SDKs.

### Clients

| SDK | All lines | Of which tests |
|---|---:|---:|
| Python | 17,310 | 10,845 |
| Go | 15,468 | 9,727 |
| Rust (`clients/rust`, plus `rust-agents`) | 12,417 | 1,166 |
| TypeScript | 10,816 | 8,513 |

Every SDK still has the mesh's layer: it routes a stream to `xxh3_64(stream) % n`, hedges an
append across a stream's nodes, and reads a quorum of nodes (`ask_quorum`, `quorum_read`,
`start_at`'s quorum). A cell has one leader. Every node already forwards a write to it, and every
node serves reads of what has been applied. These are mesh-era rules
(`clients/ARCHITECTURE.md`, the mesh layer, R11 and R17) that a cell does not need.

### What the cell takes from the old engine

The cell links `leader0-node` for more than the export. Today it uses all of these:

| From `leader0-node` | Used by the cell for | Size there |
|---|---|---:|
| `node::{NodeConfig, StreamConfig, PeerConfig}` | its whole config. `node.rs::unserved` lists ~30 mesh fields it ignores and ~15 it refuses | `node/config.rs` 1,035 (now `leader0-export`'s `config.rs`, E1) |
| `export::{Exporter, Host, ExportConfig, ids}` | the Parquet + Delta export | `export*` 17,569 (Iceberg 4,686 of it) |
| `archive`, `obj::Bucket`, `tier::ObjectStoreConfig` | the off-site archive and `restore` | 1,026 + 672 + a struct of `tier.rs` (4,838) |
| `node::digests` | dedup's digest | small |
| `metrics::Histogram`, `sigterm`, `node::{du, volume, encrypted_volume}`, `store::{Recovery, Unread, now_ms}`, `addon::NOT_IN_BUILD`, `proto` | utilities | ~600 |
| `summary::Db` (redb) | the export host's state, in the export's model tests | `summary.rs` 2,118 |

E1, done: the cell takes `proto`, `export::ExportConfig`, `config::ObjectStoreConfig`, `seed::digests`,
`disk::{du, volume, encrypted_volume}`, `recovery::{Recovery, Recovering}` (`Recovering`: the
metrics port while a node recovers) and its whole config (`config::{NodeConfig, PeerConfig,
EntitlementConfig, StreamConfig, ...}`, with `cgroup_limit` and `LOG_RESERVE`) from
`leader0-export`; `leader0-node` re-exports each at its old path, and keeps what is the node's alone
(`CommitDelay`, the WAL's; the edition checks). The cell's code names nothing of `leader0-node`; its dependency on it is left for
its tests (`LocalNode`), its fuzz targets, and the edition's defaults: `leader0-node`'s default
`enterprise` feature turns on `leader0-export`'s, which `copies` reads. A cell without that
dependency (E7) turns on `leader0-export/enterprise` itself, or its default `copies` becomes 1.

### Inside `crates/node`

| Module | All | Code | Formal | The cell's path reaches it |
|---|---:|---:|---:|---|
| `node/` (LocalNode: append, feed, read, retention, rpc, delete, import, ownership…) | 23,136 | 7,957 | 14,180 | config and a few helpers only |
| `export/` + `export.rs` | 17,569 | 7,574 | 9,273 | yes |
| `store/` | 16,450 | 5,529 | 6,149 | `Recovery`, `Unread` only |
| `owned/` + `owner/` (owned streams: decide, replica, local owner) | 9,099 | 2,945 | 5,715 | no: the cell has its own (`table`, `serve::own`) |
| `tier` | 4,839 | 2,109 | 2,545 | `ObjectStoreConfig` only |
| `wal` | 2,792 | 999 | 1,423 | no: the cell's is `cell/src/wal.rs` |
| `dedup` | 2,132 | 634 | 872 | `digests` only: the cell's is `cell/src/dedup.rs` |
| `summary` (redb) | 2,119 | 1,140 | 861 | export host |
| `archive`, `obj` | 1,700 | 880 | 724 | yes |
| `backup`, `gate`, `community`, `smallmap`, `timed`, `to_end`, … | 3,100 | 1,600 | 1,200 | no |

**Duplicated between `crates/node` and `crates/cell`:** the WAL (2.8k / 1.7k), dedup (2.1k / 1.2k),
the stream store against the cell's table (16.5k / 3.0k), owned streams (9.1k / part of `serve` and
`table`), the archive restore (`backup` against `restore`), the metrics, and the config refusals.

### Models

Of `crates/models`' 50.6k lines:

| Group | Lines | Files |
|---|---:|---:|
| The cell (`cell_*`, `failover`) | 12,270 | 25 |
| The old engine (`store`, `deletes`, `owned_replica`, `owned_group`, `owned_local`, `sync`, `wal`, `dedup_gap`, `gate`, `import`, `restore`) | 8,368 | 11 |
| The old engine's tiering (`tiered`), the reference for its port to the cell (section 4, T) | 543 | 1 |
| Kept for the code they check, whichever engine (`storage`, `identity`, `seed`, `suspend`, `archive`, `export`, `export_compactor`, `livefeed`, `append_many`, `start_time`, `latest`, `dedup_read`) | ~12,000 | 12 |
| Kept for code built or in flight (`archive_pack`: the archive's packs and their compaction, `tier.rs` and `archive.rs`; `db_log`: #216's store) | 1,873 | 2 |
| Gateway products, clients, checker | ~15,000 | 28 |

### Acceptance

The `node` suite runs against `leader0-node-single`, which is the old engine. Of the core suite's
scenarios, **148 run only on the old engine**, 106 only on the cell, and 1 on both. Another 23 are
nightly, stress, memory or disk runs. The biggest old-engine-only files are `storage` (26),
`export` (20), `single-node` (18), `object_store` (16), `dedup` (7) and `owned-one-node` (6).
Every scenario of `crates/acceptance-agents` (29 feature files) runs on `leader0-node-single-agents`,
which is the old engine too.

### Dead dependencies (`cargo machete`)

- `leader0-node`: `tokio-rustls`
- `leader0-gateway`: `tempfile`
- `leader0-agents`: `parking_lot`
- `leader0-node-agents`: `futures`
- `leader0-acceptance`: `redb`, `zstd`
- `leader0-fuzz`: `leader0-wire`
- `leader0-codec`: `anyhow`, `zstd`

`cargo +nightly udeps` was not run: it builds the whole workspace twice on nightly.

## 2. In flight (not planned here)

- Cutting the cell's dependency on `leader0-node` down to the export. The table in section 1 is
  what that work has to move.
- `testkit` and `dev` running on the old engine.
- The unwired `object/http.rs`.

(#310, #311 and #312 are done. The gateway's hedging (S1, done) and the dead protocol variants are in section 8.)

## 3. Ranked deletions

The ranking is by lines removed per unit of risk and effort. Each item keeps the invariants of
AGENTS.md. The last column of the summary says what holds them once the code is gone.

| # | What goes | Lines removed | Risk | PRs | Depends on |
|---|---|---:|---|---:|---|
| 1 | **The old engine, `crates/node`, less what the cell keeps** (section 4) | ~65,000 | high, staged | 12–15 | section 4's steps |
| 2 | **Old-engine models** | 8,368 | low, once #1 lands | 1 | 1 |
| 3 | **`crates/node-agents`**, ported to the cell (section 4, E3) | ~4,000 net | medium | (in 1) | E1 |
| 4 | **Models of things never built or already dead** (`traces_reader`, `manifest_chain` and its dead codec `manifest.rs`, `emptiest`) | 1,742 | none | done | #311 for `emptiest` |
| 5 | **The SDKs' mesh layer** (quorum reads, hash routing, hedging, `missed`) in all four SDKs | ~4,000 (estimate) | medium | 5 (one a SDK) | wire v2's `NotLeader` (section 5), or the cell's forwarding as it is |
| 6 | **Mesh-era docs**: `docs/ARCHITECTURE.md` rewritten for the cell alone; `spec/OWNED.md` and `OWNED-CONFIG.md` shrunk to the cell's owned streams; finished proposals (`cell.md`, `one-node-binary.md`, `scale-out.md`, `dependency-rewrites.md`) moved to `docs/proposals/done/` or deleted | ~3,000 (estimate) | none | 2 | 1 |
| 7 | **The cell's own config**: a `CellConfig` with only what the cell serves, `deny_unknown_fields`, and no `unserved()` list | ~700 | low | 1 | E1 |
| 8 | Dead dependencies (above) | ~10 | none | 1 | none |

**Kept by the owner's decision**, and so not in this list: the Kafka listener (adapted to the cell,
step K), the Iceberg export (it moves with the export in E1), `crates/router` (no shipped binary
links it today; revisit later). The C and C++ SDKs, once kept too, are removed.

### 1–3. The old engine

Section 4 has the steps. Here is what goes and what stays.

**What goes:** `crates/node` except the parts listed under "What stays". That is `node/`, `store/`,
`owned/`, `owner/`, `tier` (less one struct), `wal`, `dedup` (less `digests`), `backup`, `gate`,
`community`, `manifest`, `smallmap`, `timed` and `to_end`. The two binaries `leader0-node-single`
and `leader0-node-single-agents` go too. With them go the old engine's shuttle tests
(`model_shuttle` of `leader0-node`), its Kani proofs (`-p leader0-node --lib`), the `node` suite's
run against `leader0-node-single`, and the test hooks of the `test-util` feature.

**What stays:** a crate named `leader0-export`, or a module of the cell. It holds `export*`
with Iceberg (~17.6k), `archive` and `obj` (~1.7k), `ObjectStoreConfig`, `digests` and the
utilities (~0.6k). The export's model tests stay as they are, and so do the archive's and the
export's Kani proofs and fuzz targets, Iceberg's (`export_iceberg`, `iceberg_manifest`,
`iceberg_metadata`) included. `leader0-export-compactor` stays.

**The invariants after the deletion:**

| Invariant | What holds it then |
|---|---|
| Ack means durable | `leader0-storage`'s group commit and its tests, `cell/src/wal.rs` and the `CellSync` model, and the cell's `damage` and `lostwrites` scenarios. The clause about `streams.redb` and `flush_delay_ms` leaves AGENTS.md with the old engine. The export host's fence (`summary::Db::fence_with`) stays if the export keeps redb. |
| Self-validating records | `leader0-storage::record`, the `storage` model, the cell's `seg` and `old` checks, and `damage.feature`. |
| Directory fsync | `leader0-storage`'s tests and `cell/src/disk.rs`. |
| Batch identity | the `identity` model, the cell's `dedup` and `table` property tests, and `dedup.feature`. |
| Versioned formats | the cell's magics (`L0COLD02`, `seg`, the copy file's `END`), `leader0-wire`'s protocol version, and `formats.feature`, moved to the cell suite. |

**What an operator sees change:** there is one node binary, `leader0-node`. A node that ran alone
on `leader0-node-single` becomes a one-node cell: `leader0-node init --nodes 1`, then `serve`. An
old data directory is refused by name, as it already is. A Community install has no
`leader0-node-single` command. Its admin commands are `leader0-node`'s (`status`, `streams`,
`read`, …). The settings in the cell's "Not built yet" list that section 4 drops are refused by
name, or unknown once item 7 lands.

### 4. Models of nothing

**What went:** `traces_reader` (modelled before it was built; nothing built it), `manifest_chain`
and the dead codec it modelled (`manifest.rs`, its tests and `scripts/verify-archive.py`), and
`emptiest`, with the holes #311 deleted: their files, configs in `pr` and `nightly`, and rows in
`spec/README.md`. **Kept:** `archive_pack`, which the archive's code is checked against (`tier.rs`'s
`Packs::kept` and `compacts`, `archive.rs`'s `Stored`), and `db_log`, the model of #216's store,
which goes only if #216 does not land.

**What stays:** a proposal that is built later brings its model back with its first PR, as AGENTS.md asks.

### 5. The SDKs on a cell

**What goes, in every SDK:** stream hashing to a node, the hedging of an append across a stream's
nodes, quorum reads (`ask_quorum`, and the quorum in `start_at` and in a consumer's resume), and a
group's record of what its reader missed (`missed.go` and its peers in the other SDKs; the cell
already does not keep it). What replaces them is one connection to any node of the cell, followed
to the leader when the node says so, plus a retry on another node when a node is down.

**Tests that go:** the models `consumers` (its `quorum_read` rule), `start_time` (rule `quorum`)
and `latest`, cut to what the cell does. The rules R11 and R17 leave `clients/ARCHITECTURE.md`.

**What stays:** R1 (batch identity and retry with the same bytes), R5 to R7 (`NotSent` against
`OutcomeUnknown`), R9 (oldest first, and a new epoch after a refusal) and R12 and R13 (cursors).

**What a client sees change:** nothing in the API. There are fewer connections and fewer
round-trips. A client still lists the cell's nodes, but only to find one that is up.

Before wire v2 the SDKs can lean on the cell's forwarding as it is. With wire v2 they get
`NotLeader` inline (section 5).

### 7. The cell's config

The cell reads the old engine's 75-field `NodeConfig`. It ignores the mesh's settings (repair,
summaries, the control plane's timings, `dormant_after_ms`, …) and refuses about 15
others one by one (`node.rs::unserved`). Replace it with a `CellConfig` that holds the fields the
cell serves, and refuse unknown fields. The refusal tests become one property: a config with an
unknown field is refused by name. The example configs under `docs/` lose their dead
fields in the same PR.

## 4. One engine

The goal is that the cell serves everything the old engine serves today, and then `crates/node`
is deleted. Here is what blocks it, item by item, in order:

| Step | What | Blocks | PRs |
|---|---|---|---:|
| **E1** (done) | Move what the cell uses from `leader0-node` (the table in section 1) into `leader0-export` or the cell. Cut the export's `LocalNode` dependency down to its `Host` trait, which the cell implements. The export's tests that drive a `LocalNode` cannot follow it (a dev-dependency on `leader0-node` would be a cycle): they move to `crates/node/src/export_tests/`, and reach the export's internals through its `test-util` feature. | everything below | 5: done, #334, #339, #350, #352, #355 |
| **E2** | The cell's own config (item 7). It refuses `compacted`, `compacted_stream_bytes_max` and `copy_ratio` by name, where today it reads and ignores the last two. | E5, T | 1 |
| **E3** | The agents' features on the cell: context extents (**done**, and simpler than the old engine: a class with `extents` is kept whole, till its streams are deleted, and every setting that would trim it, a class's `retention_ms` and `retention_bytes`, an owner, the node's `retention_bytes`, is refused by name; a batch with a dedup key is refused. A change of behaviour from the old engine, which trimmed an extents stream at an arena's start (`ExtentsTrim`); the cell's rules for that, modelled in #399, are not built. Kept whole is a fact of the stream, set by the append that opens it and carried by snapshots and moves; see ARCHITECTURE.md), forks of owned streams (an op of the log; **done**: `serve::fork`, model `cell_fork`, PR to come), the extents event read (**done**: `read::event`, `Control::ReadEvent`), and the traces export (**done**: the cell's `Exporter` is `Exporter<Traces>`, `Traces` still in `node-agents` until E7 moves it). The cell's edition hook (`edition.rs`) has the shape for this. The `NOT_IN_BUILD` refusals in `serve.rs` go. Each step with a protocol gets a model first (`cell_fork`; the extents class has none, as it trims nothing), as AGENTS.md asks. | E4, and every scenario of `acceptance-agents` | 3–4 |
| **E4** | `testkit`, `dev` (`gateway-community/src/dev.rs`) and the tests of the gateway's crates start `leader0-node` as a one-node cell, not `leader0-node-single-agents`. `testkit`'s config gains `retention_ms`, because the cell refuses a stream with no age limit. | E6, K | 1–2 |
| **K** (done) | The Kafka listener on the cell (measured below). Its door answers the cell's refusal of an oversized batch as `MESSAGE_TOO_LARGE`, its tests' node gets segments large enough for the batches they send, and a `@cluster` scenario kills the leader during a produce. | E7 | 1: done |
| **T** | Tiered streams on the cell, with split packs and the upload limit, on the archive's object-store path (below). | E7 (so `object_store.feature`'s tiered scenarios move rather than go) | 5–6 |
| **E5** | The `node` suite runs against a one-node cell. Each of the 148 old-engine-only scenarios is either **kept** (it passes on the cell, perhaps after a step change), **ported** (a feature the cell keeps; see the list below), or **deleted** with the name of a feature section 4 drops. Do it file by file, `storage`, `single-node`, `export` and `object_store` first. Kept scenarios move to `@core` (the `cluster` suite's one-node cell). Done: `storage` (26: 17 kept; 1 ported, the gap metric's, which the cell's own twin in the file already is; 8 deleted: 5 of `copy_ratio`, 1 of the commit delay (`commit_delay_us`, `commit_siblings`, which the cell refuses as the mesh's), 1 of the old engine's default spare fill, zeros, where the cell's is `fallocate`, and 1 of a batch stored past a gap, which a cell holds unacknowledged instead; its one `@nightly` scenario moves to `@core` too); `single-node` (18: 15 kept; 2 deleted, of idle streams leaving memory, deferred, and of `require_node_keys` on a node with no peers, not built on a cell (L), whose refusal by name `config.feature` now holds; 1 left on `leader0-node-single`, of that binary's edition itself, which goes with it in E6 and E7; and its `@fair` `@disk` scenario, which no job runs, deleted with fair group filling, deferred); `export` (20: 19 kept, the 4 of the compactor with `leader0-export-compactor`, which stays (section 3, item 1; its binary is built from `crates/export` now, not `crates/node`); 1 deleted, of a writer whose first batch is numbered past a Delta long, which a cell holds as past a gap: `export_tests::model_export`'s two tests of a log past a Delta long hold the export's side); `object_store` (16: 4 ported, 3 to `archive.feature` on a one-node cell's archive, the torn and lost PUT with the S3 stand-in's knobs taught a cell's pack names, and the refusal of a release before's sections to `config.feature`'s rows, `packs` and `archive`; 2 deleted, the delete's and retention's marks in the store (`delete_within_ms`, L); 10 left on `leader0-node-single`: the backup's, which goes with `backup.rs` in E7, and until T the 7 tiered, split packs and the upload limit; the cell's refusals of a class's `pack`, `tier` and `remote_retention_ms` are `config.feature`'s rows too); `catch-up` (3), `connections` (2), `cursor-writers` (1), `cursor` (2) and `delete` (1): 9 kept as they were; `diskfull` (1: deleted, the old engine's `streams.redb` failing an fsync, a database a cell does not have; the file's log fsync is `single-node.feature`'s); `community` (6) and `owned-one-node` (6) kept as they were, `metrics` (4: 2 kept, the prefix counter's ported to the cell among them; 2 deleted, the index entries in RAM and the waits for the store's lock, metrics section 4 drops) and `owned` (1 `@community`, deleted: the old engine's `streams.redb` growing); `tail` (2), `tokens` (2), `usage` (1), `list` (1), `large` (2), `oversize` (1), `feed-gaps` (1) and `writegate` (2: 1 kept; 1 deleted, of a delete freeing a full disk's room within a bound, `delete_within_ms` (L), which a cell holds back to its log's segments): 10 kept as they were; `compacted-cap` (3) deleted with compacted streams; `panic` (3) ported, with the cell's own `test-util` fault and its abort of a panicking log thread (a unit test and 4 scenarios, one of three nodes); `dormant` (1 `@node`, of writer logs in a status, under the idle-streams option) deleted, deferred, the file's `@cluster` one not being E5's; `writer-logs` (1) ported: the cell serves `max_writer_logs_per_stream` (capped at the table's `LOGS_MAX`), and the scenario runs on it as `@core`; `dedup` (7: 5 kept, the "Community edition" step out of two; 2 deleted, of a delete's rewrite past a dedup key (`delete_within_ms`, L) and of a compacted stream's keys); `damage` (5: 3 kept; 2 deleted, of a read or a seek by time past an index file a running node cannot read, which a cell answers from its table in memory and never refuses), `formats` (5 kept; the batch of another format is refused by the client's decoder, naming the format, where the old engine refused to start: a cell serves its log's batches as stored), `lostwrites` (5: 4 kept; 1 deleted, of the commit delay, which a cell refuses as the mesh's), `recovery` (3: 1 kept; 2 deleted, the phases and the killed start, whose twins on a cell are in `storage.feature`), `scrub` (1) and `encryption` (1) kept; `memory` (19 `@memory`, run by `scale.yml`: 13 kept, with the old engine's memory settings out of their tables (`hot_streams_bytes`, `summary_cache_bytes`, `inflight_bytes`); 2 deleted, of the index entries in RAM and of a compacted stream; 4 left on `leader0-node-single` because the cell fails them: bytes in flight past the bound (293 MiB against 288), a million streams past the bound (912 against 640, idle streams not leaving RAM, deferred), 300,000 writer logs of a stream (capped at `LOGS_MAX`, 10,000), writers appending out of order (a cell holds a batch past a gap unacknowledged)). The 200 connections claiming a frame and sending most of it are kept: the cell was killed by a 256 MiB cgroup, its bound being 1 GiB whatever the limit, and now reserves each frame whole against an eighth of the limit).; `community-node` (7) stays on `leader0-node-single` with the Community edition itself, which goes in E6 and E7 (3 of its Community refusals, 4 of the one-node backup and its restore, which section 4 drops); `object_store`'s 10 wait for T and E7 as above. **Not yet sorted:** `panic` (3, on `leader0-node-single` until the cell has a panic hook and a rule for a panicking core thread), which waits for its port. | E6 | 3–4 |
| **E6** | `release.yml` ships `leader0-node` alone, and the Community install docs say `init --nodes 1`. | E7 | 1 |
| **E7** | Delete `crates/node` (less E1's crate) and `crates/node-agents`, the old engine's models (item 2) and, once T has its own, `tiered`, its CI jobs (shuttle, Kani, the `node` suite against `leader0-node-single`, the perf-gate rows of `leader0-node-single`), and the old engine's sections of AGENTS.md, `spec/README.md` and `docs/`. **Not before** the export's model and property tests that drive a `LocalNode` (`crates/node/src/export_tests/`, moved there in E1) are ported to the cell's `Host`, beside `crates/cell/src/node/model_node/model_export.rs`: deleting them with `LocalNode` would leave the export's code run by no formal check. | — | 2 |

**Not verified after E7 until ported:** the export (`crates/export/src/export*`: Parquet, Delta, Iceberg, the ids and the compactor) loses the model and property tests that drive a `LocalNode` (`crates/node/src/export_tests/`) once `crates/node` goes. They are ported to the cell's `Host` first, or E7 waits; until then the formal-coverage gate would not see the export's lines run, and `spec/README.md` says so. The porting has begun beside `crates/cell/src/node/model_node/model_export.rs`, one test file at a time (#383): `props_ext.rs` and all 39 tests of `props_bounds.rs` (its ten that drove a `LocalNode` now run on a cell's node, one pass at a time, in `model_node/props_bounds.rs`); the `model_*` files are still to port.

**The Kafka listener on a cell (K), done.** `crates/kafka` reaches the nodes only
through `leader0-client` (`Client` and `Owner`), and the cell serves every owner request except
`Fork`, which the listener doesn't send.

- **`cargo test -p leader0-kafka`** passes with `LEADER0_NODE_BIN` set to the old engine and to
  `leader0-node` (a one-node cell); CI's `test` job runs the first and its `acceptance` job the
  second. The test node sets `retention_ms` (the cell refuses a stream with no age limit) and
  segments of 8 MiB (the cell caps a batch at a little under half a segment, `Core::batch_most`,
  and the tests send records of 3 MiB). The door answers the cell's refusal of an oversized batch
  (`Refused::Malformed`) as `MESSAGE_TOO_LARGE`, not `REQUEST_TIMED_OUT`, which a client retries.
  Batches that waited and were appended as one, too large only together, are appended again one at
  a time.
- **`kafka-listener.feature`** has a `@cluster` scenario, on a three-node cell: the node that leads
  is killed with a produce in flight, and every record acknowledged, before the kill and after it,
  is read back at its offset. The other scenarios run on the old engine until E5.

K needed no change of the listener's design. E4 (testkit's default binary and config on the cell)
is a separate step.

**Tiered streams on the cell (T), with split packs and the upload limit.** The owner keeps all three
and wants them built as one: port them, model first. There is one
object-store path, the cell's archive (`bucket.rs`, `archive.rs`, the `CellBucket` model). The leader
already puts every entry in the bucket before retention may take it off the disks (rule
`stored_first`, `op::Kind::Stored`). A tiered stream is then a stream whose batches the archive
keeps past the disk's age limit, until `remote_retention_ms`:

1. **Model first:** `cell_tier` in `crates/models`, from the old `tiered` model's promises. A cold
   read returns the batches as they were taken, byte for byte. A batch leaves the disk only once
   the archive has it. A read from the start begins at the remote floor. A delete is refused,
   to be tried again, while the store does not answer. A busy stream's age limit leaves the other
   streams' packs whole. The upload cap never holds an append past its ack. Each rule gets a
   switch and a config that fails without it. About 600 lines.
2. **An index of what the archive holds of a tiered stream** (stream → run, pack, range). It is
   kept in a run's `State`, so a node replaced empty finds it in the bucket. About 1 PR.
3. **The cold read:** a cursor read below the disk's floor is served by a ranged GET of the pack.
   A pack gone under the read is looked up again. 1 PR.
4. **The archive's own retention:** compaction drops what is past `remote_retention_ms` for a
   tiered stream, and past the disk's limit for any other. A delete is a mark in the run's state.
   1 PR, plus the scenarios that come back: the 7 of `docs/ARCHITECTURE.md`'s list and
   `tiered.feature`'s 3.
5. **A busy stream's own packs (`split_stream_bytes`) and the upload cap (`upload_bytes_per_sec`)**,
   in the archive's pass itself, not beside it. A stream past the split size goes to packs of its
   own, so its retention and compaction rewrite no other stream's pack. The cap paces the pass,
   which runs off the append path, so it delays the archive and never an ack. The archive's lag
   (and so retention, by `stored_first`) waits for it. 1 PR, and the 2 scenarios of
   `docs/ARCHITECTURE.md`'s list come back.

Restore then reads the same objects, so a restored cell keeps its tiered history. There is no
`REMOTE` table, no second uploader and no second pack format: the old engine's `tier.rs` (4,838
lines) and its packer go in E7, and the archive's format that E1 keeps is the only one. The size
is 5 to 6 PRs, adding an estimated 5,000 to 6,000 lines with their property tests.

**What the cell does not have, and what to do with each** (from `docs/ARCHITECTURE.md`, "Not
built yet"). With no backward compatibility, nothing has to come back for a user who has data:

| Feature | Recommendation |
|---|---|
| The agents' features (extents, forks, event read, traces export) | **Port** (E3). The gateway's products need them. |
| Some metrics (index entries in memory, waits, peer links) | **Port** the peer-link gauge. It is small and an operator needs it. Drop the rest. (The prefix counter is ported: `leader0_token_appends_total` and `leader0_token_append_bytes_total`, "Metrics and positions that do not grow with the sessions" in docs/ARCHITECTURE.md.) |
| A cap on a stream's writer logs | **Ported** (`max_writer_logs_per_stream`, capped at the table's `LOGS_MAX`). It is a small bound on memory that one client can otherwise grow. |
| Idle streams leaving memory | **Defer** to the 500k-streams work. Don't port the old engine's `dormant` code. |
| A panicking request failing alone | **Partly built.** A read's job that panics fails alone; a panic on the log's thread, or in the loop, ends the node, which restarts and recovers. |
| Tiered streams (`tier`, `remote_retention_ms`), split packs (`split_stream_bytes`) and the upload limit (`upload_bytes_per_sec`) | **Port, as one step** (T, above). The owner's decision. |
| Write caching (`flush_delay_ms`) | **Port later**, after one engine and T (W, below). |
| Fair group filling between prefixes | **Port at low priority**, after W (L, below). |
| `delete_within_ms` | **Port at low priority**, after W (L, below). |
| Per-node keys (`node_key`, `require_node_keys`) | **Port at low priority**, after W, under security (L, below). |
| `copy` into a cell | **Dropped** (below). |
| Compacted streams (`compacted`, `compacted_stream_bytes_max`) | **Dropped before 1.0.** E2 refuses both by name. Their old-engine code, models and docs go with E7. They come back, if ever, on the cell, model first. |
| `copy_ratio` | **Dropped.** The cell keeps what streams retain in its kept file (`old.rs`), bounded to half the cap, and copies nothing forward in the log. E2 refuses it by name. The old engine's code, model configs and docs for it go with E7. |
| The one-node file backup (`backup`) and its restore | **Dropped.** The cell's archive to an object store covers it, a directory (`file:///dir`) included, with `leader0-node restore`. The docs say so now. `backup.rs` (794 lines) and its scenarios go with E7. |

Every row is decided.

**Write caching (W), after one engine and T.** The model (`cell_cache`) must cover the one exception
AGENTS.md makes to "Ack means durable":

- An entry is acknowledged once a majority has written it, and synced by each node within
  `flush_delay_ms` and before a segment is sealed. A failed deferred fsync is fatal on that node
  (`Error::Fatal`, exit 70), and is never retried and acknowledged.
- Raft's vote and term (`HardState`) are never cached. They are synced before a vote is answered,
  or two leaders could share a term.
- What a power cut may lose: an acknowledged entry is lost only if a majority loses power within
  the window. With one node, a power cut loses what it acknowledged. The invariant the model
  checks is this weaker one, and each rule gets a switch.
- A node back from a power cut doesn't tell a reader that it has a stream to its end until it has
  caught up from its peers. It starts even if its operator has turned caching off since the cut.
- The 10 scenarios that `docs/ARCHITECTURE.md` lists come back. AGENTS.md's exception names the
  cell in place of `LocalNode::open_as`.

**Low priority, after W (L), each model first:**

- **Fair group filling.** The model checks that a small writer under one prefix is not held behind
  another prefix's backlog: each prefix with a write waiting gets a share of the next group, so
  its wait is bounded by a few groups whatever the other's backlog. The scenario of
  `docs/ARCHITECTURE.md`'s list comes back.
- **`delete_within_ms`.** The model checks that deleted or expired bytes are gone from the disk
  and from the store within the bound, across a restart and a leader change, and that no
  acknowledged byte still retained is removed. It extends `cell_bucket` for the store's side. The
  4 scenarios of the list come back.
- **Per-node keys (security).** The model checks that a node whose key is taken out of the list
  is refused by the others, on peer and Raft traffic, while they go on, and that no request is
  accepted from a peer that is not authenticated (AGENTS.md's invariant). The scenario of the list
  comes back.

**`copy` into a cell is dropped (the owner's decision): not built.** There is no 0.10 data to move,
and an old data directory is already refused by name. The old engine's `import`
(`node/import.rs`, 741 lines) and the `import` model (405) go with E7. This PR takes the
"`copy` into a cell" entry out of the "Not built yet" lists of `docs/ARCHITECTURE.md` and
`docs/proposals/cell.md`. What the cell's mover and `restore` use of `leader0-wire`'s `import`
stays. The parked branch `claude/cell-copy-receive` (`b94a89a`) will not be merged.

**`serve --single`:** no such flag. A one-node cell is `init --nodes 1`, the same engine and the
same commands.

The size of E1 to E7 with K: **13 to 17 PRs, removing about 77,000 lines.** That is `crates/node`
less the ~20k kept, node-agents less what E3 ports, the old engine's models, and the old-engine
steps of `crates/acceptance`. T adds 5 to 6 PRs and an estimated 5,000 to 6,000 lines. W and L
come later.

### What E7 loses: the coverage audit

Every test, model, proof and scenario that runs only against `crates/node` or `crates/node-agents`,
sorted by family. Out of scope here, owned elsewhere: the export's model and property tests (#383),
tiered streams (T), and E5's scenarios still on `leader0-node-single`. Verdicts come from reading
the cell's assertion, not its name; nothing was run. **EQUIV**: a cell twin holds it. **DROPPED**:
deliberately, with the section that says so. **GAP**: the cell keeps the behaviour and no cell
test checks it. S1 can lose or misstate acknowledged data; S2 ordering or availability; S3 what an
operator reads.

| Family (old engine) | Verdict | Twin, or the doc that drops it |
|---|---|---|
| WAL group commit, ack after a failed fsync, roll, spare segment, retention drop (~26) | EQUIV | `model_sim` (`SyncFails`), `model_cell`, `wal.rs`; the log itself is `leader0-storage`'s tests |
| WAL write caching (8), fair tenant queue (3), commit delay (5), `models::wal` | DROPPED | section 4: W, L, E5's `commit_delay_us` row; AGENTS.md's caching exception has no code after E7 |
| `dedup.rs` window, cap, squeeze, clock back (~59) | EQUIV | `cell/src/dedup.rs`, `cell_dedup`, `table/model_table`, `dedup.feature` |
| `store/`: frontiers, gaps, held batches, epochs, fences (~25); cursor, tail, seek by time (~30); trim and retention by age (~25); delete floors and doomed logs (~19) | EQUIV | `table/model_table`, `cell_gap`, `cell_late`, `cell_held`, `read.rs`, `cell_share`, `cell_cut`, `cell_delete_*` |
| `store/`: dormant streams (~20), cleaner copy-forward (~15), index files, summaries, RAM index (~45) | DROPPED | section 4: idle streams, `copy_ratio`; a cell has no index files |
| `store`: identity, duplicate against conflict (`duplicate_and_conflict`, `model_late`, `model::the_store_follows_the_identity_rules`) | **GAP S1** | G1 |
| `node/props_restart`, `props_recovery`, `props_damage`, `props_snapshot` | EQUIV; `streams.redb` fences DROPPED | `model_cell`, `seg.rs`, `recovery.feature`, `formats.feature`; section 4 `diskfull` |
| `node/props_memory` (hot-stream bound), `props_config` (128 nodes), `model_dropped`, `model_shuttle`, `smallmap`, `timed`, `to_end` | DROPPED | section 4: idle streams, a cell is at most three nodes, async-cancel glue is gone |
| Owned streams: `owned/`, `owner/`, `ownership`, `model_owned_crash`, models `owned_*` (~9k lines) | EQUIV; the `streams.redb` group commit and its Kani proof DROPPED | a claim is an op of the log: `cell_log`, `model_table`, `model_node` owner ops, `owned.feature`, `owned-one-node.feature` |
| Feeds of plain streams, `SubscribeMany`, drain, suspend, positions, append-many frames | EQUIV | `model_node` `feed(many)`, `model_sim::feeds`, `drain.feature`, `suspend.feature`, `model_table` positions |
| Feed of an **owned** stream across a takeover (`model_live_feed::direct_multicast_handles_gaps_folded_epochs_and_owner_logs`, `props_many_feed::owner_log`) | **GAP S2** | G4 |
| `node/import.rs` and `import`, backup and `restore` models, `sync` | DROPPED; `sync` waits for T | section 4: `copy` into a cell, the one-node backup |
| `props_edition`, `community.rs`, `props_tokens` (tables), `panics.rs`, `status.rs`, `addon.rs` | EQUIV | `config.feature`, `community.feature`, `cell/tests/node.rs`, `edition.rs`, `cell/src/panics.rs` |
| `props_metrics`: per-class series, positions, `data_dir_free` | EQUIV | `model_node` metric helpers |
| `props_metrics`: fsync, append and retention timers, trims and deletes counted, subscriptions by outcome, process CPU, data-dir bytes against `du`; the label round-trip proptest | **GAP S3** | G5 |
| `model_conns`: scrape cut short holds its slot, admin reads wait apart, cap | partly **GAP S3** | `connections.feature` and `the_metrics_port_is_bounded` hold the cap and idle drop |
| `props_gate` memory resource | **GAP S3** | the cell gates `disk` and `log` only; say whether memory refusal is meant to return |
| `model_compacted_cap`, compacted streams | DROPPED | section 4 |
| Fork node tests, `fork` and `cell_fork` models | EQUIV | `model_node/model_fork.rs` (leader death, epoch fences, parked asks) |
| Extents: whole events, refusals of `dedup`, `compacted`, `retention_bytes` | EQUIV | `model_node` extents tests |
| Extents: trim at an arena start, orphan, idle slack (~17), `ExtentsTrim` configs | DROPPED | E3: a class with `extents` is kept whole |
| Extents event read at the frame bound; a damaged record fails the read, not `gone` | **GAP S2** | G3 |
| `go_fixtures` (fork event bytes shared with the Go client) | **GAP S3** | G6 |
| Archive golden corpus (`tests/fixtures.rs`) | **GAP S1** | G2 |
| Agents on a `compacted` stream (`agents.feature`, `sdk_model` mailbox and checkpoints) | **GAP S2** | G7 |
| Traces export's node-driven tests (24 in `node-agents/src/export/props.rs`) | **GAP S2** | G8 |
| `acceptance-agents`: 20 of 29 files run on the cell after E4's harness switch; `no-agents.feature` and extents scenarios 3 and 4 DROPPED (E3); `tiered` is T; `agents.feature` is G7 | mixed | E4 |
| CI: shuttle (four node models go; `leader0-storage`'s stay), Kani (one proof goes with `streams.redb`), perf-gate (cell already), mutants and acceptance scripts (re-point) | DROPPED or re-point | see E7 checklist below |

**Gaps, most safety-relevant first.** The ported ones are marked with their pull request when open.

- **G1 (S1) Duplicate against conflict.** "A byte-identical retry is a duplicate; any other overlap
  is a conflict" is decided by `read::same` and `Table::plain`/`retried`; `read::same` has no test
  of its own and `model_table` compares `Duplicate` with `Taken` but not how `Taken` resolves. Port
  `store/tests.rs::duplicate_and_conflict` and `model_late` as a property over overlapping ranges
  (partial overlap, a split retry, a retention-taken original, across a snapshot restart).
- **G2 (S1) Archive corpus.** `clients/fixtures/archive.json` pins PCAR and PCAP bytes (v3, split,
  zstd) and the refusals of v2 and v4. The test lives in `crates/node/tests/fixtures.rs`, through a
  re-export of `crates/export`'s archive. Move it beside `crates/export/tests/compactor.rs`.
- **G3 (S2) `read::event`.** Port `props_event` (refused past `MAX_FRAME_BYTES - 1024`, served at
  the byte) and `props_damage` (an unreadable batch is an error).
- **G4 (S2) A live feed of an owned stream** across a takeover: in sequence, never a superseded
  owner's batch. Drive `"own"` in `model_node.rs`.
- **G5 (S3) Metrics.** The timers, counters and the label escaping of `node.rs::label`.
- **G6 (S3) The fork fixture**, Rust side, into `crates/wire` (`fork_event`).
- **G7 (S2) Agents' checkpoints and mailbox on a `compacted` stream.** E2 refuses `compacted` and
  no step says what replaces it. Checkpoints of the cell's streams need a test of their own (a fix
  is in flight).
- **G8 (S2) The Traces export** (`node-agents/src/export/props.rs`, 24 node-driven tests: two nodes
  compacting, a delete racing a merge) is not #383's and not named by E7's "Not before". Port them
  to the cell's `Host` before `Traces` moves, or the formal-coverage gate loses 1,006 lines.
- **G9 (S2) The one-node dedup window after a restart** is held by `dedup.feature` alone
  (`props_restart::the_dedup_window_starts_at_the_oldest_segment_within_it` has no twin). A restart
  keeps only the log past the last snapshot, by design; port as a model test if the docs promise
  more.
- **G10 (deferred on purpose) Physical erasure of deleted bytes** (`model_followed`, `FollowedDisk`):
  L. `spec/README.md` keeps it under Not verified.

**E7 checklist the audit adds** (no test is lost by these; the PR fails to build without them):
re-point `crates/cell/fuzz`'s `client` and `client_reqs` targets off `leader0_node::node::NodeConfig`;
re-point `crates/bench`'s `the_steps_measure_a_node_and_hold_it_to_what_it_acknowledged` at a
one-node cell; re-point `scripts/mutants.sh` and `mutants-select.py`'s `NIGHTLY`; drop the
perf-gate path list's `crates/node/**`; delete `no-agents.feature` and extents scenarios 3 and 4;
move `Traces` with its tests; repoint the comments of the kept models (`suspend`, `livefeed`,
`start_time`, `append_many`, `latest`, `storage`, `extents`, `fork`) that name `crates/node`
symbols; strike the write-caching exception from AGENTS.md's first invariant; drop
`spec/README.md`'s rows for `model_dropped`, `to_end`, the store and dormant models.

## 5. Wire v2

Do it after E7, so that one server speaks it. Then there is one version bump, and every SDK moves
in the same train. Each part removes code. Take only the parts that do:

| Part | What it deletes | Keep? |
|---|---|---|
| `NotLeader` inline, with the leader's address | the clients' hashing and hedging (item 5), and the cell's forwarding hop | yes |
| No gap holding | `gap_held_ms`, `max_held_batches_per_feed`, the feeds' held queues on both sides | yes |
| One kind of stream (owned and plain unified: an owner is a producer that expects a number and holds an epoch) | `wire/src/owned.rs`, the `Owner` frame, and each SDK's owner layer (`owned.go` 425, `owned.rs` 827, `owner.py`, `owner.ts`) | yes, the largest client cut |
| A fixed-size `Ack` | the variable ack codecs in six languages | yes |
| Dedup in apply | the known limit of a key sent again after a failover being stored twice | yes, it is a fix as well |
| An idempotent `Delete` | the clients' delete-retry special cases | yes |
| u64 offsets | the u32 wrap checks. It is a format bump of the segment and index: bump the versions | yes, in the same bump |

Each part gets a change to its model in `crates/models` first. The whole is about 7 to 10 PRs on
the server, plus one per SDK. Old peers and clients are refused by name at the hello (`OldProtocol`).

## 6. Stop, or don't build

**Open PRs to hold:**

- **Hold #223** (a Parquet writer of our own) and **#280** (an S3 store of our own) until E7. Each
  adds ~3k lines to replace a dependency that works. Take them only with a measured reason (build
  time, a bug, size), and then delete the dependency in the same PR.
- **Hold #222** (klaw search in the models). It rewrites 36 model files that items 2 and 4
  then delete. Rebase it onto what remains after E7.

#199 (the S3 client proof of concept) stays open: the owner keeps it. #216 and #218 are handled
outside this plan. #320 is merging.

**Not to build before 1.0:** the mover's command (`mover.rs` is built and has no command. Keep it,
because `restore` uses it, but wire nothing to it), cross-cell placement, archive packing across
logs, the traces reader, a new SDK language, and new framework adapters in the SDKs.

**Deferred: a lost tail found under any leader** (`remembers_acked`). A cell's node whose disk
lost records it had synced exits only while the leader that heard it still leads
(docs/ARCHITECTURE.md's known limit; a later term's leader fills it again, and nothing
acknowledged is lost). Finding it under any leader needs the end a node acknowledged to outlive a
change of leader: either each member's acknowledged end in the leader's replicated state, so a new
leader's heartbeats name it, or the node's highest acknowledged index in a small file apart from
its segments, synced before the node acknowledges past it and checked at open. That costs a sync
of its own (batched with the group commit's, a second fsync per group): kept in the WAL's records,
it would be lost with them. Either
is a protocol change: a rule in `CellRewind` with a config that turns it off and fails, and the
failing test first. Not before the engine work is done.

**SDK surface to drop before 1.0**, in every SDK: the mesh options (item 5), the owner as a
separate type (at wire v2), and the reader's record of what it missed. Every remaining SDK
(Rust, Go, Python, TypeScript) stays through wire v2.

## 7. Order

1. **Now:** item 8 (dead deps), one PR. Item 4 (dead models) is done.
2. **One engine** (every owner decision is in):
   E1 (done) → E2 → E3, and T (after E1 and E2) → E4, and E5, in parallel → E6 → E7, with items
   2, 3 and 6 in E7. K (done) landed beside E4.
3. **The SDKs:** item 5, one PR per SDK, once E4 has every SDK's integration tests on a cell.
4. **Wire v2** (section 5), then the owner-layer cut in every SDK.
5. **Write caching** (W).
6. **Low priority** (L): fair group filling, `delete_within_ms`, per-node keys.
7. **Any time** (section 8): S1 to S6 one PR each; G1 to G3 as their dependencies land.

Every PR in this plan says which test failed first, or, for a deletion, which scenarios and
formal checks still hold the promise. Every PR runs `scripts/ci-local.sh` and the formal gate
before it leaves draft.

## 8. Small fixes and slimming (no format or wire change)

None of these has a pull request. They are independent of E1 to E7 unless the table says so. None
adds a feature. Each is checked against `main` again before it is started.

| Item | What | Size | Depends on | Risk |
|---|---|---|---|---|
| **S1** (done, #415) | The gateway's frames door hedges no append where the nodes name a leader (`MeshClient::append_round`), and asks them before its first. 20 batches of 100 kB, each slowed by 60 ms fsyncs, grew the leader's log by 2.00 times what was appended before, 1.01 after. | S | — | medium: a silent node |
| **S2** | The frames door splits `AppendMany` into one append per stream (a known limit, noted in the code). Forward it whole. | S | S1 | medium: partial failures answer per stream |
| **S3** | Delete the protocol variants no one sends: `Kind::{Replicate, ReplicateMany, HashOnly, ReplicateTimed, Import}`, and the `Control` and `ControlResp` variants of the mesh (`Admit`, `Place`, `Voters`, `Lacks`, `Inventory`, `Fences`, `Promise`, `Own`, `Placement`, `Fetch`, `FetchLog`, `Repair`). Those the old engine or the gateway still match wait for E7; `Placement` needs `suspend` moved off it first. | M | partly E7 | low |
| **S4** | The error text "this node is of a mesh" (`wire/src/proto.rs`) is wrong on a cell. | S | — | low |
| **S5** (done, #417) | `Node::again` holds the core as an `Option` (`CoreCell`) and drops the old one before it opens the new: no throwaway core in `dir/none`. | S | — | medium: recovery path |
| **S6** (done, #417) | `log_shares` and `object_store` are fields of the cell's config: neither is cut out before the node runs. | S | E2's config (done) | low |
| **G1** | `Http::has_owner` asks several nodes and counts majorities; on a cell one node answers. | S | E4 | medium: OTLP's ambiguous appends |
| **G2** | `durable` polls up to 10 × 50 ms (`UNREAD_WAIT`) and the agents' tasks await `Owner::told()` for a plain reader to see an owned write. On a cell a committed write is visible once applied: remove the waits where a read through any node is shown to see it. | S | E4 | medium: read your writes through a follower |
| **G3** (done) | The Kafka listener claimed every partition when a topic was created, for the mesh's fencing rule. It claims one at its first use. | S | K | low |

The multi-node reads of `Latest`, `Position`, `CursorAt` and an empty `ReadCursor` are the SDK's,
which the gateway calls: they go with item 5.
