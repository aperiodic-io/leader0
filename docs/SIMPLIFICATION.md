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
| C | 11,587 | 5,526 |
| Rust (`clients/rust`, plus `rust-agents`) | 12,417 | 1,166 |
| TypeScript | 10,816 | 8,513 |
| C++ | 942 | 276 |

Every SDK still has the mesh's layer: it routes a stream to `xxh3_64(stream) % n`, hedges an
append across a stream's nodes, and reads a quorum of nodes (`ask_quorum`, `quorum_read`,
`start_at`'s quorum). A cell has one leader. Every node already forwards a write to it, and every
node serves reads of what has been applied. These are mesh-era rules
(`clients/ARCHITECTURE.md`, the mesh layer, R11 and R17) that a cell does not need.

### What the cell takes from the old engine

The cell links `leader0-node` for more than the export. Today it uses all of these:

| From `leader0-node` | Used by the cell for | Size there |
|---|---|---:|
| `node::{NodeConfig, StreamConfig, PeerConfig}` | its whole config. `node.rs::unserved` lists ~30 mesh fields it ignores and ~15 it refuses | `node/config.rs` 1,035 |
| `export::{Exporter, Host, ExportConfig, ids}` | the Parquet + Delta export | `export*` 17,569 (Iceberg 4,686 of it) |
| `archive`, `obj::Bucket`, `tier::ObjectStoreConfig` | the off-site archive and `restore` | 1,026 + 672 + a struct of `tier.rs` (4,838) |
| `node::digests` | dedup's digest | small |
| `metrics::Histogram`, `sigterm`, `node::{du, volume, encrypted_volume}`, `store::{Recovery, Unread, now_ms}`, `addon::NOT_IN_BUILD`, `proto` | utilities | ~600 |
| `summary::Db` (redb) | the export host's state, in the export's model tests | `summary.rs` 2,118 |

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
| `manifest` (dead, in flight), `backup`, `gate`, `community`, `smallmap`, `timed`, `to_end`, … | 3,100 | 1,600 | 1,200 | no |

**Duplicated between `crates/node` and `crates/cell`:** the WAL (2.8k / 1.7k), dedup (2.1k / 1.2k),
the stream store against the cell's table (16.5k / 3.0k), owned streams (9.1k / part of `serve` and
`table`), the archive restore (`backup` against `restore`), the metrics, and the config refusals.

### Models

Of `crates/models`' 50.6k lines:

| Group | Lines | Files |
|---|---:|---:|
| The cell (`cell_*`, `failover`) | 12,270 | 25 |
| The old engine (`store`, `deletes`, `owned_replica`, `owned_group`, `owned_local`, `sync`, `wal`, `tiered`, `dedup_gap`, `gate`, `import`, `restore`) | 8,911 | 12 |
| Kept for the code they check, whichever engine (`storage`, `identity`, `seed`, `suspend`, `archive`, `export`, `export_compactor`, `livefeed`, `append_many`, `start_time`, `latest`, `dedup_read`) | ~12,000 | 12 |
| Protocols modelled and never built (`db_log`, `archive_pack`, `traces_reader`) | 2,344 | 3 |
| A protocol whose code is dead (`manifest_chain`: `manifest.rs`, in flight) or being deleted (`emptiest`: #311) | 1,271 | 2 |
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

- #310: the cell's fuzz targets run in CI.
- #311: delete the storage holes, the middle-of-log drop.
- #312: skip share accounting when shares are off.
- The gateway hedging against a cell.
- Cutting the cell's dependency on `leader0-node` down to the export. The table in section 1 is
  what that work has to move.
- `testkit` and `dev` running on the old engine.
- The dead `Kind` / `Control` / `ControlResp` variants (`HashOnly`, `ReplicateMany`, …).
- `manifest.rs` and its `ring`.
- The unwired `object/http.rs`.

## 3. Ranked deletions

The ranking is by lines removed per unit of risk and effort. Each item keeps the invariants of
AGENTS.md. The last column of the summary says what holds them once the code is gone.

| # | What goes | Lines removed | Risk | PRs | Depends on |
|---|---|---:|---|---:|---|
| 1 | **The old engine, `crates/node`, less what the cell keeps** (section 4) | ~68,000 | high, staged | 12–15 | section 4's steps |
| 2 | **Old-engine models** | 8,911 | low, once #1 lands | 1 | 1 |
| 3 | **`crates/node-agents`**, ported to the cell (section 4, E3) | ~4,000 net | medium | (in 1) | E1 |
| 4 | **The Kafka listener** (`crates/kafka`, `gateway/src/kafka.rs`, model `kafka`, fuzz `kafka`, 20 scenarios, `docs/KAFKA-COMPATIBILITY.md`) | ~9,500 | low (it is experimental) | 1 | owner's call |
| 5 | **The Iceberg export** (`export/iceberg.rs`, fuzz `iceberg_manifest` and `iceberg_metadata`, model `export_iceberg`, the `apache-avro` and `miniz_oxide` deps) | ~5,500 | low | 1 | none |
| 6 | **`crates/router`**: no shipped binary links it (models `router`, `router_lease`; `router.feature` and its steps; `docs/TRACE-ROUTER.md`) | ~4,700 | low | 1 | none |
| 7 | **Models of things never built or already dead** (`db_log`, `archive_pack`, `traces_reader`, `manifest_chain`, `emptiest`) | 3,615 | none | 1 | #311 for `emptiest` |
| 8 | **The SDKs' mesh layer** (quorum reads, hash routing, hedging, `missed`) in all five SDKs | ~4,000 (estimate) | medium | 5 (one a SDK) | wire v2's `NotLeader` (section 5), or the cell's forwarding as it is |
| 9 | **Mesh-era docs**: `docs/ARCHITECTURE.md` rewritten for the cell alone; `spec/OWNED.md` and `OWNED-CONFIG.md` shrunk to the cell's owned streams; finished proposals (`cell.md`, `one-node-binary.md`, `scale-out.md`, `dependency-rewrites.md`) moved to `docs/proposals/done/` or deleted | ~3,000 (estimate) | none | 2 | 1 |
| 10 | **The cell's own config**: a `CellConfig` with only what the cell serves, `deny_unknown_fields`, and no `unserved()` list | ~700 | low | 1 | E1 |
| 11 | The C++ SDK, and the C SDK frozen at wire v1 | 942 (C++); 11,587 if C goes too | low | 1 | owner's call |
| 12 | Dead dependencies (above) | ~10 | none | 1 | none |

### 1–3. The old engine

Section 4 has the steps. Here is what goes and what stays.

**What goes:** `crates/node` except the parts listed under "What stays". That is `node/`, `store/`,
`owned/`, `owner/`, `tier` (less one struct), `wal`, `dedup` (less `digests`), `backup`, `gate`,
`community`, `manifest`, `smallmap`, `timed` and `to_end`. The two binaries `leader0-node-single`
and `leader0-node-single-agents` go too. With them go the old engine's shuttle tests
(`model_shuttle` of `leader0-node`), its Kani proofs (`-p leader0-node --lib`), the `node` suite's
run against `leader0-node-single`, and the test hooks of the `test-util` feature.

**What stays:** a crate named `leader0-export`, or a module of the cell. It holds `export*`
without Iceberg (~12.9k), `archive` and `obj` (~1.7k), `ObjectStoreConfig`, `digests` and the
utilities (~0.6k). The export's model tests stay as they are, and so do the archive's and the
export's Kani proofs and fuzz targets. `leader0-export-compactor` stays.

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
name, or unknown once item 10 lands.

### 4. Kafka listener

**What goes:** `crates/kafka` (8,400 lines), the gateway's Kafka door (`gateway/src/kafka.rs`, 302),
the `kafka` model (362), the `kafka` fuzz target, `kafka-listener.feature` (19 scenarios) and
`kafka.feature` (1), and `docs/KAFKA-COMPATIBILITY.md`.

**What a client sees change:** a Kafka client can no longer connect to a gateway. The gateway's
config field for the Kafka door is refused by name.

**Why:** it is experimental, it is a second wire protocol to keep correct, and nothing before 1.0
needs it. It can come back after 1.0 on the cell's API alone. This one is the owner's call, and my
recommendation is to delete it.

### 5. Iceberg

**What goes:** `export/iceberg.rs` (4,686 lines), the `export_iceberg` model (378), the fuzz
targets `iceberg_manifest` and `iceberg_metadata`, the `apache-avro` and `miniz_oxide`
dependencies, the Iceberg scenarios of `export.feature`, and the Iceberg half of
`docs/EXPORT-FORMATS.md`.

**What stays:** Parquet with the Delta log.

**What an operator sees change:** an export that names the Iceberg format is refused by name.

### 6. Router

**What goes:** `crates/router` is not linked by `leader0-gateway-community`, `leader0-node` or the
CLI. Only `crates/acceptance-agents` links it, as a dev-dependency that starts it from a test.
Delete it, together with `router.feature` and its steps, the `router` and `router_lease` models,
and `docs/TRACE-ROUTER.md`. An edition outside this repository that starts the router moves the
crate in with it.

**What a client sees change:** nothing that a shipped binary does today.

### 7. Models of nothing

**What goes:** `db_log`, `archive_pack` and `traces_reader` are modelled before being built, and
nothing builds them (#216 is the store that `db_log` models: see section 6). `manifest_chain`
models the dead `manifest.rs`. `emptiest` models the holes that #311 deletes. Delete these files,
their configs in `pr` and `nightly`, and their rows in `spec/README.md`.

**What stays:** a proposal that is built later brings its model back with its first PR, as AGENTS.md asks.

### 8. The SDKs on a cell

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

### 10. The cell's config

The cell reads the old engine's 75-field `NodeConfig`. It ignores the mesh's settings (repair,
summaries, the control plane's timings, `copy_ratio`, `dormant_after_ms`, …) and refuses about 15
others one by one (`node.rs::unserved`). Replace it with a `CellConfig` that holds the fields the
cell serves, and refuse unknown fields. The refusal tests become one property: a config with an
unknown field is refused by name. The example configs under `docs/` lose their dead
fields in the same PR.

## 4. One engine

The goal is that the cell serves everything the old engine serves today, and then `crates/node`
is deleted. Here is what blocks it, item by item, in order:

| Step | What | Blocks | PRs |
|---|---|---|---:|
| **E1** | Move what the cell uses from `leader0-node` (the table in section 1) into `leader0-export` or the cell. Cut the export's `LocalNode` dependency down to its `Host` trait, which the cell implements. | everything below | 2–3 |
| **E2** | The cell's own config (item 10). | E5 | 1 |
| **E3** | The agents' features on the cell: context extents (a class's rules applied at the leader, as an op), forks of owned streams (an op of the log), the extents event read, and the traces export (an `Exporter` type, which the export already takes). The cell's edition hook (`edition.rs`) has the shape for this. The `NOT_IN_BUILD` refusals in `serve.rs` go. Each step gets a model first (`cell_fork`, `cell_extents`), as AGENTS.md asks. | E4, and every scenario of `acceptance-agents` | 3–4 |
| **E4** | `testkit`, `dev` (`gateway-community/src/dev.rs`) and the tests of the gateway's crates start `leader0-node` as a one-node cell, not `leader0-node-single-agents`. | E6 | 1–2 |
| **E5** | The `node` suite runs against a one-node cell. Each of the 148 old-engine-only scenarios is either **kept** (it passes on the cell, perhaps after a step change), **ported** (a feature the cell keeps; see the list below), or **deleted** with the name of a feature section 4 drops. Do it file by file, `storage`, `single-node`, `export` and `object_store` first. | E6 | 3–4 |
| **E6** | `release.yml` ships `leader0-node` alone, and the Community install docs say `init --nodes 1`. | E7 | 1 |
| **E7** | Delete `crates/node` (less E1's crate) and `crates/node-agents`, the old engine's models (item 2), its CI jobs (shuttle, Kani, the `node` suite against `leader0-node-single`, the perf-gate rows of `leader0-node-single`), and the old engine's sections of AGENTS.md, `spec/README.md` and `docs/`. | — | 2 |

**What the cell does not have, and what to do with each** (from `docs/ARCHITECTURE.md`, "Not
built yet"). With no backward compatibility, nothing has to come back for a user who has data:

| Feature | Recommendation |
|---|---|
| The agents' features (extents, forks, event read, traces export) | **Port** (E3). The gateway's products need them. |
| Some metrics (appends per token prefix, index entries in memory, waits, peer links) | **Port** the prefix counter and the peer-link gauge. They are small and an operator needs them. Drop the rest. |
| A cap on a stream's writer logs | **Port**. It is a small bound on memory that one client can otherwise grow. |
| Idle streams leaving memory | **Defer** to the 500k-streams work. Don't port the old engine's `dormant` code. |
| A panicking request failing alone | **Defer**. The node restarts and recovers. |
| Compacted streams, write caching, `copy` into a cell, the one-node file backup, fair group filling, `delete_within_ms`, per-node keys, tiered streams, split packs and the upload limit, `copy_ratio` | **Drop before 1.0.** Delete their old-engine code, models and docs with E7. Each comes back, if ever, on the cell, with its model first. |

**`copy` (moving 0.10 data into a cell) is not needed.** There is no 0.10 data to move, and an old
data directory is already refused by name. Don't build it. Delete the old engine's `import`
(`node/import.rs`, 741 lines) and the `import` model (405) with E7, and the "`copy` into a cell"
entry of the docs now. Keep what the cell's mover and `restore` use of `leader0-wire`'s `import`.

**`serve --single`:** no such flag. A one-node cell is `init --nodes 1`, the same engine and the
same commands.

The size of the whole of section 4: **12 to 15 PRs, removing about 80,000 lines.** That is
`crates/node` less ~15k kept, node-agents less what E3 ports, the old engine's models, and the
old-engine steps of `crates/acceptance`.

## 5. Wire v2

Do it after E7, so that one server speaks it. Then there is one version bump, and every SDK moves
in the same train. Each part removes code. Take only the parts that do:

| Part | What it deletes | Keep? |
|---|---|---|
| `NotLeader` inline, with the leader's address | the clients' hashing and hedging (item 8), and the cell's forwarding hop | yes |
| No gap holding | `gap_held_ms`, `max_held_batches_per_feed`, the feeds' held queues on both sides | yes |
| One kind of stream (owned and plain unified: an owner is a producer that expects a number and holds an epoch) | `wire/src/owned.rs`, the `Owner` frame, and each SDK's owner layer (`owned.go` 425, `owned.rs` 827, `owner.py`, `owner.ts`) | yes, the largest client cut |
| A fixed-size `Ack` | the variable ack codecs in six languages | yes |
| Dedup in apply | the known limit of a key sent again after a failover being stored twice | yes, it is a fix as well |
| An idempotent `Delete` | the clients' delete-retry special cases | yes |
| u64 offsets | the u32 wrap checks. It is a format bump of the segment and index: bump the versions | yes, in the same bump |

Each part gets a change to its model in `crates/models` first. The whole is about 7 to 10 PRs on
the server, plus one per SDK. Old peers and clients are refused by name at the hello (`OldProtocol`).

## 6. Stop, or don't build

**Open PRs to close or hold:**

- **Close #199** (S3 client proof of concept). #280 supersedes it, and it touches the deleted
  `crates/cluster`.
- **Close #218** (a disk check at start on the old engine). It touches `crates/node` and the
  deleted `crates/cluster`. If the check is wanted, redo it on the cell after E7.
- **Close #216** (a store of the node's own in place of redb). With the old engine gone, redb is
  left only in the export host, if anywhere. Delete its model `db_log` (item 7).
- **Hold #223** (a Parquet writer of our own) and **#280** (an S3 store of our own) until E7. Each
  adds ~3k lines to replace a dependency that works. Take them only with a measured reason (build
  time, a bug, size), and then delete the dependency in the same PR.
- **Hold #222** (klaw search in the models). It rewrites 36 model files that item 2 and item 7
  then delete. Rebase it onto what remains after E7.
- **Hold #320** (an export scope's tables). It is a new feature, and it waits until after the cut.

**Not to build before 1.0:** the mover's command (`mover.rs` is built and has no command. Keep it,
because `restore` uses it, but wire nothing to it), cross-cell placement, archive packing across
logs, the traces reader, a new SDK language, and new framework adapters in the SDKs.

**SDK surface to drop before 1.0:**

- The C++ SDK (942 lines, a wrapper of the C one). Drop it.
- The C SDK: keep it at wire v1, and drop it at wire v2 unless someone asks for it before then.
  This is the owner's call.
- In all SDKs: the mesh options (item 8), the owner as a separate type (at wire v2), and the
  reader's record of what it missed.

## 7. Order

1. **Now, in parallel, each 1 PR:** items 12 (dead deps), 7 (dead models), 6 (router), 5 (Iceberg).
   Close #199, #216 and #218.
2. **Owner decisions:** Kafka (item 4), C and C++ (item 11), and the drop list in section 4. Each
   is recommended above.
3. **One engine:** E1 → E2 → E3 → E4 and E5 in parallel → E6 → E7, with items 2, 3 and 9 in E7.
4. **The SDKs:** item 8, one PR per SDK, once E4 has every SDK's integration tests on a cell.
5. **Wire v2** (section 5), then the owner-layer cut in every SDK.

Every PR in this plan says which test failed first, or, for a deletion, which scenarios and
formal checks still hold the promise. Every PR runs `scripts/ci-local.sh` and the formal gate
before it leaves draft.
