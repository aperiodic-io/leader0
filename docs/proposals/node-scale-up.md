# Proposal: a node that uses a large machine, and keeps what it promised to retain

Status: option A's storage support (drops from the middle of the log, the gaps in the manifest and
the `Emptiest` model) was deleted in leader0#311 and would have to be built again. Proposed; the owner's decisions are [recorded](#decisions) (2026-12-23). Nothing here is
built unless it says so. Line numbers are of `77dc67c`
(2026-12-23). No benchmark was run for this plan: a number is from the code, from the docs, or
marked *estimate*. The engine it plans for is to be replaced ([cell.md](cell.md)), so what is not
built here waits, to be planned again on the new one.

[scale-out.md](scale-out.md) is about a cluster with many nodes. This is about one node with many
cores, disks and streams, and about the costs outside that proposal that still grow with the
cluster. It builds on that proposal's open pull requests and repeats none of them.

Words used below: the **log** is a node's one segment log, and a **writer log** is one writer's
batches on one stream. The **cap** is `retention_bytes` of the node. A segment is **absorbed** once
its batches have left RAM and are read from its index. A list of nodes has **settled** when each
node holds what the list gives it. A **placement group** is scale-out's section 7; a **reader
group** commits positions.

## Summary

1. **Retention comes first.** A node at its cap can cut a stream short of the retention its
   operator configured, and can cut a small stream because of a large one. Drop the emptiest
   segment instead of the oldest, which the storage log and the `Emptiest` model supported
   until leader0#311, and reserve each stream a share of the cap, within what the node can
   afford to copy.
2. **Then the manifest.** A log holds at most 1,336 segments, 1.3 TiB at the default size. Let the
   manifest's slots grow, writing the new format only once a log needs it.
3. **Then the append path's locks.** Every client append took the dedup lock, even with dedup off,
   which is the default. That was a small fix, and is built.
4. **Use several disks by running one node per disk.** Placement supports it; losing a whole machine
   of such nodes needs work first. Splitting one process into shards is designed below, and is
   built only if a measurement calls for it.
5. **In the cluster:** ask peers for lists of streams at once, and put reader positions on a few
   nodes instead of all, after placement groups.
6. **Dropped:** `io_uring`, `O_DIRECT`, `sendfile`, splitting `streams.redb`, a control-plane state
   in parts, and a rewrite of the JSON control requests. The reasons are
   [below](#not-worth-building-now).

## What the code does today

| Point | State | Where |
|---|---|---|
| One mutex over the store's index | confirmed | `Store::inner`, `crates/node/src/store.rs:1153` |
| Dedup and compaction locks on every append | confirmed, and fixed since (section 3) | `begin_local`, `crates/node/src/node/append.rs:23` |
| One WAL thread, one directory, blocking I/O | confirmed; partly addressed with write caching | `crates/node/src/wal.rs:307`, `:823` |
| About 1.3 TiB a node | confirmed: 1,336 segments, not 1,149 | `MF_SLOT`, `crates/storage/src/log.rs:91` |
| A roll stalls about 300 ms to write an index | already fixed, before the public history | the `leader0-seal` thread, `log.rs:3083` |
| One `streams.redb`, one write transaction at a time | confirmed | `Db::shared`, `crates/node/src/summary.rs:728` |
| Retention cut short, a small stream cut for a large one | confirmed; counted and logged, not silent | `fit`, `crates/node/src/node/retention.rs:463` |
| Segments dropped from the middle of the log | not built: the storage support was deleted | leader0#311 |
| At most 32 nodes, masks of node ids | already fixed: #135 | `MAX_NODES`, `crates/wire/src/proto.rs:1050` |
| `__positions` and `__floors` on every node | confirmed | `nodes_of`, `crates/cluster/src/node.rs:2251` |
| Any three nodes share streams | confirmed; #127 (model) and #143 (code), open | `crates/wire/src/placement.rs:18` |
| A stream's nodes worked out on each request | confirmed; #155, open | the same |
| Lists of streams ask one peer after another, and two silent nodes fail them | confirmed | `streams_of_all`, `crates/cluster/src/node.rs:1131` |
| A hand-off sends a batch per request | partly addressed: 64 at once, one stream at a time; #128 models several | `hand_off_stream`, `crates/cluster/src/node.rs:3076` |
| Control-plane state of 12 MiB in one message | confirmed | `MAX_STATE_BYTES`, `crates/cluster/src/control.rs:63` |
| Batches as JSON arrays | addressed | `encode_owner`, `crates/wire/src/proto.rs` |
| Control events recognised by their payload | confirmed for readers; no safety rule rests on it | `ControlEvent::parse`, `crates/wire/src/owned.rs` |
| Large events rebuilt in the reader's memory | confirmed, up to 256 MiB for each writer log | `crates/wire/src/chunks.rs` |

This pull request also corrects two descriptions that were out of date: the manifest's 1,149
segments in [MEMORY.md](../MEMORY.md), and the index written on the WAL thread at a roll in
[ARCHITECTURE.md](../ARCHITECTURE.md).

## 1. Retention that holds

### The limit

A node drops its oldest segments and copies forward what streams still retain in them. The copies
land among new batches and come round again. From ARCHITECTURE.md:

- A stream retaining 0.9 of a 1 GiB cap had each node copy 8 GB in 20 minutes, with an append p99 of
  0.3 to 0.8 s.
- `copy_ratio`, 1 unless set, bounds the copies by a credit: each byte taken in adds `copy_ratio`,
  each byte copied takes one. What a stream retains then fits only while it is at most
  `copy_ratio / (1 + copy_ratio)` of the cap: half of it at 1.
- The credit is the node's. When it runs out, `fit` cuts the stream retaining the most *among those
  with batches in the segments being dropped*, which can be a small stream while a large one spent
  the credit. The cut starts at the stream's oldest batch, so it takes more than the excess.

`leader0_retention_forced_total` and a warning say when it happens. A tier class is never cut: its
batches go only once the object store holds them (`trim_tiered`).

### Options

| Option | For | Against |
|---|---|---|
| **A. Drop the emptiest segment**, copies in segments of their own (`Emptiest`) | Needs storage's middle drop again, and a manifest that may list gaps (refused today). In the deleted model's steady mix, a stream retaining 7 of a cap of 8 is copied once and then stays | Copies are bounded, not gone. When appends land among a pass's copies, the model shows only that the node copies no more than it takes in |
| **B. Credit and cap by stream** | A neighbour cannot spend a stream's share | Alone, it leaves the rewriting |
| **C. A log per retention class** | A class whose streams all keep the same time needs no copies | An fsync per class, a store per log. It is section 4's work with another key |
| **D. A file per stream** | No copies at all | Millions of small streams: an fsync and a file each. This is what the shared log exists to avoid |
| **E. Move old data to the object store** | Built for `tier` classes. The local disk holds only what is not uploaded | Needs `object_store`; a cold read costs a request |

**Recommendation: A and B together, E where a store is configured, C only after section 4, never D.**

Copying does not disappear in a shared log: a segment that mixes streams must copy what is still
retained before its space comes back. A lowers it, to about once a batch in the model's steady
mix. B makes sure a stream within its share does not pay for another.

### Design

**A. The store and the node use middle drops.** The storage part was deleted in
leader0#311 and has to be built again.

- *Store:* a range is gone when its segment is not listed (a new `Reader` query), not when it is below the
  log's first LSN. The callers are `Inner::trimmed`, `Inner::went`, `Inner::reconcile`,
  `Store::begins` and `Store::trim`. Two more places rest on a log without holes:
  - The replay at a start (`crates/node/src/store/replay.rs:107`) steps by LSN and takes LSNs to be
    dense. `entries` would skip a hole, so a step that crosses one would return records the next step
    returns again. It must go on from the last LSN returned.
  - A rebuild of `streams.redb` asks whether retention cut the log by `first_lsn() > 0`
    (`crates/node/src/node/start.rs:387`). It must ask whether anything was dropped, a hole included.
- *Node:* `retain_segments` picks the sealed, absorbed segment with the most bytes it would not copy,
  the oldest on a tie. From a middle segment it copies every batch still served, except those with no
  older batch of their log and no retention of their own. It seals before the first copy and after
  the last, and syncs before the drop.
- *Finding the victim* must not read every index each pass. The store keeps the retained bytes of
  each segment, changed as streams trim. A restart counts them again from the summaries. The
  figure only chooses a victim, so a wrong one costs copies, never data.
- Deletes' rewrites and the age limit stay oldest first.
- Each pass that copies seals early twice, so logs hold more and smaller segments. That spends
  manifest entries, which is why section 2 comes next.

**B. Shares.** A stream's *share* is its `retention_bytes`. A stream kept by time alone may get one
from a new optional field of its config entry, `reserve_bytes`; without it the stream has no share,
and the node says so at its start.

- **What can be reserved** is `copy_ratio / (1 + copy_ratio)` of the cap, the part whose copies the
  credit pays for today (half with no `copy_ratio` bound). So a share costs no copies beyond the
  present bound, and B does not wait for A. There is no margin at that point, and today's model
  checks one stream at a quarter of the cap. If `RetainShare` finds a cut at the full figure,
  reserve less. A larger part can be reserved after A, once a model of A with bytes shows how much.
- **Shares are copied first.** A pass copies what streams hold within their shares before anything
  else. What streams hold past them is copied only from the credit that remains once a whole turn
  of the log's shares is set aside. So a large stream cannot spend what a small one needs.
- **Past its share** a stream competes for the rest, and the one furthest above its share is cut
  first. A stream with no share competes from its first byte, for less credit than it has today, so an
  upgrade can cut one kept by time alone sooner. The start warns of each such class by name.
- **Shares that add up to more** than can be reserved are all scaled down alike, so each may be cut
  below its `retention_bytes`. The start says so, as it does today, and
  `leader0_retention_reserved_bytes` shows the sum. A prefix class can match thousands of streams, so
  only the metric knows its sum. Streams named one by one are known at the start, and a new
  setting, `retention_strict`, off by default, refuses to start when theirs do not fit.
- **What is never cut comes out first.** A tier stream's bytes that are not uploaded yet, and an
  owned stream's past its checkpoint, are kept whatever the cap. While the object store is away they
  can leave less to reserve, and the metric shows it.

### Invariants

- *Ack means durable:* a copy is synced before the manifest drops its source, with write caching too
  (`durable_before_drop`). The checkpoint precedes the drop, as now.
- *Self-validating records:* a copy keeps its key, sequences, tag, times and payload.
- *Directory entries:* a middle drop must, as `DropFiles::finish` does, write the manifest
  durably, then remove the file, then sync the directory.
- *Batch identity:* only the LSN changes. A drop never raises a log's floor past a batch an older
  segment holds (`CapForgetsOldestFirst`), so repair does not fetch back what retention took.

### Formats, mixed versions and rollback

No wire format changes. The manifest listed gaps in format 2 until leader0#311; a gap is now
refused as damage, so the manifest's part has to be planned again. **An older release that reads
gaps does not understand them in its store.** It takes a range as gone only below the first LSN, so after a rollback it could derive a floor too low and have repair fetch old
batches again: the model's `gone_by_listing` rule. **Decided: one release** (see
[Decisions](#decisions)). The store's change and the node's first middle drop ship together, and a
log's first middle drop also marks its manifest so that the release before refuses the log by name
and writes nothing, instead of misreading it. A node that has dropped from the middle cannot go back;
the runbook says so, and the way back is a backup or a fresh node. Each node retains on its own, so
mixed versions need nothing more.

`reserve_bytes` and `retention_strict` are config fields. The release before ignores a field it does
not know (`NodeConfig::parse`), so it starts with them and keeps no shares. A tenant's class is not
in the config but in the control plane's state (`Class`, `crates/wire/src/control.rs:117`), and a
field there needs a new snapshot version. #139 takes 9 and #143 takes 10, so shares for tenants'
classes are left for a later change.

### Verification

- `Emptiest`, written again, gains bytes, two streams with retention of their own, and repair by
  LSN over a hole.
- A new model, `RetainShare`, extends `CopyBound` to several streams, with a switch for each rule:
  `shares_first`, `turn_set_aside`, `reserve_within_ratio`. Each has a config that turns it off and
  must fail `ShareKept`; `WritesOnceMore` holds throughout. It runs with the shares at exactly what
  can be reserved, a restart, and ratios of 1 and of a half.
- Model tests: the store against its reference with middle drops, eviction and restarts
  (`model_floor`, `model_dormant`, `model_replay`), and a rebuild from a log with holes; a pass
  against `RetainShare`'s reference.
- Acceptance, `storage.feature`: a quiet stream keeps its share beside one that writes many times the
  cap; the same with the node killed between the copies and the drop; a peer repairs from a log with
  a hole; a strict node refuses to start.
- No Kani proof: no decoder changes.

## 2. A manifest without a fixed slot

### The limit

`MANIFEST` is two slots of 64 KiB, written in turn, each with every segment in 49 bytes. A log holds
1,336 segments. The write gate refuses new writes past 1,300 (MEMORY.md, "A full manifest").

| `segment_size` | Log at most |
|---|---|
| 1 GiB (default) | 1.30 TiB |
| 128 MiB | 167 GiB |

At 1 GB/s of ingest the first fills in 24 minutes. Past 1,000 segments the node also stops sealing
early, so streams stay in RAM longer (MEMORY.md, finding 5). Lowering `segment_size` to save RAM
(about 340 B for each batch in the active segment) lowers the capacity with it.

### Options

| Option | For | Against |
|---|---|---|
| **Slots that grow** | One change to the layout. The write protocol, its model and its crash cases stay | The whole list is written at each roll: 0.8 MB at 16,384 segments |
| An append-only log of changes, with snapshots | Small writes | A second recovery protocol, with torn tails, for a file written about once a segment |
| Larger segments | No code | More RAM, longer recovery, coarser drops |
| The list in `streams.redb` | No bound | The log must open without the database, which is rebuilt from it |

**Recommendation: slots that grow, up to 16,384 segments** (16 TiB at 1 GiB, 2 TiB at 128 MiB).

### Design

- A file of format 4 starts with a small block that is never written in place: the format, the size
  of a slot, and a checksum. It is laid out as a slot of today with a short body, so an older release
  finds its checksum good and refuses the file by name (`slot_sums`, `log.rs:1381`). It fills 64 KiB
  and holds the block twice, so one bad sector does not lose it. Two slots of the new size follow.
  Without the block, an older release would find no slot it can check and report damage.
- The slots are written in turn, as now, and one torn slot leaves the other.
- A slot of format 4 says whether the log is written with write caching. Today the format number
  says it (3 with, 2 without), and recovery goes by it: without caching, damage before a later group
  is refused, never taken for a lost tail. `write_manifest` also rewrites the other slot when its
  format is above 2 and caching is off; that rule must mean format 3 alone.
- Growing writes a whole new file: `MANIFEST.tmp`, `fdatasync`, rename, directory fsync.
  `open_manifest` creates the file this way already. A crash leaves the old file or the new.
- The log grows its slots **before** the roll that needs the room, so a roll never meets a full slot.
- A log that never needed more is written as format 2 or 3, as now. One that did goes back by another
  whole new file once it holds 1,000 segments or fewer, so it does not switch back and forth.
- At the bound a node must stop taking writes in good time. The write gate closes some segments
  below it, as it does for a disk that is nearly full. Repair, hand-off and a pass's copies go on
  past the gate, so the room left must cover them, and near the bound a pass makes no early seals.
  `/metrics` shows segments used and allowed. A node warns at its start if its `retention_bytes`
  needs more segments than it may hold.
- Each sealed segment keeps two files open (the segment and its index), so 16,384 need about 33,000
  descriptors. The node raises its soft limit at the start. If the hard limit is too low it says so
  and closes the write gate earlier; it never sets a bound below the segments it holds.
- The early-seal limit becomes a share of the bound instead of 1,000.

### Invariants, versions and rollback

It touches *directory entries*, *formats are versioned*, and through the caching flag *ack means
durable*. **Decided: one release** (see [Decisions](#decisions)): it reads format 4 and starts it
when a log needs it.

A log that never passed 1,336 segments (1,335 with write caching) never has format 4, so it rolls
back as today. A larger one cannot go back: the release before refuses its manifest by name and
writes nothing. The runbook says so, and the way back is a backup or a fresh node. There is no
migration.

### Verification

- `SegmentRoll` gains `Grow`, with a crash at each step. Rules `whole_file`, `sync_dir_after` and
  `says_caching`, each with a config that turns it off and must fail.
- Properties: any list round-trips through growth and back; a cut or flipped byte never
  reads as another list; every
  file of formats 1 to 3 still reads; the release before refuses format 4 by name (its slot check
  kept in a test).
- Kani: `manifest_decode_never_panics` extended to the slot's size.
- Acceptance: a node with small segments passes 1,336 of them, is killed while it grows, and restarts
  with everything; `formats.feature` and `upgrade.feature` cover the refusal and a rollback.

## 3. The append path

### The limit

(As it was before options 1 and 2 below, which are built.)

A client's append takes, in turn, the compaction lock, the dedup lock, and inside that the store's
lock (`reserve_fenced`), the compaction lock again and the queueing of the write. With write caching
the queueing is the write itself, so the dedup lock is held over a system call. After the write the
store's lock is taken again. `dedup_window_ms` is unset by default, so most nodes take the dedup lock
for nothing. (`logs_full`, before all this, takes the store's lock once more.)

No measurement says at what rate this stops one node. The only public throughput figures
(`results/kafka.md`, 98,000 to 109,000 records/s from one producer through the Kafka listener) are
bounded by that client's serial flushes, not by a lock.

The store's lock is the harder one. Some of its state is of the whole node: `contiguous`, the LSN up
to which the log has no gap, which cursor reads and repair go by; `order`, the batches in RAM by LSN;
and the checkpoint. Longer work already leaves the lock: index runs are read without it, batches
leave RAM 4,096 at a time, caught-up feeds are served from a ring. The longest hold in a retention
pass was measured at 20 to 40 ms.

### Options

1. **No dedup lock when dedup is off.** Then two batches of one writer log may be queued in another
   order than they were reserved. The store already takes that, as replicas receive them so.
2. **Compaction by name.** Only streams the config names can be compacted, and the set is fixed at
the start. Answer from that set, not from the map of values behind its lock.
3. **Dedup in stripes by stream.** Ids are claimed in log order *per stream*, so a lock per stripe
   keeps the rule. The cap over all streams (`dedup_max_total_entries`) becomes one atomic total, and
   a squeeze takes the stripes one at a time.
4. **A sharded `Inner`.** Every whole-node item above would need a protocol across shards: a large,
   risky change whose best case is still one log and one fsync.

**Recommendation: 1 and 2 now, 3 after them, and not 4.** Section 4 splits the store by splitting the
log, which leaves each store as it is.

Separately, count the time spent waiting for these locks (`leader0_lock_wait_seconds{lock}`). It is a
few lines, and the number that later decides section 4.

1, 2 and the metric are built, with the longest hold of each lock by who held it
(`leader0_lock_hold_max_seconds{lock,caller}`), which [500k-streams.md](500k-streams.md) needs.

### Invariants and verification

- *Batch identity* and the claim order: `finish_local` fences the node when a batch that claimed ids
  fails to be stored. That stays.
- No format or protocol changes, so a rollback needs nothing.
- `wal::model_shuttle` and a shuttle test of `begin_local` with two threads on one stream and on
  two (`node::model_shuttle`, built). For option 3, against `dedup::model` too: the config with the stripe chosen by writer instead of stream must
  fail: two producers' copies of one event would then both be stored.
- No scenario can see it but by the metrics (`metrics.feature`). `dedup.feature` and `storage.feature` would notice a wrong answer.

## 4. Several disks and many cores

### The limit

One log means one directory and one fsync at a time. With the default, an fsync before each
acknowledgement, a group is at most 16 MiB, so a node writes `16 MiB / (encode + CRC + write +
fsync)`: *estimate* 1 to 2 GB/s on a fast NVMe disk. Replication, copies and the network lower it. On
a machine with 8 to 16 such disks the rest of them is idle.

### Options

| Option | For | Against |
|---|---|---|
| **A. A node per disk**, all with the machine as their failure domain | Placement and acks work as built: a stream has one node per domain, and an ack counts domains. A failed disk costs one node | More nodes, of at most 128: 10 machines of 12 disks are 120. A lost machine is many nodes gone at once (below). Each node keeps every reader position until section 5 is built. RAM budgets are set by hand |
| B. RAID 0 or LVM under one node | No code | One fsync at a time still. A failed disk loses the node |
| **C. Shards in one process**: a log, WAL thread, store and dedup index each, a stream in one of them | One node in the list, shared caches and links | A large change, and a new peer protocol |
| D. One log striped over disks | Bandwidth | Recovery must rebuild one order from many files, and one LSN order still serialises |

**Recommendation: A now, with a runbook and a scenario. C only if the lock and fsync times of real
nodes, or the limit of 128, call for it.**

A needs:

- **A lost machine to be replaceable.** Today `replacement` acts only when exactly one node is gone
  (`crates/cluster/src/node.rs:275`), and `place` refuses a new list while more than one node has not
  answered or settled (`crates/cluster/src/cli.rs:297`). Twelve nodes gone with one machine are past
  both, so only `--force` would take them out, and that gives up the check. The rule becomes one
  *domain* at a time: any number of nodes of one failure domain may be gone, since a stream has one
  of them at most. The labels are those of the list the nodes have settled under, never the new
  file's, and a node counts as settled when all it waits for is in the lost domain. It is a protocol
  change: `Replace` and `OwnedLists` get the rule and a config of two domains gone, which must fail,
  before the code. It follows #143, #137, #148 and scale-out's section 8, which has no pull request
  yet and allows one node in each placement group at a time; the two rules join as one lost domain,
  or one node in each group.
- **`init` for disks**: a config for each, with the machine as `domain`, its own ports, and the
  memory budgets divided among them.
- **Scale-out's sections 2, 4, 7 and 8**, which more nodes make matter sooner. With #143, nodes of
  one machine should be in *different* groups where there is room. A group already refuses to put
  two copies in one domain. With paths as domains (section 7), the machine is the last part.

### Design of C, if it is needed

- `shards` is fixed when the data directory is made. A stream is in shard `xxh3(name) % shards`, with
  its own seed. Changing the number means replacing the node empty.
- A shard is today's `Log`, `Wal`, `Store` and dedup index, unchanged, in `<data_dir>/shard-<i>/`, on
  the disk its config names. Each has its own `streams.redb`, which also ends the single write
  transaction; the adopted list of nodes stays in shard 0.
- `contiguous`, LSNs, checkpoints and boots are a shard's. Repair follows (peer, shard), so
  `Control::Inventory` names the shard and its answer says how many there are. That is a new peer
  protocol. A node of the release before is not told of shards, so the setting is refused until every
  peer speaks it.
- A delete's record is in one shard and applies to a stream in another. It must be durable, then
  applied, then acknowledged, and a restart must apply it again before any shard serves.
- An fsync error in one shard fences the whole node, as now.

*Verification:* a model, `Shards`, with a delete across two of them, a crash of the process between
any two steps, and a peer following each. Rules `floors_before_serving`, `one_fatal` and
`follow_by_shard`, each with a config that fails. Acceptance: a node with two shards killed at each
step of a delete; one shard's disk failing stops the node.

*Migration:* none in place. A sharded node starts empty and is filled by repair, as a replaced one.
That is also the way back.

## 5. Reader positions

### The limit

A commit of a reader's position is a record of `__positions`, which every node stores and keeps in
RAM. For 100,000 commits a second at about 200 B (*estimate*), each node takes 20 MB/s of records,
whatever streams it holds, and one entry in RAM for each group and stream. A cluster has at most 128
nodes, so the case of 1,000 does not arise, but the cost per node does not fall as nodes are added.

`__floors` is different. Deletes are rare, and a node that takes a stream later must already know
what was deleted. ARCHITECTURE.md records that as a decision, and it stays.

### Options

1. **On the stream's own nodes.** The natural place, but a node's commits are one writer log over
   many streams, so a peer would need a filtered copy of it, or each stream a log for positions.
2. **In a fixed number of streams**, `__positions/<k>`, each placed by its own name as any stream
is. A commit goes to `k = hash(stream)`. Hand-off and repair work as they are. Compaction, expiry,
quotas and metrics look for the exact name `__positions` today and must take the new ones. There are
256, a constant: another number is another placement scheme.

**Recommendation: 2, after #143.** At three copies and 128 nodes each node then takes about 2% of the
commits (3 of 128), not all of them. `k` is not tied to the stream's placement group. Tied, a commit
would stay among nodes that already work together, but every change of the groups would move
positions between streams, with a migration each time.

- *Any node still answers.* A client asks all but one of the nodes it was given and keeps the newest
  answer (`Client::position`, `clients/rust/src/lib.rs`), and a node that holds nothing answers "no
  position", which starts a group afresh. So a node that does not hold `k` must not answer from its
  own copy. It asks as many of `k`'s nodes as meet every commit, each for *its own copy only*, so no
  request is passed on twice. It answers the newest, and an error when too few reply. Released
  clients work unchanged. A commit is passed on to one of `k`'s nodes.
- *Mixed versions:* the list of nodes says where positions are, as it says everything about
  placement. That is a new placement scheme, taken after #143's scheme 3, which older nodes refuse.
  Until a list of it is given, nothing changes.
- *Migration:* while the list settles, a read asks both places and joins them by the `Resume` rule
  (the highest generation, then the furthest). The old place is on every node, so its quorum is all of
  them but one. Commits go to the new place. A group that commits nothing meanwhile is only in the old
  one, so the nodes also copy every old position, joined, to its `k`, durably on as many of its nodes
  as a commit. Only then does the old stream go.
- *Rollback:* a list of the older scheme, with the same read, copy and drop the other way.
- *Quotas:* `position_groups_max` is of a tenant across its streams, so no one `k` can count it. A
  commit that starts a new group asks one node of each `k` first. Such commits are rare.
- *Lag:* `leader0_group_lag_events` compares positions with the stream's end on the same node. A node
  of `k` often does not hold the stream, and would report no lag. So a stream's first node asks for
  its positions and reports the lag.
- *Verification:* `Resume` gains the two places, a list change, and a client that asks nodes without
  `k`. Rules `reads_both`, `asks_holders` and `copied_before_drop`, each off, must fail `NeverBack`.
  Acceptance: a group commits through a list change with a node down, and another commits nothing;
  both resume where they were. The same with the client of the release before (`upgrade.feature`). A
  stuck reader shows its lag.

## 6. Lists of streams

`Control::Streams` asks each peer in turn, so a silent one costs its whole timeout, and it refuses
the answer once as many nodes are silent as an acknowledged batch has copies.

- **Ask up to 8 at once**, as #136 does for repair.
- **Count silent failure domains, not nodes.** A batch acknowledged on two nodes is in two domains,
  so any number of silent nodes in one of them hides nothing. This matters more with a node per disk.
- **With placement groups, count by group.** A stream's nodes are in one group, so one silent domain
  in each of several groups hides nothing either.
- **The fewest copies configured** still says how many silent domains are too many, as now.

No format changes. The rule for when a list is complete is rewritten, so its property comes first:
over every placement of up to 7 nodes, a list of streams is answered only if silent nodes alone
could not hold a stream it left out. It covers changes of the cluster's list, where counting by
group too early must fail it. Acceptance: two nodes of one domain are down and the list is whole;
two domains are down and it is refused.

## 7. The wire

- **JSON batches go with protocols 9 and 10.** Once `OLDEST_PEER_PROTOCOL` is 11, remove
  `Control::Own`'s `batch` and raise `FORK_BATCH_BYTES` from 256 KiB to 4 MiB. Until then a
  coordinator needs both paths. *Verification:* the existing `owner_rpc` model and codec properties,
  and a scenario of a fork larger than the old bound.
- **Control events.** A reader recognises a checkpoint, hand-off or fork by its JSON payload, so a
  client can write one that looks real. The nodes do not rely on it: an owner says which event is the
  checkpoint (`Control::Own`'s `ckpt`), and a hand-off is advice that fences nothing. A node parses
  one event when it looks for the latest checkpoint or hand-off, not each event it stores. The fix
  is a flag in the batch. Add it at the next change of the batch format, not as a format change of
  its own: `PCB4` reads nothing before it, and another would cost every operator the same. The event's
  key cannot carry it, since readers take a key as a dedup id.
- **Large events.** A reader holds one whole event per writer log, up to 256 MiB. The Rust SDK can
  already hand over its parts as they arrive (`Consumer::set_parts`). Document that as the way to
  read large events. Past that, keep the payload in the object store and an event that names it.

## Order

Safety first, then capacity, then speed.

| PR | What | Lines (*estimate*) | Needs | Kind |
|---|---|---:|---|---|
| 1 | `test(models)`: `Emptiest` again, with bytes and repair over a hole; `RetainShare` | 900 | | safety |
| 2 | `feat(node)`: shares copied first; `reserve_bytes`, `retention_strict` | 900 | 1 | safety |
| 3 | `feat(node)`: storage's middle drop again; the store reads a dropped segment as gone wherever it was | 700 | 1 | safety |
| 4 | `feat(node)`: drop the emptiest segment, copies in segments of their own; the release before refuses such a log | 1,000 | 3; the restart window fix (in progress) | safety |
| 5 | `feat(storage)`: read manifest format 4; warn and close the write gate near the bound | 700 | | capacity |
| 6 | `feat(storage)`: start manifest format 4 when a log needs it | 600 | 5 (same release) | capacity |
| 7 | `perf(node)`: no dedup lock with dedup off, compaction by name, lock wait metrics | 300 | | speed |
| 8 | `perf(node)`: dedup in stripes | 500 | 7, #123 | speed |
| 9 | `feat(cluster)`: lists of streams asked at once, silent domains counted | 500 | #148 | speed |
| 10 | `feat(cluster)`: replace the nodes of one lost domain, model first | 1,000 | #137, #143, #148, scale-out's section 8 | capacity |
| 11 | `feat(cluster)`: a node per disk: `init`, runbook, a scenario that kills a machine | 500 | 10 | capacity |
| 12 | `refactor(wire)`: no JSON batches | 300 | protocols 9 and 10 dropped | speed |
| 13 | `test(models)`: positions in two places over a list change | 500 | #127 | speed |
| 14 | `feat(cluster)`: positions in placed streams | 2,000 | 13, #143 | speed |
| 15 | `docs`: reading large events by their parts | 50 | | docs |

PRs 1, 5, 7 and 15 need nothing and can be done at once. 2 and 3 are independent of each other after
1. Shards (section 4, C) are about 5,000 lines in at least six PRs, and are not scheduled.

**Mandatory for safety:** 1 to 4, and placement groups, which are scale-out's. The rest is capacity
and speed.

Why groups are a safety matter: a cluster of 96 nodes in three zones has 32,768 sets of three nodes,
one from each zone. With many streams each set holds some, so losing any such three at once loses
data: about 1 stream in 32,768 (1 in N³/6 when domains do not restrict the choice). With eight groups
of 12 only 512 sets hold any stream, so 1 such loss in 64 loses something, and then 1 stream in 512.
Groups make a loss rarer and larger; the expected amount is the same.

### With the open scale-out pull requests

| Open | Here |
|---|---|
| #127, #143 (groups) | 10 and 14 wait for them; 9 counts by group once they land |
| #136 (parallel repair) | 4 changes what a peer's log looks like, holes included; its model test should run over #136's follow |
| #155 (nodes cached) | nothing here; it settles the cost of `nodes_of` |
| #128 (hand-off, rebuild models) | nothing here; hand-off is scale-out's sections 9 and 10 |
| #147 (one checkpoint at a time) | should land before 3 and 4, which add to what a checkpoint must carry |
| #137, #148, #161 (what a node answers while a list changes, and how clients count nodes) | 9, 10 and 14 rest on them |
| #139 (a prefix's writes suspended) | takes snapshot format 9; nothing here takes one |
| #123 (fewer dedup ids held) | touches the code 8 stripes; land it first |
| #131, #134 (voters, the list through the log) | independent |

## Not worth building now

- **`io_uring`.** It helps with many requests in flight. The WAL has one group in flight per log and
  its time is the fsync. It could help cold reads; no measurement says those are slow, and they run
  on blocking threads. Look again if section 4's C is built.
- **`O_DIRECT`.** The node reads the active segment back past the page cache where that matters
  (`read_from_disk`). Everywhere else the page cache is the cache of cold reads, and would have to be
  replaced.
- **`sendfile` and `splice`.** A read checks each record's CRC, generation and LSN before it serves
  it (`read_payload_many`). The kernel would send bytes nobody checked, against *records are
  self-validating*. TLS and the framing of answers rule it out for most connections too, and recent
  batches are served from RAM.
- **Splitting `streams.redb`.** Formats 10 to 12 brought files together on purpose: one file to back
  up, to fence with and to refuse by version. An owned stream's writes are already committed in
  groups (#70). A checkpoint can delay such a group, so PR 7 counts that wait as well. If it
  matters, shards split the file with no new atomicity rule.
- **A sharded `Inner`, and a file per stream.** Sections 3 and 1.
- **A control-plane state in parts.** 12 MiB holds at least 25,000 tenants. It holds tenants, keys
  and the list of nodes, and nothing per stream. New control-plane messages also cost a rollout
  without a control plane, so do this when a cluster nears the bound.
- **Binary control requests.** The heads are small and rare beside the batches, which are binary, and
  JSON lets an older node ignore a new field. Repair's inventory, which was large, is binary.
- **`__floors` on fewer nodes.** Section 5.

## Risks

- **A middle drop is a new state for everything that reads the log**: repair, the archive, exports,
  backup and compaction. PR 3 has to look for each comparison with `first_lsn`, each step by LSN and
  each "LSNs are dense", not only the places named here. One is known: the dedup index's rebuild at
  start (`crates/node/src/node/start.rs`) steps by 64Ki LSNs, while `Reader::entries(from, limit)`
  returns the next `limit` entries, so past a hole its chunks would overlap and record batches twice.
  PR 3 fixes it.
- **More, smaller segments.** PR 4 may land before PR 6. Near 1,000 segments the node makes no extra
  seals, so it drops the oldest first again, within the copy credit as now.
- **More seals can wait for each other.** A roll and a drop each wait for the last segment's index to
  be written. A copying pass seals twice and then drops, so the WAL thread may wait where it does
  not today. The perf gate should cover a pass under load before PR 4 lands.
- **Shares can be configured past what can be reserved**, and a prefix class's sum is known only
  while it runs. Then they shrink, and only the metric says by how much.
- **A stream kept by time alone gets less of the copy credit** once others have shares (section 1,
  B).
- **A node per disk shares one machine's memory and network** with no arbiter between processes.

## Decisions

The owner's answers, 2026-12-23:

1. **Shares that exceed what can be reserved are scaled down**, and the start says so;
   `retention_strict` (off by default) refuses instead.
2. **A node per disk is acceptable to operate.** Section 4's C stays designed and unscheduled.
3. **One release each** for middle drops (PRs 3 and 4) and for manifest format 4 (PRs 5 and 6), not
   two. A log that has dropped from the middle, or has format 4, cannot be rolled back: the release
   before refuses it by name and writes nothing, so old data is refused loudly, never misread
   (AGENTS.md: *formats are versioned*). The runbook says how to go back: a backup or a fresh node.
4. **The target is set by measurement:** PR 7's lock wait metrics decide what is split next.
