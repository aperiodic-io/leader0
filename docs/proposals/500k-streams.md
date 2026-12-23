# Proposal: 500,000 streams on one node

Status: proposed, 2026-12-23. Nothing here is built. Lines are of `95ba370`. Every number is
measured, with its command [below](#how-it-was-measured), unless marked *code* (read, not run) or
*estimate*.

[node-scale-up.md](node-scale-up.md) is about a node with more cores and disks,
[scale-out.md](scale-out.md) about a cluster with more nodes. This is about a node with more
streams. Most of the work is new; where one of those plans already has a step, this one says when
500,000 streams need it and adds nothing.

Words used below: a stream is **hot** when its index entries are in RAM and **dormant** when only
its summary in `streams.redb` is left. The **budget** is `hot_streams_bytes`, 256 MiB unless set,
which holds 174,762 streams of one writer log. The **store lock** is `Store::inner`, the one mutex
every append and read takes.

## Summary

1. **A node holds 500,000 streams today**, in 515 MiB, restarts in 4 s, takes 5,000 appends/s and
   loses nothing. It does not hold its *latency*: an append's p99 goes from 5 ms at 100,000 streams
   to 59 on one node, 221 with a reader's position on each stream, and 700 on three nodes.
2. **The time is spent waiting for two locks, not working**: the node uses 0.7 of a core. The
   streams stop fitting in the 256 MiB they are given at 174,762, and from there each 100 ms can
   bring an eviction and a checkpoint that walk all of those in RAM under the store lock. The
   positions are walked under a lock that every append takes too.
3. **First, what is small**: let a large machine give its streams 1 GiB (three nodes: 700 to 69 ms),
   take the positions' lock off the append path, and keep 16 batches ahead of a feed instead of 256
   (2.9 to 1.6 GiB with 50,000 feeds).
4. **Then the walks themselves**: a checkpoint, an eviction and a read of every stream that each let
   the lock go between slices, modelled first. That is what holds at the next size, and on a small
   machine.
5. **Then moving streams**: several at once, which scale-out plans already. A replaced node needs
   nothing.
6. **Guard it**: a perf-gate row with more streams than fit in RAM on each pull request, and 500,000
   each night.
7. **Dropped:** a sharded store lock, a smaller index entry, splitting `streams.redb`, a parallel
   rebuild. The reasons are [below](#not-worth-building-for-this).

## What "500,000 streams on a node" means

A release build of `leader0-node` on the reference machine, 4 vCPUs, 16 GiB of RAM and an SSD, that
holds 500,000 streams, does all of this at once, and keeps every invariant of AGENTS.md:

| | Defined as | Today | Target |
|---|---|---|---|
| Mix | 50,000 active streams, each written about every 10 s; 450,000 quiet ones; 1% of appends go to any stream, so quiet ones wake | | |
| Load | 5,000 appends/s of one 200 B event, durable, on an open loop | sustained | sustained |
| Readers | a live feed on each active stream, none on a quiet one; one reader group's position on each stream | | |
| Classes | every stream under a class of the config, as an operator with this many has them | | |
| Ack, one node | p50 / p99, from when the append was due | 4.2 / 59 ms; **6.2 / 221 ms with the positions** | 5 / 25 ms |
| Ack, three nodes, `copies` 3 | the same (all three on one such machine) | **41 / 700 ms** | 5 / 50 ms |
| Longest hold of the store lock | but for a restart | **216 ms; 0.7 s with a `status`** | 20 ms |
| RAM, no feeds | anonymous memory once loaded | 515 MiB | 1.2 GiB, every stream hot |
| RAM with 50,000 feeds | the same | 2,852 MiB | 2.5 GiB, the positions' 0.35 GiB included |
| Start, clean or after a kill | until it serves | 2.3 to 5.5 s | 10 s |
| Retention pass | its work, without the feeds | 0.1 to 0.3 s; 0.75 with the positions | 1 s |
| A replaced, empty node | until it holds its streams again | 137 s over loopback | 10 min |
| A node taken out of the list | until it holds nothing, repair running meanwhile | 31 s for 100,000 over loopback, repair stopped | 10 min |
| Archive or tier | a pass within its interval of 5 s, the hourly look with no long hold | about 1.2 s (*estimate*, from 46 µs a changed stream); the look holds the lock 0.7 s | 5 s; 20 ms |
| `/metrics` | series, and time to answer | 243, under 0.1 s; **0.8 to 1.6 s with the positions** | no series a stream, 0.1 s |
| File descriptors | | 19 to 25, and one a connection | |

**Why this mix.** A platform with this many streams has one per agent session, device or
conversation, and most of those are over or idle. One in ten active is on the busy side of that. The
rate is the least that makes 50,000 streams active, and well under what the disk takes: the point is
the cost of the *streams*. The three-node case has the machine to itself, so a node has a little
over a core; on three machines the CPU is less of a limit and the network more.

**Definitions not chosen**, with what they measured, so that the choice can be changed:

- *Every stream active*, 500,000 each written every 100 s: one node 3.4 / 74 ms, three nodes 35 /
  420 ms. The same costs dominate, and the same PRs take them away.
- *A feed on every stream.* About 24 GiB today, at 49 KB a feed. After PR 8 about 12 GiB
  (*estimate*): a different machine, not a different plan.
- *Quiet streams alone.* Already past this: MEMORY.md's suite runs 1,000,000 under 1 GiB.

## What was measured

### As it is

One node, default config, `segment_size` 256 MiB, 200 B events. *Active* is a tenth of the streams,
the rate a hundredth of them a second, for 30 s. Memory is anonymous memory.

| Streams | Written at | Memory | Ack p50 / p99, no feeds | with a feed on each active one | Memory with feeds | Clean restart | `streams.redb` |
|---:|---:|---:|---|---|---:|---:|---:|
| 50,000 | 72,000/s | 116 MiB | 3.8 / 6.0 ms | 4.0 / 6.0 ms | 374 MiB | 0.5 s | 8.5 MiB |
| 100,000 | 69,000/s | 210 MiB | 3.0 / 5.1 ms | 3.0 / 5.4 ms | 732 MiB | 0.9 s | 17 MiB |
| 250,000 | 53,000/s | 513 MiB | 3.6 / **72** ms | 3.4 / 72 ms | 1,605 MiB | 1.6 s | 68 MiB |
| 500,000 | 34,500/s | 515 MiB | 3.6 / **62** ms | 4.2 / 59 ms | 2,852 MiB | 4.0 s | 68 MiB |

Three nodes on the same machine, `target_copies` 3, a feed on each active stream:

| Streams | Written at | Ack p50 / p99 / p99.9 | Memory a node | Restart after `kill -9` |
|---:|---:|---|---:|---:|
| 50,000 | 32,000/s | 4.1 / 6.8 / 15 ms | 209 MiB | 0.7 s |
| 100,000 | 34,000/s | 3.4 / 9.8 / 27 ms | 405 MiB | 0.9 s |
| 250,000 | 23,000/s | **37 / 139** / 255 ms | 1,011 MiB | 1.8 s |
| 500,000 | 17,000/s | **41 / 700** / 871 ms | 1,464 to 1,654 MiB | 2.3 s |

**The step is the budget, not the number.** Nothing is wrong until the streams stop fitting in 256
MiB, at 174,762; then everything is. A node uses under one core throughout (0.7 at 500,000), so it
is not work that takes the time but waiting for a lock.

### With a change each

The same 500,000 streams and 5,000 appends/s, 30 s:

| Change | One node, no feeds | One node, 50,000 feeds | Three nodes |
|---|---|---|---|
| none | 3.6 / 62 ms, 515 MiB | 4.2 / 59 ms, 2,852 MiB | 41 / 700 ms, feeds |
| **`hot_streams_bytes` 1 GiB** (config alone) | 2.5 / **21** ms, 1,019 MiB | | **3.1 / 69** ms, 1,212 MiB, no feeds |
| evict to 7/8 of the budget, and a feed's ring of 16 batches instead of 256 | 2.5 / 41 ms | **2.6 / 25** ms, **1,605** MiB | **3.8** / 642 ms, 1,050 MiB, feeds |

The two lines changed for the last row are `LIVE_BROADCAST_CAP` (`crates/node/src/store.rs:396`) and
the budget `Node::relieve` passes to the store (`crates/node/src/node/read.rs:381`).

### What holds the store lock

A build that times each hold over 5 ms, three nodes, 500,000 streams, the 30 s mix without feeds (25
/ 306 ms). One node's; the others' are within a tenth:

| Under the lock | Times | In all | Longest |
|---|---:|---:|---:|
| `Store::relieve`'s eviction | 161 | 5.2 s | 75 ms |
| `begin_checkpoint` | 160 | 1.8 s | 195 ms (216 on another node) |
| Batches leaving RAM for a sealed segment (`absorb`, already in slices) | 64 | 0.5 s | 13 ms |
| Everything else | 7 | 0.1 s | 22 ms |

That is five of each a second, and a quarter of the run spent in long holds. One node alone does the
same: 170 evictions of 48 ms on average, 8.1 s of 31, and 164 checkpoints of at most 11 ms. The
write of the checkpoint itself, 25 to 60 ms and once 484, is off the lock, and no read of
`streams.redb` for a waking stream took 5 ms. While the streams were being loaded, the longest
eviction was 146 ms. With room for an eighth of the budget (the last row above) there are 24 of each
in a load and a mix together, but each eviction then has more to sweep, 225 ms at the longest: fewer
stalls and not shorter ones, which is why three nodes kept their p99.

### Other operations

| Operation | Measured | At 500,000 |
|---|---|---|
| `leader0-node status`, beside 2,000 appends/s | 500,000 streams | 0.64 to 0.76 s each, and **every append waits for it**: p99 656 ms, worst 809 |
| `leader0-node streams` of 100,000 names, beside the same load | 100 pages | 3.1 to 5.0 s; appends p50 29, p99 168 ms |
| One reader group's position on 100,000 streams, no class | 22,000 commits/s | a scrape then takes 1.4 s and **wakes all 100,000 streams** |
| The same on all 500,000, under a class | 28,000 commits/s, and 340 MiB more memory | with no commit under way, the mix goes from 3.6 / 62 to **6.2 / 221 ms**, a scrape takes 0.8 to 1.6 s, and `streams.redb` is 272 MiB instead of 68 |
| A replaced, empty node of three (`target_copies` 3) | 50,000 streams 9.8 s; 100,000 17.4 s; 250,000 63.7 s | **137 s** |
| A node of four taken out of the list (`target_copies` 2) | the 25,000 streams it held 6.3 s; 50,000 13.1 s; 100,000 31.0 s | about 155 s (*estimate*, 3,200 a second) |
| Owned streams, each claimed and written once, three nodes | 22,000 streams: a claim 12.4 / 32 ms, the first ack 3.1 / 9.6 ms | 22,000 leave **`streams.redb` at 1.1 to 2.1 GiB**, and take about 4 to 5 KB of RAM each |
| The archive, a new batch on every stream (`quiet_streams`, with a test's packs of 32 KiB) | 50,000 streams 2.3 to 2.7 s a pass; 200,000 9.2 s; a pass with nothing new puts nothing | not run: the test's small segments overfill the manifest. A node's own pass has the streams of 5 s: 25,000 here |
| Idle | | 0.03 of a core a node; a repair pass under 30 ms |

A replaced node and one taken out of the list were measured over loopback. The hand-off asks its
peers one stream and one peer after another, so over a network it takes at least three round trips a
stream (*code*): at 0.5 ms each, 500,000 streams are 12 minutes at best, and repair waits for all of
it, since both hold `repair_lock`.

## What grows with the streams

**Measured** first, by what they cost at 500,000; then what was only read. The lines are where the
walk is.

| # | Cost | Grows with | Where | PR |
|---|---|---|---|---|
| | **Under the store lock, on a node at work** | | | |
| 1 | The checkpoint walks every hot stream and encodes each one changed, in one hold: up to 216 ms | hot + changed streams | `Store::begin_checkpoint`, `crates/node/src/store/checkpoint.rs:12` | 4 |
| 2 | An eviction sums, sorts and sweeps every hot stream, in one hold: 32 to 48 ms on average, up to 146. It stops exactly at the budget, so the next stream to wake starts another: five a second measured, ten at most | hot streams, each pass | `Inner::evict`, `store/inner.rs:1446`; `Node::relieve`, `node/read.rs:381` | 5 |
| 3 | Status, and each other caller of `frontiers(None)`, decodes every dormant summary in one hold: 0.7 s | all streams | `store/frontier.rs:283`. Callers: `node/status.rs:14`, `cluster/src/node.rs:2230` (owned copies), `:2948` (hand-off), the archive's and the tier's hourly look, the export | 6 |
| 4 | A page of a list of streams filters every hot stream | hot streams, a page of 1,000 names | `store/retention.rs:292` | 7 |
| | **Memory** | | | |
| 5 | A live feed: 49 KB, about 25 of them a ring of 256 slots, reserved whole | feeds | `LIVE_BROADCAST_CAP`, `store.rs:396` | 8 |
| 6 | A hot stream: 1.9 KB; a dormant one: none measurable | hot streams, to the budget | MEMORY.md, first row | 3 |
| | **Metrics and positions** | | | |
| 7 | Every append takes the compaction lock, which 8 and 9 hold while they walk every position | positions | `node/append.rs:30` | 2 |
| 8 | Every retention pass encodes all positions into one value and writes it, changed or not | positions | `write_snapshots`, `node/read.rs:176` | 11 |
| 9 | A scrape copies every position; on a stream no class covers it also wakes the stream, for two series of its own | positions | `node/metrics.rs:210` | 10 |
| | **Moving streams** | | | |
| 10 | A hand-off is one stream at a time, one peer at a time, and stops repair | streams that move | `hand_off_stream`, `cluster/src/node.rs:3176` | 12 |
| 11 | A replaced node follows one log a request | streams | `follow_peers`; scale-out's section 10 | none |
| | **From the code** | | | |
| 12 | A feed of several streams filters every hot log for each stream it follows | hot × followed | `live_start`, `store/read.rs:755` | 9 |
| 13 | A feed's read scans every stream's owner entry for its own | streams with an owner's commit | `owner_logs`, `node/feed.rs:238` | 9 |
| 14 | Retention walks every hot stream once for each segment it drops | segments × hot | `Inner::drop_segment`, `store/inner.rs:1164` | 13 |
| 15 | A stream whose batches are gone keeps its row in `streams.redb` for good | streams ever written | `STREAMS`, `RETIRED`, `summary.rs` | 14 |
| 16 | Maps by stream that only grow: owners' fences and marks, what the archive last put of each log (about 100 B each) | streams since the start | `node/src/node.rs:631`, `cluster/src/archive.rs:248` | 14 |
| 17 | Past 4,096 owners a node forgets every idle one, and their clients claim again | owned streams | `MOST`, `cluster/src/owner.rs:606` | none |
| | **Owned streams, measured apart** | | | |
| 18 | The first wake after a checkpoint opens a read of `streams.redb` that stays open until the next, up to 10 s; no page freed meanwhile is used again, so each owned write grows the file | owned writes between checkpoints | `Db::stream`, `node/src/summary.rs:973` | 15 |
| 19 | An owned stream's copy and marks stay in RAM when the stream leaves it (part of 16) | owned streams since the start | `held`, `committed`, `node/src/node.rs:631` | 16 |

**What does not grow**, checked because it could: file descriptors (two a segment); an idle repair
pass; metric series under a class; a frame of repair's inventory; the control plane's state
(`MAX_STATE_BYTES`, 12 MiB: tenants, keys and the list, nothing a stream), except that with `audit`
on, a tenant's delete of a stream is a command; the write gate; and dedup, whose window did not
change the ack at 500,000.

**Bounds an operator meets first**: `max_conns` (16,384) and 1,024 feeds a connection. A client a
stream does not fit; an SDK or a gateway that shares connections does.

## The plan

Sizes are lines written, tests included: S under 300, M to 1,000, L more (*estimates*). Each PR
brings its measurement, before and after, from the driver of PR 1.

| PR | Title | Size | After | Costs |
|---|---|---|---|---|
| 1 | `test(bench): drive many streams on a node` | M | | |
| 2 | node-scale-up's PR 7: no dedup or compaction lock on an append that needs neither, and the locks' waits, with their longest hold by caller | S | | 7 |
| 3 | `feat(node): give the streams in RAM a part of a large memory limit` | S | 1 | 6 |
| 4 | `perf(node): take a checkpoint without holding the store` | L | 1, 2 | 1 |
| 5 | `perf(node): evict a slice at a time, to below the budget` | M | 4 | 2 |
| 6 | `perf(node): walk every stream a slice at a time` | M | 1, #148, #175, #181 | 3 |
| 7 | `perf(node): page a list of streams by the index` | S | 6, #150, #169 | 4 |
| 8 | `perf(node): keep fewer batches ahead of a live feed` | S | 1 | 5 |
| 9 | `perf(node): start a feed from its own streams' logs` | S | #139 | 12, 13 |
| 10 | `fix(node): count readers' lag without a walk or a wake` | M | | 9 |
| 11 | `perf(node): write only the positions that changed` | M | 2, the cleanup | 8 |
| 12 | `perf(cluster): hand off several streams at once` (scale-out's section 9) | L | the cleanup, #143, #148, #175, #179, #180, #181 | 10 |
| 13 | `perf(node): drop a pass's segments in one sweep` | M | node-scale-up's PRs 3 and 4, #168 | 14 |
| 14 | `feat(node): forget a stream that holds nothing` | M | 6 | 15, 16 |
| 15 | `fix(node): let the streams database use its freed pages again` | S | | 18 |
| 16 | `perf(node): let an owned stream's state leave RAM with it` | M | #179, #180 | 19 |

PRs 1, 2, 10 and 15 need nothing. **2 to 6, 8, 10 and 11 are what meets the definition's ack and
memory, 12 its hand-off**; 7, 9, 13 and 14 keep other requests and passes from spoiling it, and 15
and 16 are for owned streams.

### What each one does

**1. The driver, and what guards the number.** The load of this document as a target of
`leader0-bench` (`streams`: load, mix, positions), and three uses of it:
- *A perf-gate row on every pull request:* 40,000 streams under a budget of 16 MiB (10,000 hot),
  2,000 appends/s with 1% to dormant streams, its ack p99 against the merge base. It takes seconds,
  and evicts, wakes and checkpoints as 500,000 do. A row with every stream in RAM would have seen
  none of what is above.
- *The scenario `500,000 streams`*, `@stress`, in `memory.feature`: load, the mix, a `kill -9` and a
  restart under 2 GiB, then every stream's end read back.
- *`scale.yml`*, each night and by hand: that scenario, and the table of the definition for one node
  and three, which fails past its targets with a margin for the runner. It is new: MEMORY.md and
  `spec/README.md` speak of a `nightly.yml` that this repository does not have, so nothing runs its
  `@stress` scenarios today. This PR corrects them.

**2. The append path's locks.** node-scale-up's PR 7 as written there: whether a stream is compacted
is answered from the config's names, so an append no longer waits for a walk of the positions. That
plan had no measurement to rank it by; with a position on each stream it is the difference between
62 and 221 ms, so it goes first. It also counts what is waited for. Add a gauge of the longest hold
since the last scrape, by caller: it is the target in the definition, and what the nightly run
asserts for each PR below.

**3. The budget.** Under a memory limit, `hot_streams_bytes` unset becomes a sixteenth of it, never
less than today's 256 MiB nor more than 1 GiB; without a limit it stays 256 MiB, and the docs say
what to set. At 16 GiB that is 1 GiB, which holds 500,000 streams. No scenario of the memory suite
changes, their limits being under 4 GiB. The memory plan's other budgets only shrink from their
default, because a bigger tail cache cost CPU; the perf gate says whether this one does. *Covered
by* `props_config`; *proof:* the row above, three nodes 700 to 69 ms. It is the cheapest large gain
and hides costs 1 and 2 rather than removing them, so 4 and 5 follow for the million-stream node and
the small one.

**4. The checkpoint.** What is on disk stays as it is: one transaction, every summary as of one
moment. Only the taking changes:
1. Under the lock: note the header and take the *list* of changed streams, which is kept as they
   change instead of found by a walk.
2. Encode them 256 at a time, letting the lock go between.
3. Whoever changes a stream still on the list encodes it first, as it was.

Eviction is already refused while a checkpoint is in flight. *Model first:* `Dormant`
(`crates/models/src/store.rs`) gains `Encode` a stream at a time and a write between, under
`before_change`; with that rule off, a summary newer than its header must break what a restart
finds. *Property test:* a checkpoint taken in slices with writes, trims and deletes between equals
one taken in one hold. *Scenario:* `dormant.feature`, killed during a checkpoint under load.
*Proof:* cost 1 to under 20 ms.

**5. Eviction.** A hand goes round the hot streams a slice of 1,024 at a time, and a stream not used
since it last passed leaves: least recent use, near enough. What they cost is a running total. It
goes on until an eighth of the budget is free. *Covered by* the `Dormant` model as it is, where any
clean idle stream may leave at any step, and a property test against a reference: the budget holds,
no stream with a batch in RAM leaves, and the total equals the sum. *Proof:* cost 2 to under 20 ms.

**6. The walk.** `frontiers(None)` becomes an iterator: under each hold, up to 1,024 names from the
ordered index (`Inner::ix`) and the same range of summaries. Each stream is read in one hold, so one
that wakes or leaves meanwhile is seen once; the walk is no longer one moment for the whole node.
Status needs none beyond its first page: its totals are counters. The callers in the cluster are
checked one by one, since a hand-off's first look must not miss a stream written meanwhile. *Model
first:* the walk in `Dormant`, with a rule `both_in_one_hold` (RAM and summaries of a slice), and
`WalkSees`: a stream held throughout is in the walk. *Scenario:* `list.feature`'s Status under load.
*Proof:* cost 3, 0.7 s to under 20 ms a hold.

**7. Lists.** The page of names from the same slice: cost is the page, not the node. node-scale-up's
PR 9 asks the nodes at once and is independent. *Covered by* `store/model_list.rs`. *Proof:* 100,000
names in under 1 s, with no effect on the ack.

**8. The ring.** 16 slots instead of 256. A feed that falls behind reads from the log, as now; one
stream with a high rate and a slow reader does so sooner, which is what the perf gate's follow rows
measure. If they move, the ring starts at 16 and is replaced by a longer one at the first lag.
*Covered by* `livefeed.rs`, whose ring is shorter still, and `model_live_feed`. *Proof:* 49 to about
22 KB a feed.

**9. Feeds.** `live_start` asks the stream's own logs, as `frontiers(Some)` does; `owner_logs` asks
the map for its key. Neither changes an answer. *Covered by* `model_live_feed`; a test counts the
logs visited.

**10. The scrape.** Lag and counts by class are kept as positions are committed and expire, and as
batches land, as the comment there foresees; a scrape reads them. A stream out of RAM is counted,
not woken, whether a class covers it or not. Positions outside a class are named up to 1,000 series,
and past that counted together, as ARCHITECTURE.md will say. *Property test:* the counts equal a
walk's after any commits, expiries and deletes. *Scenario:* `metrics.feature`, 1,001 streams with a
position and no class: dormant ones stay dormant across a scrape. *Proof:* 1.6 s to under 0.1.

**11. Positions.** A row a key in `streams.redb`, written for the keys that changed since the last
pass, in place of one value with all of them, about 35 MB (*estimate*). "Only if anything changed"
is not enough: under this load something always has. It is the one stored format here: the
database's version goes from 12 to 13, and one of 12 is refused by name, as the owner's rule before
v1.0 has it. No open pull request takes that number. Every node keeps all positions, as now;
node-scale-up's PRs 13 and 14 place them, and nothing at 500,000 needs that sooner. *Model first:* a
small one of its own, as none covers it: rows, the drop of a segment with old positions, and a crash
between; dropped before its rows are durable, a position must be lost. *Covered by* a property test
of a restart at each step of a pass, against the map. *Proof:* a pass with nothing committed writes
no byte.

**12. The hand-off.** Several streams at once within a budget of bytes a second, `Lacks` naming
several logs, and repair running meanwhile. `Rebalance` (`crates/models/src/rebalance.rs`) already
models it with its rules. It changes the peer protocol, so it takes the next version after the
cleanup. *Scenario:* `moves.feature`, a node taken out under load with a peer killed. *Proof:*
200,000 streams with 1 ms of delay between the nodes; the target is 500,000 in 10 minutes.

**13. The sweep.** Retention's pass notes all the segments it drops, then visits each hot stream
once. node-scale-up's PRs 3 and 4 rewrite what a dropped segment means, so this waits for them, or
is folded into the second if it is still open.

**14. Forgetting.** A stream with no batch, no reader's position, no floor and no owner loses its
rows at a checkpoint, and with them its entries in the maps of cost 16. *Model first:* `Retire`: a
late retry of a forgotten stream's batch must still be refused or stored once, which says how long a
row stays.

**15. The database's pages.** `Db::stream` closes its read when it has read. *Proof*, measured with
that one line changed: 22,000 owned streams leave the file at 7 to 11 MiB instead of 1,088 to 2,176,
take 140 to 149 MiB of RAM instead of 236 to 258, and a claim takes 9.2 ms instead of 12.4. *First
test:* owned writes with a stream woken before them leave the file within a bound. A wake then opens
a read each time, of the 10 µs it takes now; PR 1's row says what that adds.

**16. Owned streams.** Their copy is in the database already; what stays in RAM is read back when
the stream wakes. The definition above is of streams that clients write; owned ones, which the agent
features use, are held to the same RAM after this, and their rate is a claim's three round trips,
not the number held. *Model first:* the owned replica's model with an eviction and a reload between
any two steps: a fence read back is the fence stored.

## With everything in flight

| Open work | Here |
|---|---|
| The compatibility cleanup (one peer protocol, old formats refused by name) | before 12, the only step that changes the wire, and before 11, the only one that changes a stored format |
| **The formats already assigned**: stored placement 6 to 8, control snapshot 9 and 10 | none taken here, and none of 11 on asked for. 11 takes version 13 of `streams.redb`, a number of its own; 4 to 6 change how the database is written, not what |
| one-node-binary's move 2 (the adapters' workspace) | independent. PR 1's driver uses only the client, and stays in `crates/bench` |
| its move 1, PR 12 (extents in every node) | touches `node.rs`, append and start, not the store. Do 4 and 5 before it or after, not during. Extents streams are hot and dormant like others, and its scenarios should run over 5 |
| node-scale-up 1 to 4 (shares, middle drops) | before 13. 4 and 5 here can go first: they share `checkpoint.rs` with none of it but the list of segments |
| node-scale-up 7 | **is** PR 2 here, extended, and moves to the front of that plan's speed work; 8 (dedup stripes) independent |
| node-scale-up 9 (lists asked at once) | independent of 7: one is the node's page, the other who is asked |
| node-scale-up 13 and 14 (positions placed) | after 11, and not needed for 500,000 |
| scale-out 3, #155 | independent |
| scale-out 7, #143 (groups) | before 12, which must pace moves between groups too |
| scale-out 9 (moving under a budget) | **is** 12 |
| scale-out 10 (rebuild from all peers) | not needed here: 500,000 streams took 137 s from two peers over loopback, one request a log. Do it for clusters whose nodes are a millisecond or more apart |
| Splitting a service into several clusters | bounds the nodes and tenants of a cluster, not the streams of a node. This plan sets how many streams one such cluster may be given |
| #148, #175, #181 (lists of nodes, settling) | before 6 and 12: all change `node.rs` where a node settles and hands off |
| #179, #180 | before 12, which hands owned streams off several at a time, and 16 |
| #169 | before 7: both rewrite a node's page of names |
| #150 | before 7; it adds to `store/retention.rs` and `checkpoint.rs`, so 4 is rebased on it if it lands second |
| #168 | before 13: both change what retention does at a full log |
| #134, #161 | independent |
| #139, #151 | before 9 (#139 changes `node/feed.rs`); otherwise independent |
| #123 | independent |

**Order.** 1, 2, 3 and 15 at once, and 8 and 10 beside them, as none touches what an open safety fix
does. Then 11, 4 and 5, in the store alone. Then 6, once the fixes to settling are in, and 7, 9, 14
and 16. 12 and 13 come last, behind the most open work.

**In all**, about 8,500 lines and 95 to 155 hours of open pull requests by one-node-binary's measure
(3 to 5 hours for an S, 6 to 10 for an M, 12 to 20 for an L). The longest chain that meets the
definition, 1, 4, 5 and 6, is 30 to 50 hours. After 1, 2, 3, 8, 10 and 15, in two or three days, an
operator with 16 GiB has most of it.

## Not worth building for this

- **A sharded store lock.** At 500,000 streams a node uses 0.7 of a core. The lock is held long, not
  often; 4 to 6 fix the long holds. node-scale-up's section 3 has the other reasons.
- **A smaller hot stream.** 1.9 KB × 500,000 is 1 GiB of 16. It matters for ten million, where they
  are dormant.
- **Splitting `streams.redb`**, or another store. It was 68 to 136 MiB, 272 with the positions, and
  nothing was seen waiting for it.
- **Rebuilding from several peers at once**, as said above.
- **More than 4,096 owners a node.** An idle owner is forgotten and claimed again, in about 10 ms.
- **A series a stream** in `/metrics`, at any size.
- **An archive index** for the hourly look. PR 6 takes it off the lock; it runs in the background.

## Risks

- **PR 4 changes what a restart rests on.** That is why its bytes on disk do not change, and its
  model and the comparison with the one-hold checkpoint come first.
- **PR 3 makes O(hot) work bigger** (a pass over 500,000 instead of 174,762). Measured: a retention
  pass takes about 0.25 s of work, and p99 falls all the same.
- **The three-node numbers share four cores** with each other and the client. They overstate the CPU
  a node lacks, and understate the network.
- **The network is loopback.** Nothing here measured a hand-off or a rebuild over a real one; PR
  12's proof adds a delay.
- **A night's run on a shared runner is noisy.** The gate on each pull request compares two builds
  on one machine; the nightly run holds only the wide limits.

## Decisions for the owner

1. **The definition**: a tenth active at 5,000 appends/s, a feed on each active stream. *Recommended
   as written.* "Every stream active" needs the same PRs; "a feed on every stream" needs about 12
   GiB.
2. **The default budget** (PR 3): a node under a large limit takes up to 1 GiB for streams it kept
   to 256 MiB before. *Recommended*, since the write gate's memory half still holds.
3. **Series for positions outside a class** (PR 10): capped at 1,000 a node. *Recommended*; an alert
   on such a stream past the cap needs a class.

## How it was measured

2026-12-23, release build of `95ba370`; a VM of 4 vCPUs (2.1 GHz), 15 GiB and an SSD whose fsync
takes 0.17 ms at p50 and 0.90 at p99. Nodes and client share it. One run of each, so a difference
under about 20% says nothing. An append's latency runs from when it was due, so a stall counts for
every append it held up.

The driver is an example against the Rust client (its source is in this pull request's description;
PR 1 brings it into `leader0-bench`):

```
cargo build --release --locked -p leader0-cluster --bin leader0-node --example many_streams
leader0-node serve --config n0.json    # "segment_size": 268435456, "target_copies": the nodes; else defaults
many_streams load ADDRS TOKEN seqs 0 500000 COPIES 200 1024
many_streams mix  ADDRS TOKEN seqs 500000 50000 5000 1 FEEDS COPIES 200 30
many_streams commit ADDRS TOKEN - 0 100000
```

`mix` takes the streams, the active ones, appends a second, the percentage to any stream, the feeds,
the copies, an event's bytes and the seconds. Memory is `RssAnon` of `/proc/PID/status`; the rest is
the node's `/metrics`. The restarts are timed from `exec` to the first answer. A replaced node is
killed, its directory removed, and timed until it holds as many streams as before; a node taken out
is timed from `leader0-node place` until `leader0_streams_leaving` is back at 0. The holds are from
a build whose store lock prints each one over 5 ms. The owned streams' row is `leader0-bench
owned-scale --copies 3 --streams 20000`. The archive's is `cargo test --release -p leader0-cluster
--lib quiet_streams -- --ignored --nocapture` with its `N` changed.
