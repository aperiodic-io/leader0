# Proposal: 500,000 streams on one node

Status: approved, 2026-12-23 ([Decisions](#decisions)). PRs 1, 2, 10 and 15 are built. Lines are of `95ba370`. Every number is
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
   loses nothing. It does not hold its *latency*. Without feeds, an append's p99 goes from 5 ms at
   100,000 streams to 62 on one node and 277 on three; with a reader's position on each stream it is
   167 to 267 on one, and with 50,000 feeds 700 on three.
2. **The time is spent waiting, not working**: the node uses 0.7 of a core. The streams stop fitting
   in the 256 MiB they are given at 174,762, and from there each 100 ms can bring an eviction and a
   checkpoint that walk all of those in RAM under the store lock. The positions add a rewrite of all
   of them, 52 MB, every 10 s, and a scrape that walks them.
3. **More RAM alone is not the answer.** 1 GiB for the streams takes one node from 62 to 21 ms, but
   only until a segment seals (167 ms), a class covers them (310 to 327) or both (541 to 857): the
   same walks are then three times as long. So the walks go first and the budget after them.
4. **The walks**: a checkpoint, an eviction, retention's visit of a class's streams and a read of
   every stream that each let the lock go between slices, modelled first where a restart rests on
   them.
5. **Beside them, what is small or apart**: 16 batches ahead of a feed instead of 256 (2.9 to 1.6
   GiB with 50,000 feeds), a scrape that walks nothing, positions written only when they change, a
   database that uses its freed pages again.
6. **Then moving streams**: several at once, which scale-out plans already. A replaced node needs
   nothing. **And guard it all**: a perf-gate row with more streams than fit in RAM on each pull
   request, and 500,000 by hand.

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
| Ack, one node | p50 / p99, from when the append was due | 4.2 / 59 ms; **3.5 to 6.2 / 167 to 267 ms with the positions**, no feeds | 5 / 25 ms |
| Ack, three nodes, `copies` 3 | the same (all three on one such machine) | **41 / 700 ms** | 5 / 50 ms |
| Longest hold of the store lock | but for a restart | **222 ms; 519 while loading; 0.7 s with a `status`** | 20 ms |
| RAM, no feeds | anonymous memory once loaded | 515 MiB | 1.2 GiB, every stream hot |
| RAM with 50,000 feeds | the same | 2,852 MiB | 2.5 GiB, the positions' 0.35 GiB included |
| Start, clean or after a kill | until it serves | 2.3 to 5.5 s | 10 s |
| Retention pass | its work | 0.1 to 0.3 s without feeds; 0.75 with the positions; **0.6 to 1.5 s with feeds, three nodes** | 1 s |
| A replaced, empty node | until it holds its streams again | 137 s over loopback | 10 min |
| A node taken out of the list | until it holds nothing, repair running meanwhile | 31 s for 100,000 over loopback, repair stopped | 10 min |
| Archive or tier | a pass within its interval of 5 s, the hourly look with no long hold | about 1.2 s (*estimate*, from 46 µs a changed stream); the look holds the lock 0.7 s | 5 s; 20 ms |
| `/metrics` | series, and time to answer | 243, under 0.1 s; **0.8 to 1.6 s with the positions** | no series a stream, 0.1 s |
| File descriptors | | 19 to 25, and one a connection | |

**All of it at once**, which the rows above measure apart: `bench/scale/run.py`, two runs on the same
kind of machine at `a870f3f`'s node, gives an ack of 4 / 168 to 225 ms and 3.5 GiB on one node, 41
to 75 / 749 to 1,193 ms and 2.0 to 2.1 GiB on three, a scrape of 1.1 to 1.8 s, a start after a kill
in 5 to 6 s, and a replaced node whole in 122 to 203 s.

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

One node, default config but for a `segment_size` of 256 MiB, a quarter of the default, so that
segments seal within a run; no class; 200 B events. *Active* is a tenth of the streams, the rate a
hundredth of them a second, for 30 s. Memory is anonymous memory.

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

**The step comes where the streams stop fitting** in 256 MiB, at 174,762. A node uses under one core
throughout (0.7 at 500,000), so it is not work that takes the time but waiting for a lock.

### With a change each

The same 500,000 streams and 5,000 appends/s, 30 s:

| Change | One node, no feeds | One node, 50,000 feeds | Three nodes |
|---|---|---|---|
| none | 3.6 / 62 ms, 515 MiB | 4.2 / 59 ms, 2,852 MiB | 41 / 700 ms, feeds; 32 / 277 ms, no feeds |
| **`hot_streams_bytes` 1 GiB** (config alone) | 2.5 / **21** ms, 1,019 MiB | | 3.5 / **168** ms, 2,065 MiB, feeds; 3.1 / 69 ms, 1,212 MiB, no feeds |
| both this and the next | | | 3.4 / **107** ms, 1,545 MiB, feeds |
| evict to 7/8 of the budget, and a feed's ring of 16 batches instead of 256 | 2.5 / 41 ms | **2.6 / 25** ms, **1,605** MiB | **3.8** / 642 ms, 1,050 MiB, feeds |

**What the larger budget hides.** In those runs no class covered the streams, and no segment sealed.
One node, no feeds, 1 GiB, 30 or 50 s:

| | Ack p99 | Work of a retention pass |
|---|---:|---:|
| no class, no seal | 21 ms | 0.2 s |
| no class, a segment sealed about every 13 s (`segment_size` 64 MiB) | 167 ms | 1.0 s |
| **a class on every stream**, no seal | **310 and 327 ms** | 0.5 to 0.6 s |
| the same, the sweep below pausing 1 ms every 256 streams | **63 and 66 ms** | spread over 4.5 s |
| both a class and the seals | 541 ms; 857 with one seal of a 256 MiB segment; three nodes 1,250 | 1.4 to 1.9 s |
| for comparison, 256 MiB: a class; a class and the seals | 67; 123 ms | 0.2 s |

A pass with a class asks every hot stream whether anything of it is due, one after another without a
pause (`node/read.rs:309`). No single hold is long, but together they crowd out the appends: pausing
takes p99 down five times. A seal marks every stream it touches as changed, so the next checkpoint
takes nearly all of them at once: a hold of 317 to 770 ms at 1 GiB, and a commit of up to 1.0 s
beside the log on the same disk.

The two lines changed for the last row of the first table are `LIVE_BROADCAST_CAP`
(`crates/node/src/store.rs:396`) and the budget `Node::relieve` passes to the store
(`crates/node/src/node/read.rs:381`).

### What holds the store lock

A build that times each hold over 5 ms, three nodes, 500,000 streams, the 30 s mix without feeds (25
/ 306 ms). One node's; the others' are within about an eighth:

| Under the lock | Times | In all | Longest |
|---|---:|---:|---:|
| `Store::relieve`'s eviction | 161 | 5.2 s | 75 ms |
| `begin_checkpoint` | 160 | 1.8 s | 195 ms (222 on another node) |
| Batches leaving RAM for a sealed segment (`absorb`, already in slices) | 64 | 0.5 s | 13 ms |
| Everything else | 7 | 0.1 s | 22 ms |

That is five of each a second, and a quarter of the run spent in long holds. One node alone does the
same: 170 evictions of 48 ms on average, 8.1 s of 31, and 164 checkpoints of at most 11 ms, no
segment having sealed in it: the long ones follow a seal. The write of the checkpoint itself, 25 to
60 ms and once 484, is off the lock, and no read of `streams.redb` for a waking stream took 5 ms.
While the streams were being loaded, the longest eviction was 146 ms on three nodes and 519 on one,
and the longest checkpoint 411. With room for an eighth of the budget (the last row above) there are
24 of each in a load and a mix together, but each eviction then has more to sweep, 225 ms at the
longest: fewer stalls and not shorter ones, which is why three nodes kept their p99.

### Other operations

| Operation | Measured | At 500,000 |
|---|---|---|
| `leader0-node status`, beside 2,000 appends/s | 500,000 streams | 0.64 to 0.76 s each, and **every append waits for it**: p99 656 ms, worst 809 |
| `leader0-node streams` of 100,000 names, beside the same load | 100 pages | 3.1 to 5.0 s; appends p50 29, p99 168 ms |
| One reader group's position on 100,000 streams, no class | 22,000 commits/s | a scrape then takes 1.4 s and **wakes all 100,000 streams** |
| The same on all 500,000, under a class | 28,000 commits/s, and 340 MiB more memory | with no commit under way, the mix goes from 64 to 67 ms p99 (a class alone) to **122** with nobody scraping, and to **167 to 267** (three runs) with a scrape every 5 s, which takes 0.8 to 1.6 s. Every retention pass writes all of them again, 52 MB |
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
| 1 | The checkpoint walks every hot stream and encodes each one changed, in one hold: up to 222 ms, 411 while loading; 317 to 770 at a budget of 1 GiB | hot + changed streams | `Store::begin_checkpoint`, `crates/node/src/store/checkpoint.rs:12` | 4 |
| 2 | An eviction sums, sorts and sweeps every hot stream, in one hold: 32 to 48 ms on average, up to 519 while loading, and up to 263 each pass at a budget of 1 GiB, with nothing to evict. It stops exactly at the budget, so the next stream to wake starts another: five a second measured, ten at most | hot streams, each pass | `Inner::evict`, `store/inner.rs:1446`; `Node::relieve`, `node/read.rs:381` | 5 |
| 3 | Status, and each other caller of `frontiers(None)`, decodes every dormant summary in one hold: 0.7 s | all streams | `store/frontier.rs:283`. Callers: `node/status.rs:14`, `cluster/src/node.rs:2230` (owned copies), `:2948` (hand-off), the archive's and the tier's hourly look, the export | 6 |
| 4 | A page of a list of streams filters every hot stream | hot streams, a page of 1,000 names | `store/retention.rs:292`; `streams_here`, `node/delete.rs:118` | 7 |
| 26 | The map of hot streams grows, or gives its room back, in one step (*inferred* from the holds, which double as it fills): up to 174 ms at 256 MiB and 441 at 1 GiB, while streams are loaded | hot streams | `reserve_as`, `store/write.rs:85`; `Inner::evict` | 5 |
| | **Memory** | | | |
| 5 | A live feed: 49 KB, about 25 of them a ring of 256 slots, reserved whole | feeds | `LIVE_BROADCAST_CAP`, `store.rs:396` | 8 |
| 6 | A hot stream: 1.9 KB; a dormant one: none measurable | hot streams, to the budget | MEMORY.md, first row | 3 |
| | **Metrics and positions** | | | |
| 7 | Every append takes the compaction lock, which 8 and 9 hold while they walk every position | positions | `node/append.rs:30` | 2 |
| 8 | Every retention pass encodes all positions into one value and writes it, changed or not | positions | `write_snapshots`, `node/read.rs:176` | 11 |
| 9 | (Fixed by PR 10.) A scrape copies every position; on a stream no class covers it also wakes the stream, for two series of its own | positions | `node/metrics.rs:210` | 10 |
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
| 18 | (Fixed by PR 15.) The first use of a stream not in RAM after a checkpoint opens a read of `streams.redb` that stays open until the next, up to 10 s; no page freed meanwhile is used again, so each owned write grows the file | owned writes between checkpoints | `Db::stream`, `node/src/summary.rs:973` | 15 |
| 19 | An owned stream's copy and marks stay in RAM when the stream leaves it (part of 16) | owned streams since the start | `held`, `committed`, `node/src/node.rs:631` | 16 |
| | **Shorter holds, which are over the target once 500,000 are hot** | | | |
| 20 | The name of every hot stream is copied in one hold: 16 to 24 ms at 174,762, 73 to 90 at 500,000. Each retention pass and each scrape do it where a class is set, and a cluster's replication now and then | hot streams | `streams_in_ram`, `node/src/store.rs:1243` | 17 |
| 25 | Retention asks each hot stream of a class whether anything is due, without a pause: 0.2 s a pass at 174,762, up to 1.9 at 500,000 | hot streams, each pass | `apply_retention`, `node/src/node/read.rs:309` | 17 |
| 21 | A scrape walks every hot log twice more: 5 to 12 ms | hot logs, a scrape | `store/memory.rs:50`, `store/frontier.rs:225` | 10 |
| 22 | The checkpoint's header lists the batches in RAM by walking each one | batches of the active segment | `store/checkpoint.rs:43` | 4 |
| 23 | What the streams of a prefix hold is asked of every hot stream | hot streams, a request | `Store::stored`, `store/retention.rs:337` | 7 |
| 24 | Repair's look at the logs held reads every summary, with plain writes held off | all streams, after a list change | `held_logs`, `store/frontier.rs:312` | 6 |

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
| 3 | `feat(node): give the streams in RAM a part of a large memory limit` | S | 4, 5, 17 | 6 |
| 4 | `perf(node): take a checkpoint without holding the store` | L | 1, 2 | 1, 22 |
| 5 | `perf(node): evict a slice at a time, to below the budget` | M | 4 | 2, 26 |
| 6 | `perf(node): walk every stream a slice at a time` | L | 1, #148, #175, #181 | 3, 24 |
| 7 | `perf(node): page a list of streams by the index` | S | 6, #150, #169 | 4, 23 |
| 8 | `perf(node): keep fewer batches ahead of a live feed` | S | 1 | 5 |
| 9 | `perf(node): start a feed from its own streams' logs` | S | #139 | 12, 13 |
| 10 | `fix(node): count readers' lag without a walk or a wake` | M | | 9, 21 |
| 11 | `perf(node): write only the positions that changed` | M | 2, the cleanup | 8 |
| 12 | `perf(cluster): hand off several streams at once` (scale-out's section 9) | L | the cleanup, #26, #134, #143, #148, #175, #179, #180, #181, #184 | 10 |
| 13 | `perf(node): drop a pass's segments in one sweep` | M | node-scale-up's PRs 3 and 4, #168 | 14 |
| 14 | `feat(node): forget a stream that holds nothing` | L | 6, #150, #151 | 15, 16 |
| 15 | `fix(node): let the streams database use its freed pages again` | S | | 18 |
| 16 | `perf(node): let an owned stream's state leave RAM with it` | M | #42, #179, #180 | 19 |
| 17 | `perf(node): let appends in while retention visits a class's streams` | S | 1 | 20, 25 |

PRs 1, 2, 10 and 15 need nothing. The numbers are names, not the order, which is
[below](#with-everything-in-flight). **3 to 6, 8, 10, 11 and 17 are what meets the definition's ack
and memory, 12 its hand-off**; 2 measures them; 7, 9, 13 and 14 keep other requests and passes from
spoiling it, and 15 and 16 are for owned streams.

### What each one does

**1. The driver, and what guards the number.** The load of this document as a target of
`leader0-bench` (`streams`: load, mix, positions), and three uses of it:
- *A perf-gate row on every pull request:* 160,000 streams under a budget of 64 MiB (43,000 hot),
  2,000 appends/s with 1% to dormant streams, its ack p99 against the merge base. It takes seconds,
  and evicts, wakes and checkpoints without a pause. It has to fail on a build that is known to be
  worse, the eviction's sweep run twice: that one's p99 was 22 to 23 ms against 12 to 16. At 40,000
  streams and an fsync before each ack, as first planned, the two could not be told apart, so the
  row runs with write caching.
- *The scenario `500,000 streams`*, `@stress`, in `memory.feature`: load, the mix without feeds, a
  `kill -9` and a restart under 2 GiB, then every stream's end read back.
- *`scale.yml`*, by hand only, as no workflow here runs on a schedule: `leader0-cluster`'s
  scenarios tagged `@memory`, `@stress` or `@nightly`, which nothing ran before it, and the table of the
  definition for one node and three (`bench/scale/run.py`). A row fails past its limit: the target
  with a margin for the runner where it is met, and what a node does today where it is not, which
  the PR that a row waits for lowers. A limit guards against a regression on GitHub's shared
  runners and is not the target: one node's ack p99 without feeds may take 450 ms there (the first
  run took 223) and its target stays 25.

**2. The append path's locks.** node-scale-up's PR 7 as written there: whether a stream is compacted
is answered from the config's names, so an append no longer waits for a walk of the positions. That
plan had no measurement to rank it by; this one says it can wait: with the lock taken off the
append, a node with a position on each stream did no better (204 and 364 ms, against 167 and 267 in
the runs beside them). What the positions cost is their rewrite and the scrape, PRs 10 and 11. It is
here for what it also brings, the count of what is waited for. Add a gauge of the longest hold since
the last scrape, by caller: it is the target in the definition, what finds the next cost, and what
`scale.yml` asserts for each PR below (a row of `bench/scale/run.py`). *Scenario:* `metrics.feature`, the new metrics after a
load.

**3. The budget.** Under a memory limit, `hot_streams_bytes` unset becomes a sixteenth of it, never
less than today's 256 MiB nor more than 1 GiB; without a limit it stays 256 MiB, and the docs say
what to set. A 16 GiB limit gives 1 GiB, which holds 500,000 streams of one or two writer logs. No
scenario of the memory suite changes, their limits being under 4 GiB. The memory plan's other
budgets only shrink from their default, because a bigger tail cache cost CPU; this one would be the
first to grow, so MEMORY.md's sentence on that changes, and the perf gate says what it costs.
*Covered by* `props_config`, and a scenario that reads the plan's line in the log under a limit.
*Proof:* the definition's mix with its class, across a seal, better than at 256 MiB. It is a line of
code, and the last of these, not the first: until 4, 5 and 17 are in, it makes their walks three
times as long. An operator whose streams no class covers can set it today: three nodes went from 277
to 69 ms without feeds and from 700 to 168 with them, but for the stall after a seal.

**4. The checkpoint.** What is on disk stays as it is: one transaction, every summary as of one
moment, the header's. Only the taking changes:
1. Under the lock: note the header, the retired logs included, and take the *list* of changed
   streams. The list is kept as streams change, and so are the runs of batches in RAM, instead of
   found by a walk.
2. Encode them 256 at a time, letting the lock go between.
3. Whoever is about to change a stream still on the list encodes it first, as it was.

The third is the hard part. A stream is changed in about 16 places today, some of which mark it
changed only afterwards, so a hook on that mark would keep the new state. The PR first makes one
accessor the only way to a stream or a log that can be changed, and the copy is made there. Work
that touches many streams at once, `absorb` and a drop of segments, would copy the whole list in one
hold: it waits for the list to be empty, and the hand-off's checkpoint, which does not hold the
pass's lock today, takes it. A checkpoint given up half way puts what it had not encoded back on the
list. Eviction is already refused while one is in flight.

*Model first:* `Dormant` (`crates/models/src/store.rs`) gains the encoding of one stream at a time,
with a write, a trim, a delete and a cancelled checkpoint between, under a rule
`copied_before_change`; with it off, a summary newer than its header must break what a restart
finds. *Property test:* a checkpoint taken in slices with any of those between equals one taken in
one hold. *Scenario:* `dormant.feature`, killed during a checkpoint under load. *Proof:* cost 1 to
under 20 ms, across the seal of a segment.

**5. Eviction.** Instead of sorting them all, go round the hot streams 1,024 at a time, in the order
of their indexes, starting where the last round stopped. A stream not used since the last visit may
leave: near enough to the least recently used. Two reasons to leave stay as they are: over the
budget, until an eighth of it is free, and unused for `dormant_after_ms`, which the visit compares
as now. What the streams cost is a running total. The list of free indexes is kept rather than
searched for. A stream whose logs have all retired has no index, so those are listed apart and
visited too. The map of hot streams grows and shrinks in one step today, which is cost 26: it is
reserved for the budget at the start, or split in parts that do so one at a time. *Covered by* the
`Dormant` model as it is, where any clean idle stream may leave at any step, and a property test
against a reference: the budget and `dormant_after_ms` hold, no stream with a batch in RAM leaves,
one with every log retired does, and the total equals the sum. *Scenario:* `dormant.feature`'s.
*Proof:* cost 2 to under 20 ms.

**6. The walk.** `frontiers(None)` becomes an iterator: under each hold, up to 1,024 streams in name
order, from RAM and from the same range of summaries. The order comes from the index of writer logs
(`Inner::ix`), and from PR 5's list of hot streams whose logs have all retired, which are not in it.
Each stream is read in one hold, so one that wakes or leaves meanwhile is seen once, but the walk is
no longer one moment for the whole node. So each caller is settled by name:

| Caller | Needs one moment? |
|---|---|
| Start (`start.rs:559`), backup (`backup.rs`), a node that asks whether it is new (`cluster/src/node.rs:963`) | the node does not serve yet, or is stopped: nothing changes under it |
| The check before a backup or an export that no log has a gap (`:515`) | a gap that opens after its stream was read is one the check would have missed a moment later too; run it with the node stopped, as now |
| Status | no; it names the first 4,096 logs, and its total becomes a count taken once at the start, off the lock, and kept from then |
| The archive's and the tier's hourly look, the export | no: what is written meanwhile is marked as changed, for the next pass |
| Owned copies pulled (`:2230`), the hand-off's look (`:2948`) | a stream written meanwhile under the old list must not be missed: each asks for the walk after the list is adopted, and the model says whether that is enough |

`held_logs` uses the same slices. *Property test* (`store/model_dormant.rs`): a walk in slices, with
writes, wakes, evictions and retirements between, names every stream held throughout, once; and a
summary that does not read is still an error. *Model first:* the walk in `Dormant`, with a rule that
a slice reads RAM and summaries in one hold, and the invariant that a stream held throughout is in
the walk; and the hand-off's look beside a write in `mesh_b.rs`. *Scenario:* `dormant.feature`'s
Status, under load. *Proof:* cost 3, 0.7 s to under 20 ms a hold.

**7. Lists.** The page of names from the same slice, and what a prefix holds (`Store::stored`): the
cost is the page or the prefix, not the node. Before that, a page asks every hot stream of the node
whether it has expired (`streams_here`): it asks those of the page instead. #150 adds another such
walk, which this takes too. node-scale-up's PR 9 asks the nodes at once and is independent. *Covered
by* `store/model_list.rs`. *Proof:* 100,000 names in under 1 s, with no effect on the ack.

**8. The ring.** 16 slots instead of 256. A feed that falls behind reads from the log, as now; one
stream with a high rate and a slow reader does so sooner, which is what the perf gate's follow rows
measure. If they move, the ring starts at 16 and is replaced by a longer one at the first lag.
*Covered by* `livefeed.rs`, whose ring is shorter still, and `model_live_feed`. *Proof:* 49 to about
22 KB a feed.

**9. Feeds.** `live_start` asks the stream's own logs, as `frontiers(Some)` does; `owner_logs` asks
the map for its key. Neither changes an answer. *Covered by* `model_live_feed`; a test counts the
logs visited.

**10. The scrape.** Lag and counts by class are kept as positions are committed and expire, and as
batches land, as the comment there foresees; a scrape reads them, and the index's own counts the
same way. A stream out of RAM is counted, not woken, whether a class covers it or not. Positions
outside a class are named up to 1,000 series, and past that counted together, as ARCHITECTURE.md
will say. *Property test:* the counts equal a walk's after any commits, expiries and deletes.
*Scenario:* `metrics.feature`, 1,001 streams with a position and no class: dormant ones stay dormant
across a scrape. *Proof:* 1.6 s to under 0.1, and a scrape no longer moves the ack.
*Built:* a scrape of 500,000 streams with a position each takes under 0.05 s where it took 1.0 to 1.4 on
the same machine. The ack with feeds, 137 to 161 ms p99 where it was 165 to 210 (two runs each), is still
held by other costs. The counts take about 100 MiB at 500,000 positions, and a start reads those
streams' ends, 4.7 s where it took 3.4. The two walks of cost 21 stay, 5 to 12 ms a hold: the scrape is
under its target with them.

**11. Positions.** A row a key in `streams.redb`, written for the keys that changed since the last
pass, in place of one value with all of them, 52 MB each pass at 500,000 positions. "Only if
anything changed" would not be enough where readers commit all the time. The same snapshot holds the
operator's own compacted streams. (A delete's floor is not in it; that is the store's.) So the rules
are:
- a segment is dropped only once the rows of what it held are durable;
- a key counts as written only after the commit; a commit that fails fences the node, as now, and no
  segment is dropped;
- a key that expires, that a delete removes, or whose stream is handed off, has its row removed;
- each compacted stream keeps a row of its own, written even when it has no key, so that a database
  rebuilt without its values is still refused by name.

It is the one stored format here: the database's version goes from 12 to 13, and one of 12 is
refused by name, as the owner's rule before v1.0 has it. No open pull request takes that number.
Every node keeps all positions, as now; node-scale-up's PRs 13 and 14 place them, and nothing at
500,000 needs that sooner. *Model first:* a small one of its own, as none covers it, with the four
rules, a crash at any step, and two invariants: a committed position is not lost, and a removed key
does not return. *Codec:* a row round-trips and a damaged one is refused, with a Kani proof of its
decoder where Kani finishes. *Property test:* a restart at each step of a pass, against the map.
*Scenarios:* a node killed between the rows and the drop (`recovery.feature`), and a database of
version 12 refused by name (`formats.feature`). *Proof:* a pass with nothing committed writes no
byte, and the mix with positions and no scrape goes from 122 ms back to 64.

**12. The hand-off.** Several streams at once within a budget of bytes a second, `Lacks` naming
several logs, stopped while the write gate is shut, and repair running meanwhile. `Rebalance`
(`crates/models/src/rebalance.rs`) models all of that but the last: it has no repair of its own, and
the code rests on there being none until the pass ends, since a list can give a stream back while it
leaves. So *model first:* a page of repair in flight across a release and a return, with the rule
that replaces the lock. If no simple rule holds, repair keeps waiting, for one stream's hand-off and
not for all of them. It changes the peer protocol, so it takes the next version after the cleanup.
*Model test* of the code: nodes that hand off several streams take the model's steps against a
reference. *Codec:* `Lacks`' new form round-trips and refuses damage, with a Kani proof. *Scenario:*
`moves.feature`, a node taken out under load with a peer killed. *Proof:* 200,000 streams with 1 ms
of delay between the nodes; the target is 500,000 in 10 minutes.

**13. The sweep.** Retention's pass notes all the segments it drops, then visits the hot streams
once for all of them, 1,024 to a hold; `Store::trim` is one hold for the whole of it today.
node-scale-up's PRs 3 and 4 rewrite what a dropped segment means, so this waits for them, or is
folded into the second if it is still open.

**14. Forgetting.** A stream loses its rows and its entries in the maps of cost 16 once all of this
holds: no batch here, in the archive or in a tier; no reader's position; no owner; no epoch floor of
a delete; its tenant not suspended nor being copied (#150 and #151 list such streams). The floor of
its age limit is no obstacle, or no expired stream would ever go. *Model first*, with two nodes and
repair between them, since a stream one node forgets and the other remembers would come back and go
again: rules for the epoch floor, for the newest epoch of each writer, below which a batch stays
refused, for the peer that remembers, and for a writer's late retry, which must be refused or stored
once. The model says how long a row has to stay. *Model test:* the store against a reference that
takes the model's steps. *Scenario:* `dormant.feature`, streams expired on every node, a restart and
a late retry. This is growth over months, not a cost at 500,000: it goes last, and only with that
model.

**15. The database's pages.** `Db::stream` closes its read when it has read. *Proof*, measured with
that one line changed: 22,000 owned streams leave the file at 7 to 11 MiB instead of 1,088 to 2,176,
take 140 to 149 MiB of RAM instead of 236 to 258, and a claim takes 9.2 ms instead of 12.4. *First
test:* owned writes with a stream woken before them leave the file within a bound. A wake then opens
a read each time: 1.5 µs instead of 0.8, of the 10 µs it takes, and PR 1's row is no slower for it
(p99 10.1 ms, 11.4 before). A read that starts while the file grows waits for that growth's sync, under
the store's lock; the file at least doubles each time, so this is rare. Pages used again are
scattered, where a file that only grew was written end to end: an owned append takes more writes of the
disk's own, 17.7 for 14.4, and 15.5 with the freed pages used again eight commits' at a time
(`Db::durable_in_runs`). A fast disk does a third more owned appends than before; one held to 4,000
writes a second does 15% fewer.

**16. Owned streams.** Most of what stays in RAM is a copy of a record in the database, and can be
read back when the stream wakes. Not all of it: the mark of what was acknowledged is newer in RAM
than in the record; the fence that refuses a plain write to an owned stream is asked whether the
stream is awake or not; and the batches hidden until a majority is known are in RAM alone. So a mark
is written before its stream leaves, the fence stays or is read back before a plain write is
admitted, and a stream with hidden batches does not leave. *Model first:* the owned replica's model
with an eviction and a reload between any two steps, a rule for each of the three, and the invariant
that no reader goes back. *Model test:* the store against a reference that takes the model's steps.
*Scenario:* `owned.feature`, an idle owned stream read to its end after it left RAM and after a
restart. The definition above is of streams that clients write; owned ones, which the agent features
use, are held to the same RAM after this.

**17. Retention's visit of a class.** It takes the hot streams' names 1,024 at a time, by index, and
gives way to appends after each slice, when it also calls `relieve_in_pass`, since `Node::relieve`
stands aside for as long as a pass runs; instead of copying every name in one hold and asking after
each without a pause. A pass may then take some seconds; the next waits for it, as now, and a stream
is never trimmed early, only that much later. `prune_acked` and the scrape take their names the same
way; a page of a list is PR 7's. *Covered by* a property test: a stream with a batch in RAM
throughout a pass is asked, whatever wakes or leaves beside it. *Scenario:* `dormant.feature`, a
class's `retention_ms` kept under load. *Proof*, measured with a pause added to the loop: 310 to 327
ms to 63 to 66 at 1 GiB; the names' hold, still 73 to 90 ms in those, goes too. And at 256 MiB, with
streams waking throughout, the budget holds during a pass as between them.

## With everything in flight

As of 2026-12-23: of the pull requests named here #139, #148 and #155 have merged, and what waits for
them need not.

| Open work | Here |
|---|---|
| The cleanup: no compatibility with older releases is kept before v1.0 ([one-node-binary.md](one-node-binary.md#order)), so one peer protocol, and old formats refused by name | before 12, the only step that changes the wire, and before 11, the only one that changes a stored format |
| Format numbers other pull requests have taken: stored placement 6 to 8, control snapshot 9 and 10 | no number of either is taken here. 11 takes version 13 of `streams.redb`, a number of its own; 4 to 6 change how the database is written, not what |
| one-node-binary's move 2 (the adapters' workspace) | independent. PR 1's driver uses only the client, and stays in `crates/bench` |
| its move 1, PR 12 (extents in every node) | touches `node.rs`, append and start, not the store. Do 4 and 5 before it or after, not during. Extents streams are hot and dormant like others, and its scenarios should run over 5 |
| node-scale-up 1 to 4 (shares, middle drops) | before 13. 4 and 5 here can go first: they share `checkpoint.rs` with none of it but the list of segments |
| node-scale-up 7 | **is** PR 2 here, extended; 8 (dedup stripes) independent |
| node-scale-up 9 (lists asked at once) | independent of 7: one is the node's page, the other who is asked |
| node-scale-up 13 and 14 (positions placed) | after 11, and not needed for 500,000 |
| scale-out 3, #155 | independent |
| scale-out 7, #143 and #184 (groups) | before 12, which must pace moves between groups too |
| scale-out 9 (moving under a budget) | **is** 12 |
| scale-out 10 (rebuild from all peers) | not needed here: 500,000 streams took 137 s from two peers over loopback, one request a log. Do it for clusters whose nodes are a millisecond or more apart |
| #148, #175, #181 (lists of nodes, settling) | before 6 and 12: all change `node.rs` where a node settles and hands off |
| #179, #180 | before 12, which hands owned streams off several at a time, and 16; #42 before 16 too |
| #169 | before 7: both rewrite a node's page of names |
| #150 | before 7; it adds to `store/retention.rs` and `checkpoint.rs`, so 4 is rebased on it if it lands second |
| #168 | before 13: both change what retention does at a full log |
| #26, #134 | change `cluster/src/node.rs` where 12 does: before it. Otherwise independent |
| #161 | independent |
| #139, #151 | #139 before 9 (it changes `node/feed.rs`), #151 before 14 |
| #123 | touches `node/read.rs` and `node/metrics.rs`: before 10 and 11, or they are rebased |

**Order.** 1, 2, 15 and 17 at once, and 8 and 10 beside them, as none touches the files of #148,
#168, #175 or #179 to #181; 10 is rebased if #123 lands first. Then 11 (after the cleanup), 4 and 5,
in the store alone, and 3 once they are in. Then 6, once the fixes to settling are in, and 7, 9 and
16. 12, 13 and 14 come last, behind the most open work.

**In all**, about 10,000 lines and 105 to 175 hours of open pull requests by one-node-binary's
measure (3 to 5 hours for an S, 6 to 10 for an M, 12 to 20 for an L). The longest chain among what
meets the ack and the memory, 1, 4, 5 and 3, is 27 to 45 hours, and 12 waits for others' work. The
first group, two or three days, brings the feeds' memory, the scrape and the owned streams'
database; the ack waits for 4 and 5.

## Not worth building for this

- **A sharded store lock.** At 500,000 streams a node uses 0.7 of a core. The lock is held long, not
  often; 4 to 6 fix the long holds. node-scale-up's section 3 has the other reasons.
- **A smaller hot stream.** 1.9 KB × 500,000 is 1 GiB of 16. It matters for ten million, where they
  are dormant.
- **Splitting `streams.redb`**, or another store. It was 68 to 136 MiB, up to 272 with the positions
  or a larger budget. Its commits are off the lock; the ones after a seal, up to 1.0 s at 1 GiB,
  share the log's disk, which PR 1's run watches.
- **Rebuilding from several peers at once**, as said above.
- **More than 4,096 owners a node.** An idle owner is forgotten and claimed again, in about 10 ms.
- **A series a stream** in `/metrics`, at any size.
- **An archive index** for the hourly look. PR 6 takes it off the lock; it runs in the background.

## Risks

- **PR 4 changes what a restart rests on.** That is why its bytes on disk do not change, and its
  model and the comparison with the one-hold checkpoint come first.
- **PR 3 makes O(hot) work bigger** (a pass over 500,000 instead of 174,762). Measured: with a class
  it is worse than nothing until 4, 5 and 17 are in, which is why it follows them. It may turn out
  that 4, 5 and 17 meet the target at 256 MiB, and that it is not needed.
- **The three-node numbers share four cores** with each other and the client. They overstate the CPU
  a node lacks, and understate the network.
- **The network is loopback.** Nothing here measured a hand-off or a rebuild over a real one; PR
  12's proof adds a delay.
- **A run on a shared runner is noisy.** The gate on each pull request compares two builds
  on one machine; `scale.yml` holds only the wide limits.

## Decisions

The owner's, 2026-12-23:

1. **The definition is approved as written**: 500,000 streams, 50,000 of them active, 5,000 appends
   a second of 200 B, a feed on each active stream; an ack's p99 of 25 ms on one node and 50 on
   three with `copies` 3; the store lock held 20 ms at the longest; 2.5 GiB; a start in 10 s and a
   rebuild in 10 minutes.
2. **The default budget** (PR 3) may grow to 1 GiB under a large limit, but only after PRs 4, 5 and
   17, and only if it is still needed then.
3. **Series for positions outside a class** (PR 10) are capped at 1,000 a node. An alert on such a
   stream past the cap needs a class.
4. **The Enterprise edition's quota of streams** may stay loose: a tenant can pass it by what it
   starts through other gateways before they hear of it.

## How it was measured

2026-12-23, release build of `95ba370`; a VM of 4 vCPUs (2.1 GHz), 15 GiB and an SSD whose fsync
takes 0.17 ms at p50 and 0.90 at p99. Nodes and client share it. One run of each, but for those
given as several, and those differed by up to half in their p99 (167 and 267 ms): read a p99 as its
size, not its digits. The rates of loading differed by a third. An append's latency runs from when
it was due, so a stall counts for every append it held up.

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
is timed from `leader0-node place` until `leader0_streams_leaving` is back at 0. The metrics are
read every 5 s during a mix. The holds are from a build whose store lock prints each one over 5 ms.
The owned streams' row is `leader0-bench owned-scale --copies 3 --streams 20000`. The archive's is
`cargo test --release -p leader0-cluster --lib quiet_streams -- --ignored --nocapture` with its `N`
changed.
