# Architecture and guarantees

## The engine: a cell, one replicated log

`leader0-node` (`crates/cell`) runs a **cell**: one node or three that keep one log, ordered by
Raft. [proposals/cell.md](proposals/cell.md) says why, and what is not built.

* Every append, delete, owner's claim, commit of a position and drop of old data is an entry of the
  log. An entry is acknowledged once a majority has it on stable storage (`fdatasync`); an fsync
  error is fatal. The log is also where the batches are kept, written once, in `entries/`.
* Any node takes a request. An append goes on to the leader; a node answers a read from what it has
  applied, having asked the leader where the log ends. A node without word of a majority refuses
  writes, and after a few seconds reads too.
* Each node makes indexes and snapshots of the log on its own (`seg`), and drops segments as
  retention lets it; what a stream still keeps is copied to a file first. A node that lost its disk,
  or fell behind what the log still has, copies a peer's files (`copy`).
* One thread polls the sockets and orders; the log is written and reads are served beside it.
* `retention_bytes` drops the oldest of the one log, whoever wrote it. `log_shares` in the node
  config, `{ "<prefix>": bytes }`, gives each tenant's prefix its share; see below.
* The leader decides what retention drops, by its own log's bytes and its own `retention_bytes`
  and `retention_ms`, and puts the drop in the log for every node to take the same
  (`Core::retain`, rule `drop_by_log`). A follower's log is not quite the leader's in bytes (its
  seals, its last segment), so a follower can hold up to about a segment past the cap until the
  next drop, and more if its own cap is less than the leader's. A node's pass counts
  (`leader0_retention_seconds_count`, once each `retention_interval_ms`) once it has applied the
  cell's last drop and, on the leader, once its log is within its bounds (`Core::retained`).
* A leader's death stops writes for an election. Clients send their batches again, and each is
  stored once.
* **Known limit: a node that starts while another is down waits about 10 s.** With node B down,
  node C stops and starts again: C neither votes nor follows until it has heard every other member,
  or has waited about 10 s with the third there (`ALONE`, `Core::waits_for_peers`,
  `crates/cell/src/core.rs`). A alone is no majority, so writes stall up to about 10 s after C is
  back, or until B is. It guards against a disk put back from an older copy: what that disk lost is
  then still with the node that C waits to hear.
* **Known limit: a disk that lost what it synced is refused while the leader that heard it leads.**
  A node whose log ends before what it told its leader it has exits with status 70 ("its disk lost
  what it had synced", `core::Short`) once that leader's heartbeat names an entry past the end
  (rule `beats` of `CellRewind`, crates/models/src/cell_rewind.rs). A leader of a later term never
  heard it, and the others' ends do not tell a lost tail from a node behind: that leader fills the
  node from where its log ends, as it does any node behind, and the node runs on with every
  acknowledged batch. Nothing acknowledged is lost either way (`CellRewind`'s invariants hold
  without the exit); what is missing is the operator's word that the disk lost synced records.
  Remembering the end a node acknowledged across a change of leader is deferred
  (docs/SIMPLIFICATION.md, section 6). Scenarios: `features/damage.feature`, the lost records
  refused, and a node met by a leader of a later term filled again.
  That leader, out of touch with the node while it was down, is told where its log ends and would
  take it back there; it leaves that answer out for 5 ticks (`Core::keeps_match`, rule
  `keeps_match`), and its heartbeat ends the node first. Two cases are filled again, as before,
  not refused: a node whose log differs from the leader's below the commit but is not shorter (a
  copy of its disk put back, with an old term's entries there), which no heartbeat ends (rule
  `ends_first`), and a node whose heartbeats are all lost in those 5 ticks.

### Shares of the log (`log_shares`)

Several tenants share one log, and so `retention_bytes`. Without shares, one that writes a lot has
the others' data dropped before its age:

```json
"retention_ms": 604800000,
"retention_bytes": 400000000000,
"log_shares": { "acme/": 200000000000, "globex/": 100000000000 }
```

* A tenant at its share is refused by name until its oldest segments are past `retention_ms` and
  dropped (1.25 times that where any stream of the cell keeps records past the log: size every
  share for it); the others go on. The router's streams of a tenant (`_route/<id>/`) are of its
  share. Every node has the same shares.
* A share is three segments at least. Once one tenant has one, each token needs one, those that
  only read too: their positions may take a quarter of it. The shares, with three segments for
  streams of no share, fit in `retention_bytes` less an eighth and two segments; a node that is
  given more does not start, and says how much there is. No share is within another's.
* Deletes and claims have a sixteenth of their own past the share. What a checkpoint or a delete
  frees is counted within a minute or so.
* What is counted is what the log has, not the events: `leader0_share_bytes` against
  `leader0_share_bytes_limit`, by `prefix`. `leader0_share_refused_total` counts who was refused; a
  tenant with no share is named in the node's log alone.
* A tenant at its share (`tenant <prefix> is at its share of <n> bytes of the log`) writes more in
  `retention_ms` than its share holds: raise it, or have it write less. If what its streams keep
  past the log is what fills it, it writes a checkpoint (still taken if no larger than a sixteenth
  of the share) or deletes streams.
* A new tenant, or one to be moved here, is given its share first (`"<id>/"`, on every node, then
  restart them in turn), a sixteenth more than it has already: till then its keys read and write
  nothing. A restore into a cell with `log_shares` needs each a sixteenth more than what the archive
  has of the tenant; set them before the restore, for what is there by then counts for no tenant.
* A share says nothing of the disk's speed: give each tenant's token an `append_bytes_per_s` too.

## The idea in one paragraph

Apache Iggy 0.10 replicates every partition with Viewstamped Replication (VSR): each partition has
one primary, which orders its produces. A cell has one Raft log for all its streams: whichever node
a client asks hands the request to the leader, which puts every op that came since its last round
in the log as one entry (`core::Core::begin`, `op`), writes it to its own log and sends the same
bytes to the others. The entry is committed once a majority has it fsynced, and then applied:
the table of streams (`table`) is a pure function of the entries in their order, so every node
that applied the same entries holds the same rows, and what an op does (stored, a duplicate, a
conflict, refused) is decided as it is applied, never where it arrived. The log is also where the
batches are kept: an entry's bytes are written once, and indexes and snapshots name batches by
their entry.

```
                      leader0 cell (one log for every stream)

 client ──► any node ──► leader: one entry a round ─┬─► own log: fdatasync
                                                    ├─► follower B: fdatasync ─► ack to leader
                                                    └─► follower C: fdatasync ─► ack to leader
            committed at a majority (2 of 3), applied in log order on every node
            the node asked answers once it applied it, with the nodes known to hold it
 failover: an election (writes wait for it); the client sends the same bytes again
```

## Data model

| Concept | Definition |
|---|---|
| Writer log | `(stream, writer, epoch)`. A single writer owns it. A writer that restarts without its sequence state takes a new epoch; the table takes no batch of an epoch below its writer's newest (`Refusal::Fenced`). |
| Batch | Immutable, covers sequences `first_seq .. first_seq+count`, crc32c over the whole batch (`crates/wire/src/proto.rs`) |
| Identity | `(stream, writer, epoch, first_seq)`. A retry with identical bytes is a duplicate. Any other overlap is a **conflict**, even if only the timestamp differs: the bytes the log has first are the stream's (`read::same`). |
| Owned stream | A claim is an op of the log: it raises the stream's owner epoch, and is refused if a plain writer's batches are in the stream (`Table::claim`). An owned stream takes no plain writer's batch, and an owner's batch only at the owner's epoch and at the stream's next number (`Table::own`). |
| Event time | `u64` µs per event, used **only** by a read by time: `(event_time, writer, epoch, seq)` (`read::by_time`). Other reads give batches in log order. |
| Durability receipt | `Ack { status, copies, nodes, crc }`. An append is answered once committed and applied at the node asked. `nodes` are the nodes known to hold its entry (`Core::copies`), `copies` how many; an append that asks for more copies than that waits for them up to `rpc_timeout_ms`, and is answered `Unknown` if they do not come. One that asks for more copies than the cell has nodes is refused. |
| Delete | An op of the log: it raises the stream's floor above its newest epoch and clears it (`Table::delete`). A reader asks more than one node and takes what any has, so the node asked answers once the leader said that every member applied it, leaving out one it heard nothing of for longer than a lease (`Core::done_by_all`, `SILENT`), or once it applied it a lease and more ago (`Node::answer_deletes`): by then no node shows the stream. A delete sent again, which deletes nothing, and a floor above 0 (`Control::Floor`) are answered so too: each says that a delete took effect. The leader learns how far each member applied in `Peer::Raft` (peer protocol 40), and what it may show a reader (`Shows`): a member that holds no lease and waits for none, its disk full say, holds no delete up (`Core::shows_of`). A floor waits for the newest delete the node applied (`Core::deleted`). A leader's word (`Shows::all`) is sent only while it leads, and what a member may show is counted only in the leader's term, never of a pre-vote. Models: `CellDeleteAck`, `CellDeleteQuiet`, `CellDeleteTerms`. |

## Components (all implemented, tested)

All in `crates/cell/src`; `lib.rs` lists every module.

| File | What it does |
|---|---|
| `node.rs` | The node: one thread reads the sockets, runs the cell's log and answers. What came in while the last group was written is the next group: one frame a peer, one `fdatasync`. Other threads only read, write indexes and carry copies. |
| `core.rs` | A node without its sockets, clock and threads: Raft, the log, the table and the requests that wait. The node and the simulator (`model_cell`) run this same code. |
| `op.rs`, `peer.rs` | What an entry holds (a group of ops, its bytes made once: the log's record, the peers' frame and the segment being filled), and what nodes say to each other. |
| `wal.rs` | Raft's log and vote on leader0's segment log (`leader0_storage::Log`): an entry is a record, and the node's only copy of the batches; a vote is a record whose `Meta` holds it all, so a start reads it from a segment's index. |
| `table.rs` | The table of streams the log comes to, decided as each entry is applied. |
| `seg.rs`, `old.rs` | The indexes (`idx-N`) and snapshots (`snap-N`) a node derives from its log, off the loop; and what streams keep past the log's cap, copied to a file of the node's own before the log lets it go. |
| `read.rs`, `reads.rs`, `serve.rs` | Reads of applied entries alone, from files that do not change; reader groups' positions, each commit an op of the log; what clients ask, in the wire protocol of `crates/wire`. |
| `copy.rs`, `scrub.rs` | A peer's files for a node whose disk lacks them (an emptied directory, or one behind what the log still has); an operator's scrub, which puts back from the peers what this disk does not read. |
| `dedup.rs`, `share.rs`, `clock.rs` | Dedup keys left out as the leader logs their batch; each tenant's share of the log (`log_shares`); the time the cell goes by for what it keeps by age, the middle of its nodes' clocks. |
| `archive.rs`, `bucket.rs`, `restore.rs` | The off-site archive in a bucket, and `leader0-node restore` of a lost cell's archive into an empty one. |
| `mover.rs`, `moves.rs`, `mv.rs` | Moving a tenant from one cell to another (no command runs the mover yet: proposals/cell.md, Not built yet). |
| `main.rs`, `cli.rs` | The binary `leader0-node`: `init`, `serve`, `check`, `form`, `restore`, and the commands that ask the nodes over the wire (`status`, `streams`, `owner`, `stored`, `read`, `demo`, `repair`, `scrub`, `suspend`, `resume`). |

Tests are in `crates/cell/src` (unit, property and model tests, with the simulator of `world.rs`)
and `crates/cell/tests` (the binary over real TCP sockets). Run them with `cargo test -p leader0-cell`.

The sections below were written for the engine of releases up to 0.10, whose crate is no longer
in this repository, and which any
node of a cluster of up to 128 takes writes on. Where they say otherwise than the section above, of
who orders, how many copies a stream has, repair, placement, moves, the control plane's voters or
the files on a node's disk, the sections above hold for this release.

## What a node keeps in RAM

A node retains tens of millions of small batches (a market-data deployment keeps ~74 GiB per node, and
its producers flush one batch per writer log every 100 ms), so RAM per retained batch decides
whether it fits its pod.

| Kept in RAM | Why |
|---|---|
| Per writer log of a stream in RAM: its id (once, interned), `trimmed`, `contiguous`, `high`, and per sealed segment holding its batches their sequence range | Frontiers and repair answer from these alone, and `Expired` too but for a batch the log still holds below its floor (it is a duplicate: one index lookup); the ranges say which segment indexes a lookup must read |
| Per stream in RAM: its logs, its own retention floor, and per sealed segment its bytes, batches, events, newest append time and (a lower bound of) its oldest | Per-stream retention (bytes and age, oldest first) and the totals without reading the log |
| Per sealed segment: its totals over every stream, and per key in its index the key's place in the file and its run's start (8 bytes; the key itself is read from the index file) | Dropping a segment subtracts what dormant streams held in it without waking them; a lookup by key is a binary search over the file |
| Batches of the active segment, pending batches and their waiters | Appends, duplicate checks of recent retries and live subscribers touch only these |
| The segment log's index of the active segment | Appends and the tail |

Everything a node's memory grows with, what bounds each and what happens at the bound is in
[MEMORY.md](MEMORY.md) (requests in flight: `inflight_bytes`; what a connection may queue:
`CONN_OUT_BYTES`; the streams in RAM: `hot_streams_bytes`), with the scenarios that run nodes
under a memory limit.

Everything else is on disk. A sealed segment's index file (`seg-<id>.idx`, version 4) holds a
fixed-size entry per record in LSN order and the same entries grouped by key, each key's by
`first_seq`. Its checksum is over the whole file, checked at the open; the node keeps a CRC-32C
of each 4 KiB of it in RAM from then, and checks every later read of it (`IdxFile`). A part that
went bad under a running node is an error of each read that takes it, never a missing record; the
first such read has the file rebuilt from its segment behind it (`IdxPages::rebuild`), and reads
of that part then answer again. A segment that no longer gives those bytes back leaves the file
as it is. Once a segment is sealed and every batch in it durable, `Store::absorb` (run with
retention) drops its batches from RAM, 4096 at a time: it gives the store's lock up between
slices, so an append (which takes that lock) waits for a slice, not for a segment's batches.
Between two slices the segment is partly moved, in LSN order: its batches below `cold_end` are
read from its index, the rest from RAM. A lookup of an older batch (a late retry, `has`/`get`,
repair's `FetchLog`, a cursor reading old data, retention by stream) reads, per segment whose
range covers it, that log's run from the segment's index: one read. A consumer replaying old
data (a cursor, a seek by time, the event-time read) does those reads on a copy of the stream's
metadata, without the store's lock, so it does not stall appends. Recovery streams the index
a chunk at a time and absorbs each sealed segment as it goes, so it never holds the whole
index either.

Measured (`tests/memory.rs`, 200k batches, heap per retained batch): 1092 B before this
layout, 338 B with interned logs and waiters only while pending, 6 B with sealed segments on
disk. The active segment's batches still cost ~340 B each: with 1 GiB segments and 2 KiB
batches that is ~170 MB, independent of retention.

## The write gate: refused before the disk is full

A write or an fsync that fails is fatal ("ack means durable"): the log refuses every later
write and the node exits for its supervisor to restart it (single-node.feature). A disk that fills
up must therefore not be how a node finds out it is full. The write gate (`leader0_node::gate`;
the WriteGate model, `crates/models/src/gate.rs`) refuses new writes before then:

- a client's append (an owner's and a fork too), and a peer's fresh replicate of one (a new write here too), is refused
  while the data directory's volume has less than `disk_reserve_bytes` free (default: two
  segments, what a roll that finds no spare ready, its seal's index and the checkpoints take),
  as the node looks at it every 100 ms, less what was written since and what the writes
  admitted and not yet written will take (`count_pending`), or while the
  memory available is under `memory_reserve_bytes` (the cgroup's limit less what the node
  holds resident; default a tenth of the limit, none without one), or while the log's manifest
  has room for fewer than 36 more segments and those the pending writes may begin (it holds
  1,336: docs/MEMORY.md, "A full manifest"). The refusal comes before any
  side effect and is the answer a client retries (`Unknown`, no copy: the SDK fails over and
  retries until its deadline); the origin of a refused replicate answers its client `Unknown`
  as for any copy short, so an ack still means `copies` durable copies (`short_is_unknown`);
- repair, a hand-off's copies (of what is acknowledged already) and an owner's batch at a peer
  (its coordinator admitted it) pass the gate, and wait
  only if their copy would leave less than half the disk's or the log's reserve, counted as an admission is
  (`repair_floor`): what is under it is for retention, which
  needs room to copy forward and write its checkpoint. A pass makes no copies that the log has
  no room for, and a delete's rewrite goes on a pass at a time in what there is;
- retention and deletes are never refused, and free what reopens the gate.

The model checks that no write finds the disk full while another writer on the volume takes
no more than the margin between the reserve and the floor (`MC_gate`), and that each rule is
needed (a config without it fails). Write caching (`flush_delay_ms`) changes nothing here: a
batch's room is taken when it is written, not when it is synced. `/metrics` says whether the
gate is closed and what it refused, by resource (`leader0_write_gate_closed`,
`leader0_write_gate_refused_total`). `0` turns the disk's or the memory's half off; the log's is always on. A volume that says no size (a
filesystem with no statfs, as some FUSE ones: 0 blocks) is not known, and neither is memory
with no figure for it: that half of the gate stays open, never closed on what it cannot
measure, `leader0_write_gate_unknown` says so, and for the disk the node warns at its start (found by the
Jepsen suite on LazyFS, where a volume of 0 bytes closed the gate for good).

## Dormant streams

A stream's metadata in RAM costs ~1.6 KB (its logs, their frontiers, its totals per segment), so
a node of millions of streams that each write now and then would hold them all (the design notes,
F12). A stream nobody uses leaves RAM instead and is a summary on disk until it is used again.

**When.** At the end of each retention pass (`Node::apply_retention`, every 10 s), after the
checkpoint below, a stream leaves RAM (`Store::evict`) if it has no batch in RAM (all of its
batches are in absorbed segments, none pending) and its summary on disk is current, and either
nothing used it for `dormant_after_ms` (default 10 minutes: past the dedup window) or the
streams in RAM cost more than `hot_streams_bytes` (default 256 MiB, least recently used first).
Between passes the node looks every 100 ms (`Node::relieve`): once the streams in RAM cost
more than `hot_streams_bytes` it absorbs, writes the checkpoint and puts the least recently
used ones out, so the budget holds while streams are written or read faster than a pass comes
round (a million streams read in random order, a repair). Streams with a batch in RAM (the
active segment's) cannot leave: MEMORY.md, finding 5.
A use is an append, a read (cursor, seek, `get`, event-time read) or a live feed's poll;
retention, repair and metrics wake a stream without counting as one. No stream leaves RAM while
a checkpoint is in flight. A market-data deployment's 62 streams are written every 100 ms: none leaves.

**What stays in RAM per dormant stream: nothing** of the store's (its log indexes are reused),
plus 8 bytes per sealed segment holding its batches (that segment's key table) and its dedup
ids until they expire (`dedup::Streams::sweep` drops a stream's index once it saw no id for a
window). Measured by `tests/dormant_memory.rs`: 37 B of heap per dormant stream, 2,649 B
before.

**On disk.** One redb database per node (`<data_dir>/streams.redb`; redb was already a
dependency of the workspace, pure Rust, copy-on-write pages, its commit atomic; quick repair is
on, so a crash costs no walk of the file). Table `streams`: per stream one value in this crate's
format (`summary::encode_stream`: version byte, numbers as LEB128, CRC-32C; 62 bytes for a
stream of one log in one segment): its retention floor and bytes, per
absorbed segment its totals and age bounds, per writer log its frontier (`trimmed`, `contig`,
`high`, out-of-order flag) and its sequence range per absorbed segment. Table `meta`: the
checkpoint (`summary::Checkpoint`): `cold_end` and `contiguous`, the LSNs of the batches in RAM
(as runs), the node's floor and totals, the totals per absorbed segment, the dead and forgotten
LSNs, repair's position in each peer's log, and this node's boots. Table `retired`: per writer
log that holds nothing any more, by its key, its frontier and the LSN its stream was given up
below then (`summary::encode_retired`); it leaves its stream's summary and RAM at a checkpoint,
in the same transaction, and comes back when something names it (`Inner::restore`,
`Retire` (`crates/models/src/store.rs`)). A summary that has such logs is version 6. A version
mismatch refuses to open, loudly. redb over index files or a file per stream: millions of small values updated in
place with crash safety is what a B-tree with copy-on-write commits does; index files are
written once per segment, and a file per stream is millions of inodes and fsyncs.

**Waking** (`Inner::wake`): one read of the stream's summary (~1.5 µs from the page
cache; it ends with the wake, so that the pages freed since are used again), no index read. What retention did meanwhile catches up then
(`Inner::reconcile`: whole segments dropped since go, as `drop_segment` did to the streams in
RAM; a floor inside a segment wakes every stream first). Any operation that needs the stream
wakes it, under the store's lock: reserve, dup and conflict checks, `has`/`get`, cursors,
`cursor_at`, `read`, `live_start`, `log_batches` (repair), `frontier`, retention by stream, the
cleaner's copies. `tail` reads a dormant stream's floor from its summary without waking it;
`frontiers(None)` and `live_start(None)` (every log: `Status`) read every summary.

**The checkpoint** (`Store::begin_checkpoint` under the lock, `end_checkpoint` without it):
once per pass, and before a pass drops segments, so it always covers the log past the first
LSN. Each changed stream's summary as RAM holds it (its batches in RAM counted), the checkpoint
above, and in between the log syncs what it covers (write caching: the checkpoint never counts
a batch a power loss can take). A failed write marks its streams changed again.

**Restart** (`Store::open`): the checkpoint, the segments dropped since subtracted, then the
batches in RAM at the checkpoint put back (counted already), then the log from `cold_end` on
replayed: a record below `contiguous` not in RAM was forgotten (skipped), one past it is new
unless dead or forgotten. Streams the replay does not touch stay dormant: the start reads the
log's tail (the unabsorbed segments), not every stream (`a_restart_does_not_rebuild_dormant_
streams_so_it_costs_the_same_for_more_of_them`). The log's own open still checks each sealed
index file (its CRC and key table: a few bytes per stream). A data directory without
`streams.redb` is rebuilt from the whole log; one that still has the `floors` file of a node
before the streams database is refused (`PCF1` is no longer read).

**Repair** follows each peer's log instead of comparing every log's frontier: `Control::Inventory
{from, max, incarnation}` returns the frontiers of the logs with a record at LSNs `from..` (at
most `max` records), and the follower fetches where the peer holds sequences it lacks. The
request's `format` asks for the answer in binary (`Inventory::encode`, PCI1): as JSON it cost a
node more than all its other control traffic at 50k streams. An ask without it (a node before it,
which read JSON) is refused, and so is an answer in JSON.

The optional request field `placement` carries its own format (1) and the follower's current
and unsettled list keys. Each key pairs the version with a digest of IDs, domains and rules.
Reader positions and deletes (the internal `__` streams) still go to every node. For other
streams a peer that resolves every key skips a log before frontier lookup if none of those lists
places it on the authenticated follower. Missing, empty, unsupported or unresolved placement
leaves ordinary RepairSkip in effect. Older peers ignore the field. The follower still checks
local placement before fetching. It reads its cursor and placement under the adoption lock,
releases it for I/O and retries from the stored cursor if the placement snapshot changed,
even at the same version (`NodeOf::save_cursor`; RepairSkip `MC_c1_*` (`crates/models/src/repairskip.rs`)).

A pass
costs what the peer logged since the last one; a caught-up pass wakes nothing. The cursor is in
the follower's checkpoint (a new data directory follows every peer from its start). A peer may
lose an unsynced tail in a crash and log other records at those LSNs: it keeps its boots
(incarnation, where its log ended at the open) and answers a follower of an older boot from the
lowest open since (`Store::rejoin`, `Inventory` (`crates/models/src/mesh_a.rs`)). `Status` still lists every log
(reading every summary): nodes no longer poll it.

**A pass follows up to 8 peers at once** (`NodeOf::follow_peers`; ParallelRepair,
crates/models/src/parallel_repair.rs), so one that takes requests and answers none holds up its own
follow, not what the others have; past 8 such peers the others wait for their turn. The pass ends when
every follow has: such a peer costs it a timeout for its list and one for its log. Peers hold the
same logs: one follow fetches a log at a time, a page a turn, and one that meets a log being fetched
goes on with the others of its page, then takes whichever is let go of first and fetches what is
still missing (the other's peer may have failed). It waits a quarter of `rpc_timeout_ms` at most,
then fetches the log too. Repair holds at most 8 pages of 4 MiB, plus a batch each, at a time. A
node's first pass after a start still hears every peer, or its timeout, before it follows any
(`NodeOf::look`).

**A connection to a peer that no request has used for `peer_idle_ms`** (60,000; 0: never) is
closed, and the next request opens another (`NodeOf::close_idle`; PeerLink,
crates/models/src/peer_link.rs). Repair asks every peer each pass, so this comes up only where passes
are further apart. `leader0_peer_links` counts the open ones. `leader0_peer_up` is 1 while the
connection is open and once it was closed for being idle, and 0 after a request that failed, or once
the peer closed it (it restarted), until a request reaches it again: a peer
that dies while its connection is closed reads as up until something is asked of it.

**What repair costs** (`NodeOf::repair_pass`, `peer_control`, `repair_peer`, `fetch_missing`):
`leader0_repair_pass_seconds` (a histogram of completed passes, errors included, timed from
taking the repair lock, the hand-off apart), `leader0_peer_requests_total{kind}` (outgoing
`Placement`, `Inventory` (one per page) and `FetchLog` calls, failures included, from any caller),
`leader0_lists_pulled_total` (answers to those `Placement` calls that brought a list of nodes: it
stands still while every node goes by one list and is of a release that says so), `leader0_inventory_frontiers_total` (frontiers
decoded from peers' inventory pages, repeats included) and `leader0_inventory_frontiers_dropped_total` (of those, ones the fetch scan skipped
because this node does not hold the stream; an interrupted scan leaves some unexamined).
While a peer cannot read a log this node lacks, the position in the peer's log stays before it, and
a pass that goes on to the logs after it reads all of the peer's log from there: it does so again
only after ten times as long as that took, at most a minute (`past_unread_wait`), and the passes
between end at the page that failed.

**Metrics**: `leader0_streams_hot`, `leader0_streams_dormant`, `leader0_stream_loads_total`,
`leader0_stream_evictions_total`, `leader0_stream_load_microseconds_total` (its rate over the
loads' is the mean load time); `Status` has `streams_hot` and `streams_dormant`.

**Config**: `dormant_after_ms` (default 600,000), `hot_streams_bytes` (268,435,456),
`summary_cache_bytes` (redb's page cache, 67,108,864). For many streams: keep the defaults, and
size `segment_size` so the active segment's batches fit RAM (they stay until sealed: ~340 B each).

Tests: `store::model_dormant` (a twin store, see spec/README.md), the `dormant` reruns of the
store's tests (every stream out of RAM after every batch and before every query),
`absorbed_segments_answer_every_query_as_ram_does` and `a_batch_copied_forward_answers_every_query_as_before`
(also dozing and restarted from the checkpoint), `tests/dormant.rs` (wakes, crashes at every
failpoint of a pass, appends racing evictions, restart cost), `repair_follows_a_peers_log_and_wakes_only_the_streams_it_wrote_to`,
`node::props_cleaner` (dozing), and `features/dormant.feature` (3 nodes, a restart, a replaced
node).

## Recovery: what a start does, what it costs, what it says

Once open, a node whose config names peers acknowledges no append until more than half of the
nodes of its list, itself among them, have said which list they go by, and goes by the newest it
hears (`Node::look`; `leader0_looked` is 1 once it has). If that list is another, more than half of
its nodes have to be heard too. One other node is enough of a list of two or three, two of four or
five, and a node its list leaves out does not count itself. A peer that was down as long as the node may be as far behind.
That holds for every start, a new or wiped node's first included: such a node may be on a
config older than its cluster's list, which can make a class of streams owned. With fewer
answering it acknowledges nothing (`Unknown`, which a client sends again) and keeps asking
under the peer timeouts; it does not fall back to its config's list. A new cluster's first
appends wait one list round trip for this. A node with no peers is not held.
**Limitation:** half of a cluster that restarts does not serve: of four nodes started again, two that
are up refuse writes, and reads that find nothing more, till a third is. Two that have not
restarted since go on.

**After a run with write caching** (`flush_delay_ms` > 0) a node may lack batches it confirmed: a
power loss takes what was not fsynced. So a start whose log the run before wrote with caching (its
manifest says so, `Stats::was_caching`) serves what it holds, and does not count toward a reader's
end of a stream until it has followed the log of each other node of that stream
(`CatchUp`; the Caching model, crates/models/src/caching_restart.rs). Each of them hears of the start
first, and counts what the node confirmed before it for no append still in flight
(`Fanout::restarted`): such an append needs another copy, or is answered `Unknown`.
- **The cost:** after any restart of such a node, a planned one too, "caught up" comes only from the
  stream's other nodes until it followed them: its first repair pass (`repair_interval_ms`, then the
  pass), if they all answer. With one of the stream's nodes down as well, a reader of a stream on
  three nodes is told that too few nodes answered, and a read of a compacted stream's newest
  values is refused, until that node is back and followed, or the list leaves it out. The node's log
  says when it begins to wait, and when it followed every other node.
- **The limit:** a batch is lost if every node it was acknowledged on loses power within the flush
  delay. And a node started with caching turned off, then again before it followed its peers, no
  longer knows of the run with caching.

A node serves once `Node::open` is done. Its phases, in order, each single-threaded:

| Phase (as logged) | What it does | What it reads |
|---|---|---|
| `log segments` | `Log::open`: every sealed segment's index file (its CRC and key table), then a scan of the active segment | The index files (about 80 B a batch) and the active segment (up to `segment_size`) |
| `streams database` | Opens `streams.redb` and its checkpoint | A few pages |
| `index replay` | `Store::open`: the log's index from the checkpoint's `cold_end` on (the unabsorbed segments); without a checkpoint, all of it | 40 B a record and its key; a segment's by-key run for a log once to learn its sequences (and once more when a writer's frontier walks through it), and only for a log whose batches arrived out of sequence |
| `deletes` | Applies the deletes the log still holds, again | Their records |
| `compacted replay` | Each compacted stream's batches the log holds (and the positions') | Those batches |
| `dedup window` | The batches appended within `dedup_window_ms`: their dedup ids (none with dedup off, the default) | Those batches |

The checkpoint is written at the end of each retention pass and at the end of a start. A node
killed while it starts has written nothing but that last checkpoint, whole or not at all (one
redb transaction): the next start begins where this one began, with the same checkpoint,
whichever build wrote it (a checkpoint and summaries of an older format version are read, and
stay until the new ones are committed). The work of the start that was killed is not kept.

The scan of the active segment keeps every record up to the first that does not read, drops a
torn final group (never acknowledged), and refuses to start on damage followed by a later group.
With write caching it drops a lost unsynced tail too: damage followed only by records within
`Log::unsynced_bound` of the end, past where the run's caching began. How the segment was
written is the manifest's to say (format 3, `Manifest::caching`, written before the first
append of a run), not the config the node starts with: a log written with an fsync per group
and damaged refuses to start though the operator has turned caching on, and a power loss under
caching is a lost tail though caching was turned off since.
What a start does with each file it finds damaged (one node of three, `features/damage.feature`;
the checks are spec/README.md's "Damage on one node of three, and on two"):

| Damaged | The start |
|---|---|
| The active segment's final group torn (cut at any byte past its record's first 24 bytes) | Cuts it and serves; in a cluster repair refills an acknowledged batch it held |
| A record of the active segment, a later group after it | Refuses ("corrupt") |
| The log shorter than the streams database's checkpoint covers (acknowledged records lost) | Refuses ("the streams database covers the log up to lsn ...") |
| A sealed segment's records (bytes changed, or the file cut short) | Serves: the open reads its index, not the segment; each read of a lost batch fails, never served short, and a scrub takes each back from a peer |
| A sealed segment's index | Rebuilds it from the segment |
| One MANIFEST slot; both | Reads the other; refuses ("both manifest slots are invalid") |
| An owned stream's copy record in `streams.redb` | Refuses, naming the stream: left out, the stream's fence would be forgotten |

A refusal is the operator's to act on: replace the node empty (its data directory emptied, as
the message says), and repair fills it from its peers. With two of three copies refused, the
third serves what it holds and an append that needs three copies is not acknowledged.

A start does not tell a clean stop from a crash: every start is a recovery, and no marker says
how the last run ended (spec/README.md, "A clean-shutdown marker: evaluated, not built").

What a start cut from the end of the log is counted (`leader0_recovery_truncated_records`, the
records that still read and were dropped with it, none acknowledged on the node's fsync, and
`leader0_recovery_truncated_bytes`, the bytes it zeroed past the new end, through the header of
the last record written there) and said in the node's log ("recovery truncated the end of
the log"): a start that cut nothing counts 0.

**What it costs** (measured 2026-11-23 on this repository's build machine: 4 shared cores of a
2.1 GHz Xeon, release build, page cache warm; a 2.0 GiB log of 600,000 batches of 3.4 KB, the
batch size of the staging log of an earlier change, 2,000 streams, 256 MiB segments). CPU time, not
wall time: the phases use one core, so on a pod limited to one CPU the wall time is the CPU
time or more, plus the disk's time to deliver the bytes read when the page cache is cold.

| Start | CPU | Bytes read |
|---|---|---|
| From a checkpoint, nothing in the dedup window | 0.08 s per GiB of log, plus the active segment's scan | The index files and the active segment: 0.07 of the log's bytes here |
| The index replay of a whole log (no checkpoint) | 2.3 s per million batches (0.7 s per GiB at 3.4 KB a batch) | 41 B a batch more |
| The dedup window | 1.4 s per GiB of batches inside the window | 1.03 times those bytes |
| The compacted replay | not measured apart: it reads and parses its batches as the dedup window does, without hashing them | Those batches |

For the 78 GiB, 24 million batch log of an earlier change that is about 6 s for a start from a
checkpoint, 55 s of CPU more for a whole-log replay, and the dedup window's (5 minutes of
ingest) on top: a start of one to two minutes on one core, as the node that got through
measured (1.5 minutes).

A log whose writers' batches arrived out of sequence (a node that was down takes what it
missed from its peers while new batches of the same writers arrive) cost far more before
an earlier change was fixed: each late batch read the by-key index run of every later segment, 368
times the log's bytes for a fifth of the batches late (472 s against 1.3 s for a million
batches). The replay now knows the sequences it has met (`Inner::seen`) and reads a segment's
run for a log once to learn them, and again only where a frontier walks through it
(`store::model_replay`).

A node killed during a retention pass, after it logged its copies and before the pass's
checkpoint, replays each copy against its original, still in the log (a duplicate: the first
is kept, and the next pass copies it again). Each copy read its log's run in the original's
segment again: n copies of a log's batches in one segment cost n reads of that run, n² records,
at the next start, and again at each start a probe killed (an earlier change). The replay
keeps the runs that check reads (`Inner::ran`), so a pass's copies read each original's run
once.

**What it says.** Every phase logs a line when it is done, and a line every
`recovery_progress_ms` (default 5,000; 0: none) while it runs, from a thread of its own:

```
INFO leader0_node::store: recovering phase="index replay" done=12058624 total=24056415 unit="records" per_s=431022
INFO leader0_node::store: recovered phase="index replay" steps=24056415 unit="records" ms=55817
INFO leader0_node::node::start: recovered log node=2 batches=24056415
```

`per_s` is the rate since the line before, so a phase that stalls says 0.

**Probes.** The metrics port (`listen_metrics`) listens from before the recovery
(`Node::start`):

| Path | While the node recovers | Once it serves | Storage fenced |
|---|---|---|---|
| `/live` | 200, `recovering: index replay: 12058624 of 24056415 records` | 200, `ok` | 503 |
| `/health` | 503, the same body | 200, `ok` (503, `control plane stopped`, once the node's part of the control plane stopped: `leader0_control_stopped`) | 503 |
| `/metrics` | 503, the same body | the metrics | the metrics |

`/health` keeps its meaning: 200 only from a node that serves. On Kubernetes
(`private:deploy/k8s/leader0.yaml`): the readiness probe asks `/health`, so a recovering node gets no
traffic, and the liveness probe asks `/live`, so a node is restarted when its process answers
nothing or its storage is fenced, and never for how long its recovery takes. No startup probe
is needed and none has to be sized: a startup probe can only wait for a success, so it cannot
tell a long recovery from a dead node, which is what `/live` answers. Where a startup probe on
`/health` is wanted all the same, size it from the table above for the largest log the node
may hold, with a whole-log replay and a full dedup window, on the pod's CPU limit, times two.

Tests: `store::model_replay` (a replay in chunks of any size against one that keeps the log in
RAM and against the live store; the index reads of late batches), `store::props_recovery`,
`node::props_recovery`, `summary::props` (a start killed at any step), the storage log's
`props::an_open_counts_the_segments_it_opens_of_those_listed`, and `features/recovery.feature`.

## The segment cleaner: each stream keeps its own retention

A node keeps every stream in one segment log, and its byte cap (`retention_bytes`) drops the
oldest sealed segments. Without more, a stream far below its own budget (a Kafka topic's
`retention.bytes` / `retention.ms`, `StreamConfig`) loses its history at the node's time horizon
(cap / total ingest rate), which high-volume streams set. A Redpanda topic keeps its own
retention whatever the others write. So before the node drops segments, it copies forward what
streams still retain in them (`Node::apply_retention`):

**Size the node's cap at twice what its streams may retain, or more.** The copies land at
the head of the log among new batches, so what streams retain there is dropped and copied
again each time the cap comes round to it, and the copies go through the WAL thread that
appends go through. A stream that may retain most of the cap has the node rewrite its log
many times over: in a backlog run (its script, `copy_forward_stall.sh`, is not in this repository) (1 GiB cap, 20 minutes, 3 nodes of
one CPU) a stream retaining 0.9 of the cap had each node copy 8 GB, the volume doubling
toward 3 GB in two minutes, with a client p99 of 0.3 to 0.8 s; at half the cap each node
copied 1.6 GB, flat at about 190 MiB in two minutes. A node whose streams' byte caps add up
to more than half of its own says so at its start (`NodeConfig::retained_share`; streams kept
by age alone, and the many streams of a class, are not in that sum: what they retain is not
known at the start, and the node says so in its log the first time it cuts one, once a key).

**`copy_ratio` bounds the copies instead, at the cost of what streams retain** (1 when
unset; 1e18 or more, such as `1e300`, is no bound; `Node::copy_room`;
CopyBound (crates/models/src/store.rs)). The node holds a credit to copy: each byte it takes in adds
`copy_ratio` to it, each byte it copies takes one from it, it is never
more than the node's cap, and a node starts with all of it (a delete's rewrite, which copies
what it dooms whatever the credit, takes nothing from it). A pass copies no more than the
credit; what streams retain in the dropped segments past that is not copied. So over any
stretch the node copies at most `copy_ratio` times what it took in, and a cap's worth: at 1
it writes each byte at most once more; at 0 it copies a cap's worth after each start and
nothing after. (In
a backlog run (its script, `copy_forward_stall.sh`, is not in this repository) with 0.9 of the bytes retained and `COPY_RATIO=1`, a
node copied 2.5 to 2.7 GB in 20 minutes: 961 MiB in minutes 14 to 16, then 99 and 42 MiB in
the two windows after; the run does not say how much of that fall is the bound's. An earlier
form of the rule, with the credit counted since the node's start and no cap on it, copied
3.5 GB.) What an operator gives up:

- **Streams are cut short of their retention, and by more than the excess.** The credit is
  the node's, not a stream's: when it is short, the stream cut is the one retaining the
  most among those with batches in the segments that pass drops, which may be a small one
  whose copies happen to lie there while a large one used the credit up. And a stream is
  only ever cut from its oldest batch on (`Node::fit`, `Store::cut`), and its oldest batches
  are its earlier copies, near the head, not the ones in the segment being dropped: it
  falls back to about what one turn of the log holds of it, and grows again as credit comes
  in. `leader0_retention_forced_total{stream}` counts the cuts.
- **What fits depends on the ratio.** A stream of share `s` of the cap has `s` of the cap
  copied each time the log turns over, while the node takes in `1 - s` of it: the copies
  fit while `s <= copy_ratio / (1 + copy_ratio)`: half the cap at 1, a third at 0.5, a
  fifth at 0.25, with no margin at the bound. The start-up warning goes by that share. That
  streams under it are not cut is observed (the model's cases at a ratio of 1, a quarter of
  the cap, through a restart; the node tests), not proved for every mix of streams.
- **Each node cuts by its own credit**, so the copies of a stream differ more than they do
  already. A cut raises the log's floor, so repair does not bring the batches back.

Not built: copies in segments of their own and a drop of the emptiest segment, which would
remove the rewriting and so the trade. A capped log drops only its oldest segments: the storage
log's drop from the middle, which nothing used, was deleted (leader0#311).
[proposals/node-scale-up.md](proposals/node-scale-up.md) proposes it.

1. Each stream's own retention runs first: it forgets the stream's oldest batches, oldest first
   by (append time, sequence, LSN), logically (`Store::trim_stream`).
2. The node takes the segments its cap (and age limit) drops, absorbed ones only, and as many
   more as the copies need room for: after the copy and the drop the log is within the cap.
3. What a stream with a retention of its own still retains in those segments is copied: read
   from the old segment, appended at the head as it was (`Wal::copy`: key, sequence range,
   checksum, append time and payload unchanged, so only the LSN changes), in groups of at most
   4 MiB, each its own write to the log. Appends go on between the groups: a group is a job
   of the WAL thread like any commit group, taken after the appends queued before it, and the
   next is sent only when it is written. An append waits for at most one of them (measured:
   15 ms a group, `private:results/copy-forward.md`).
4. The store takes each copy in place of its batch (`Store::moved`): the old record is never
   served again, and the copy is in RAM until its segment is sealed and absorbed.
5. The node syncs the log (write caching: the copies were not synced yet) and only then drops
   the segments, and the store forgets what went with them.

What a pass does under the store's lock, which every append takes, does not grow with what a
segment holds (an earlier change: at a capped log each pass stopped appends for as long as it took to
move a segment's batches out of RAM, to read the index runs of what streams retain in the
dropped segment, and to read every log's run again before the drop: 0.1 to 0.25 s each at
512 MiB segments of 373k batches). The index runs are read without the lock, a log's at a time,
and filtered under it (`Store::retained`, `Store::vacate`); the batches leave RAM a slice at a
time (`Store::absorb`). Measured after it: the longest wait for the lock in a pass is 20 to
40 ms (`private:results/copy-forward.md`).

What an operator can size. A log's run in one segment is still filtered in one hold (no I/O).
A roll hands the sealed segment's index to a thread of its own (`leader0-seal`), and appends go
on while it is written, at the preallocator's pace; until it is published the segment is read
from RAM. A roll that comes before the last one's index is written waits for it. The filter's
hold and the index's writing both grow with the records a segment holds, so a smaller `segment_size`
bounds them (the copies of a pass do not: they are written in 4 MiB groups whatever the segment).
`leader0_append_seconds` shows an append's wait, `leader0_retention_seconds` the pass, and
`leader0_retention_copied_bytes_total` what it copied.

What an append waits for in the node, when the disk is not it: `leader0_lock_wait_seconds{lock}`
is a histogram of the waits for the `store`'s lock (its index, which every append takes), the
`dedup` window's (only with `dedup_window_ms`) and the `compacted` streams' (a lock each, counted
together; an append to any other stream takes none, whoever walks the readers' positions).
`leader0_lock_hold_max_seconds{lock,caller}` is the longest that each place in the code (file and
line) held one since the last scrape, if a millisecond or more. A scrape takes the holds it reads:
with two scrapers each sees those since the other's, and one cut short takes them with it. A wait
under 0.5 ms counts in the first bucket, as no wait does; the histogram's sum tells them apart.

Streams without a retention of their own keep what the node cap leaves, as before. A compacted
stream is not copied: it keeps its newest value per key in its snapshot, as before. The node's
age limit (`retention_ms`) stays a ceiling: nothing older is copied.

**Identity.** A copy is the same batch: identity `(stream, writer, epoch, first_seq)`, bytes and
append time. Cursors, `read_cursor`, `cursor_at`, the event-time read, `has`/`get`, frontiers and
repair key on identity and sequence and answer as before (`store::tests::a_batch_copied_forward_answers_every_query_as_before`).
Peers see the same frontiers and bytes, so repair fetches nothing. A live feed drops a batch below
its log's next sequence, so it never pushes a copy again; a replay delivers each batch once
(`a_batch_copied_forward_is_not_new_to_feeds_or_peers`). A stream trims oldest first by append
time, which a copy keeps, so a copy does not outlive the batches logged after it. Append times
never go back (the WAL stamps the later of now and the newest time it gave, seeded from the log),
so a clock stepped back does not put a new batch below a stream's trim floor. A cursor read
holds a log's batches that a copy put ahead of their predecessor, and a seek by time takes each
log's lowest sequence logged at or after the time.

**Crash safety.** The old record stays until the copy is on stable storage: the copy is appended
through the log like any group (fsynced, or under write caching synced before the drop), and the
segment is dropped only after that. A crash before the sync leaves the old record (and maybe the
copy); one after the manifest names the drop leaves the copy. Recovery keeps the first of two
records of one identity with the same checksum, so a batch logged twice is kept once, and the
next pass copies it again and drops the old segment. What a stream's own retention forgot stays
forgotten across a restart: a copy of it can outlive the segments of its next batches, so each
stream's floor (append time, sequence, LSN) is written to `<data_dir>/floors` (format `PCF1`,
CRC-32C; a temporary file, fsynced, renamed, then the directory) before a pass drops segments,
and restored when the node opens (`a_restart_does_not_bring_back_what_a_stream_s_retention_forgot`).
The streams' floors are now in their summaries (the checkpoint before the drop writes them); the
`floors` file is no longer read, and a rebuild beside one is refused, naming it
(`a_rebuild_beside_a_floors_file_is_refused_naming_it`). Tests: `a_crash_anywhere_between_copy_and_delete_keeps_every_retained_batch_once`
(storage failpoints at the copy's fsync, the sync before the drop, before and after the manifest
write).

**Bounds.** Copying never takes the log past the cap: the node drops as many segments as the
copies need room for (a group's bytes plus a segment header per group, at most). If what streams
retain exceeds the cap, the cap wins: it cuts the oldest batches of the stream furthest over its
share (the cap divided equally among the streams with a retention of their own: the one retaining
the most bytes, down to the next one, then both), counted in
`leader0_retention_forced_total{stream}`. A sealed segment not absorbed yet (it holds a batch not
marked durable yet) waits a pass; its bytes take no room from the copies, so the log can be over
the cap by them for that pass, but nothing retained is cut for them. A retained record that does
not read back (a checksum failure) goes with its segment, logged, as before copying: the pass
goes on and the cap keeps dropping. Copy volume per pass is at most what streams retain in
the dropped segments, written in groups of at most 4 MiB, so no write holds the log longer than
an ordinary group. Steady state, a retained batch is copied once per turnover of the log: copy
volume is about what streams retain beyond the newest segments per cap's worth written. Metrics:
`leader0_retention_copied_bytes_total`, `leader0_retention_copied_batches_total`,
`leader0_log_bytes`.

RAM: the copies of a pass stay in RAM as the active segment's batches do, until absorbed; the
old records' LSNs are held until their segment is dropped (the same pass).

**One event's read.** Nodes trim one by one, each by its own clock and bytes, so what one has let go
another may still hold. `MeshClient::read_event` (`ClientExt::event`, and `Control::ReadEvent`
through the gateway) asks the nodes in turn and gives the event if one answers with it in time. If
none does, the answer is the one that says most: a refusal (the event is damaged or larger than a
frame, or the node cannot say: an error the reader can retry), then "gone", then that a node lacks
it. "Gone" means that a node's retention took it and no node that answered holds it.

"In time" is the client's timeout, and through the gateway two thirds of it (the tenant's own client
is waiting), from the start of the read. With nothing said by then, the first answer after it is
taken. So a node that is down, slower than that, or not asked yet behind such nodes is not told
apart from one that trimmed: if it alone still holds the event, the reader hears "gone" where
another node trimmed it, an error where the others lack it, and gets the event once that node
answers in time.

## Stream classes: retention for streams no config names

A stream per session cannot be named in a node's config. A `streams` key ending in `*` is a
**class**: it configures every stream whose name starts with what is before the `*`
(`"acme/*": {"retention_ms": 2592000000}` is every stream named `acme/...`). One function decides
(`NodeConfig::stream`): a stream's own entry, else the class with the longest prefix it starts
with, else none. No class covers a stream named `__...` (the node's own, such as reader
positions). A class cannot be `compacted` (a compacted stream's newest values are kept in RAM
per configured name): the node refuses to open.

A class may have millions of streams, most of them idle on disk, so nothing walks them:

| When | What is trimmed |
|---|---|
| Every retention pass | The streams in RAM (`Store::streams_in_ram`). A stream grows only by appends, which put it in RAM, so every stream over its bytes is among them |
| When the node starts | The streams its replay loaded, before the start's checkpoint covers them (`Node::open`). After that checkpoint a restart replays nothing of them, so one left over its bytes would sit on disk, out of every pass's sight, until it is read or written (a counterexample of `props_cleaner`: a crash between a start and its first pass's checkpoint) |
| Before a read is served (`Node::expire`: a cursor read, a seek, the event-time read, a fetch of one log or by batch ids, a live feed of one stream) | That stream, loaded if it was idle, to its bytes and its age limit. Nothing past a stream's age limit is served, whether a pass saw it or not. This holds for a stream named in the config too |
| Before the node cap drops a segment (`Node::class_streams`) | The class streams with batches in that segment, which its index names. What they still retain is copied forward like a named stream's |

A trim with nothing to forget reads no index and walks no batches (`Store::trim_stream`): the
stream's bytes, the oldest each absorbed segment still holds of it (where the last trim
stopped) and a bound on the oldest of its batches in RAM are kept, so a read pays for expiry
only when something expired. It does take the store's lock once more than before.

A read's trim runs on the reader's task, so it can forget a batch between the cleaner's check
that the batch is still retained and the end of its copy's write. The store takes such a copy as
a record it never serves (`Store::moved`; `Cleaner` (`crates/models/src/store.rs`)), where it used to require
the batch to be there.

Limits.
- **Size the node cap above what the classes retain.** A named stream over the cap is an
  operator's choice; a class gets there by its tenants writing. When streams retain more than
  the cap, the cap wins as before, cutting the stream furthest over its share, but then every
  pass takes every absorbed segment, loads every class stream in them, cuts in a loop that is
  quadratic in the streams being cut, and rewrites what is left. Nothing limits what a class
  holds in all (a per-class quota is not built): watch `leader0_retention_forced_total`.
- The cleaner reads the whole index of each segment it is about to drop for the class streams
  in it, and loads each of them (about 1.6 KB of RAM until the pass ends). `leader0_retention_forced_total` counts a class's cuts under the class's key, one
series however many streams it has.

Tests: `node::props_classes` (the lookup against the rule; every read of an idle stream past its
age limit; a pass that loads no idle stream; the metric), `node::props_cleaner` rerun with the
streams' retention from classes, `store::model_trim` (a trim against a reference, and asked
again it reads nothing), `store::tests::a_trim_with_nothing_to_forget_reads_no_index`,
`a_batch_forgotten_while_its_copy_was_being_written_is_never_served_and_holds_nothing_up`, and
`features/storage.feature` (3 nodes, a class stream through the node cap).

## Deleting a stream

`Control::Delete {stream}` (`Client::delete`) deletes every writer log of the stream there is, on
every node, for good. It needs a token that may write the stream. The design was model-checked
before it was built (`Delete` (`crates/models/src/mesh_a.rs`)), and three of its rules are there because the model
found what goes wrong without them.

**A delete is an epoch floor.** A writer log is `(stream, writer, epoch)`. Deleting a stream sets
its floor: every writer log of it with a lower epoch is deleted, on a node that was down during
the delete too. A list of what to delete could not say that: a node that was down holds logs
nobody listed. A writer whose epoch is at or above the floor writes a new stream of the same
name; one below it is refused.

**The floor** (`Node::delete_stream`, `delete_floor`) is just above every epoch that enough
nodes hold of the stream for one of them to hold any batch acknowledged on two (2 of 3;
frontiers outlive their batches, so a log deleted before still counts), and no lower than the
floor the stream already has. A node that cannot ask that many refuses the delete. The delete
returns the floor; 0 means no node asked holds anything of the stream, and nothing was deleted.
The floor does not come from a clock: an epoch is its writer's choice (the SDK takes its clock
in nanoseconds, the harness milliseconds, a counter works as well), and a floor at the node's
clock would shut out every writer with lower epochs for good, and every new one for as long as
the node's clock is ahead of the writer's.

**It replicates as a record.** The delete is an event of the node's own stream `__floors`
(`store::FLOORS`: a version byte, the epoch, then the stream's name), replicated and repaired
like any batch. The delete returns once each node the accepting node replicates to (one per
failure domain) has applied it (a reader asks any node, and one a moment behind would still
serve the stream); with one of them down, once a majority has, and repair brings the rest
along. Two of the stream's nodes (its one node, if it has one) must have it by each list of nodes
the accepting node goes by at that moment: the list now, one taken while the record was on its
way, and those since it last settled. A delete that one of them leaves short is an error, though
its record is stored and may still take effect (`Control::Delete` sent again deletes a writer that
started since, too: below). Only nodes write `__` streams: a client's append to one is refused (`Node::handle`), so a
floor is only ever what `Control::Delete` computed. Each node applies it when the record becomes
durable there (`Inner::settle`, under the lock the record is indexed under):

| Rule | Where | Without it (the model's counterexample) |
|---|---|---|
| Forget what the node holds of the logs below the floor: batches in RAM, in absorbed segments, of a stream out of RAM | `Inner::set_floor` | |
| Refuse a batch below the floor when it is handed to the node: a client's retry, a replica, a repair (`Reserve::Expired`) | `Store::reserve` | the client is not told (`MC_delete_norefuse` with the next rule also off: a peer that was down hands the stream back) |
| Drop a batch below the floor when it becomes durable: one reserved before the floor arrived | `Inner::settle` | `MC_delete_norecheck`: the batch is indexed after its log was deleted |
| A restart settles what it replays as when it became durable; the floor is in the stream's summary with its totals, so a restart finds both or neither | `Store::open`, `StreamSum::epoch_floor` | `MC_delete_noreapply`: the log brings the batches back |
| A batch that replaces another under its identity (repair) is settled like any other | `Store::replace` | `MC_delete_noresettle`: the replacement, written across the delete, is indexed |
| A start applies again the delete records the log still holds | `Store::reapply_floors` | a node that stored a record and did not apply it (its stream's summary did not read; a node of a version before deletes) serves the stream for good: the record is below its checkpoint |

**What the node keeps outside the log goes too** (`Node::forget_deleted`, when the record becomes
durable and at a start): a compacted stream's newest values from the deleted writer logs (in RAM
and in its snapshot), and the stream's dedup ids, so an event of the new stream of the name is
not dropped as a duplicate of a deleted one.

Nothing below a floor is served, by rule, not by a list of what was forgotten: `Inner::run` (reads
of absorbed segments), `Inner::live` and `Store::tail` (a stream out of RAM: from its summary)
check the stream's floor.

A deleted stream costs its summary on disk (the floor, and its logs' frontiers) and nothing in
RAM once idle. The summary's format is version 3 (now 12); a summary of version 2 or 3, which no
release kept since writes, is refused naming its format (`summary::OLDEST`). A node rewrites a
summary only when its stream changes, so a data directory from before an earlier change can still hold
dormant streams' summaries of 2 or 3: each is refused when its stream is read, and a walk of
every summary (repair's inventory, retention's cut) visits the rest and logs each it passed
over (`Db::each`). What each stream gets on its own (its upload, archive, export and hand-off)
goes on for the streams that read; the pass's error names those that do not, and the node looks
again (`store::Unread`), never settling under a list till it has read them all. What needs every
stream at once (a backup, the owned copies a settle pulls) is refused. Remove `streams.redb` before upgrading such a node: the start rebuilds
every summary from the log in the current format. (From format 11 on, `streams.redb` also holds
the owned streams' fences and a cluster's adopted list, which no log rebuilds: a node with
either is replaced empty instead, and a rebuild that finds owner logs is refused.)

Limits.
- **Bytes stay on disk until their segments are dropped** (the node cap or age limit): a delete
  is logical, like a retention trim. Nothing of them is served or copied forward.
- **A node away longer than its peers keep the delete's record** (the log's retention) does not
  learn of it from repair, and goes on serving what it holds of the stream. Its peers refuse
  what it offers. Replace such a node empty.
- **A node rebuilt from its log, or a new one**, knows the floors whose records the log still
  holds, and no older one: it would take a deleted writer log back from a node of the kind
  above. Its peers never serve it.
- **After a disk loss**, the nodes asked may not hold an acknowledged batch's log, and the floor
  can fall below it (`MC_delete_lostdisk_acked`), as `Client::end` can be short then.
- **A batch acknowledged on one node alone** (`copies` 1), of a writer no other node has seen,
  on a node that is down during the delete, is not covered: its epoch is not below the floor.
- **A writer in flight during the delete** whose epoch no node asked has seen yet writes the new
  stream, not the deleted one.
- **Readers' positions in the deleted stream stay** (`__positions`): they name writer logs that
  no longer exist, and cost their bytes until positions expire with the stream's age limit
  ("Metrics and positions that do not grow with the sessions"; never, without one).
- **A node whose summary of the stream does not read** (a failing disk) does not apply the
  delete, and says so in its log: a floor written without the summary would lose the stream's
  logs. An index that does not read leaves its batches' bytes counted until the segment is
  dropped; nothing of them is served.
- A writer log with the last epoch (`u64::MAX`) cannot be deleted, and after a delete of one
  with the epoch before it no writer can use the name (every epoch is below the floor). A
  node refuses a client's batch under the last epoch (`client_refuses`), so only
  a log written before that refusal can hold one. The
  node's own `__` streams cannot be deleted.
- An event of `__floors` with a version this node does not know deletes nothing here, and is
  logged: upgrade every node before a newer one writes a newer version.
- The Go client has no `Delete` yet.
- **A delete goes to one node at most** (`MeshClient::once`: the frames gateway, the Rust SDK,
  a node passing it on; `deletes/Asked`, rule Once). Applied again after its answer was lost,
  it would also delete a writer that started in between. A node that was sent it and did not
  answer makes its outcome unknown; `Control::Floor` (the SDK's `deleted_below`) says whether
  it took effect: the stream's floor rose since before it was sent. The Rust SDK asks it of
  another node itself. The node may apply it later (it was slow, not gone).

Tests: `store::model_delete` (against a reference, through the floors' stream, with streams
leaving RAM and restarts), `store::model_dormant` (deletes on the twin stores),
`summary::props` (version 4 still reads, 2 and 3 are refused), `node::props_delete` (the floor; one node, a restart, a
scoped token), and `props_delete` in `tests/cluster.rs` (3 nodes over TCP: a node down during
the delete, a node alone).

## Tenants: scoped tokens

A node knows three kinds of token (`NodeConfig`):

| Token | Config | Its holder |
|---|---|---|
| Unscoped | `token` | Any request a client can make, on every stream. Peers present it too unless a peers' token is set |
| Peers' | `peer_token` | A peer: it replicates and repairs. Set it wherever scoped tokens are given out, so the unscoped token no longer makes a peer |
| Scoped | `tokens: [{token, prefixes, read, write}]` | A tenant: it reads, writes or both, only streams whose name starts with one of its prefixes |

A connection's `Hello` decides who it is for good (`Node::authenticate`): a `node_id` with the
peers' token is a peer; without one, the unscoped token or a scoped one is a client. Every
configured token is compared, each without stopping at the first byte that differs, so a miss
takes as long as a hit (a token's length is not hidden).

A config that would not confine a token is refused when the node opens, so its mistakes fail
closed: an empty token (anyone's), a peers' token that is the clients', scoped tokens without a
peers' token (the unscoped token would make a peer), a scoped token that is empty or another
token, an empty prefix (every stream: that is the unscoped token), and a field of a token
mistyped (`"writes": false` is not a token that reads and writes). A prefix is a prefix of
bytes: `"acme"` also reaches `acmecorp/...`, so end it with the separator (`"acme/"`).

What a request needs is decided in one place (`need`, `Node::allow`), where requests enter
(`Node::handle`, `Node::push_loop`, `Node::many_feed`):

| Request | Needs |
|---|---|
| Append | to write the batch's stream. A refusal is a `Rejected` ack before any side effect, so the client does not retry it on the other nodes |
| Cursor read, seek, event-time read, a log's batches, latest values, a group's position and its commit, a live feed of one stream | to read that stream |
| Status, repair, a fetch by batch ids, a peer's inventory | the unscoped token or a peer |
| Replicate | a peer (as before) |

A scoped token never reaches the node's own `__` streams (reader positions), whatever its
prefixes. Reader groups are scoped by the stream they are on: a group's name is not a secret.

**A commit is a write a reader makes.** A token that may only read still commits its position,
and a position is durable, replicated, kept in RAM on every node and removed by no retention.
So a commit is bounded: a group's name is 1 to 255 bytes with no NUL, a position is at most
1 MiB encoded, and a scoped token's position names only writer logs its stream has on the node
(it holds no more than the stream's writers put there; a stream nobody wrote takes no commit).
These are checked before the commit takes its number in the node's log, so a refused commit
leaves no sequence nobody wrote. The number of groups on a stream is bounded by time where the
stream has an age limit: a position older than that expires ("Metrics and positions that do not
grow with the sessions", below). On a stream without one, nothing removes a group nobody reads
with any more.

**`/metrics` is not behind a token.** It is plain HTTP on its own port (`listen_metrics`) and
names reader groups and streams with their lag (per class, for a class's streams): bind it where
only the operator's scraper reaches. Names are a client's to choose, so they are escaped as
label values (`label`): a quote or a newline in a group's name stays inside its label.

A connection carries at most 1024 live feeds (`MAX_FEEDS_PER_CONN`): a feed is a task that walks
the node's log for as long as the connection lives, and the next one is refused.

Not built here: tokens issued, expired or revoked without a restart (they are static config);
a tenant's keys are ("The control plane" below). Quotas and TLS are described below (a tenant's quota; "TLS").

Tests: `node::props_tokens` (the scope rule as a property; every request kind's need; who a
connection is, with and without a peers' token; each way in, inside and outside a scope) and
`props_tokens` in `tests/cluster.rs` (3 nodes over TCP; the feeds a connection carries), and
`features/tokens.feature` (real node processes: a tenant within its prefix through a node's
restart, and refused everything outside it).

### Suspending a prefix's writes

An operator who copies a prefix's streams, or compares or repairs them, needs them to stand still.
`leader0-node suspend --cluster cluster.json --prefix a/` (more than one `--prefix`, all of them at
once) commits it to the control plane's log (`Command::Suspend`), and ends once **every** node has
said that it goes by it and has answered each request it took before. `--reads` suspends the
streams' reads too, and ends their open feeds. `leader0-node resume --prefix a/` lifts it, and
ends once that is committed: a node hears of it a moment later, one that is down as it is back, and
answers "ask again later" until then. The Suspend model (`crates/models/src/suspend.rs`) has a switch for each rule here.

- **What a client sees.** An append is answered `Unknown`, which a client sends again, and any
  other request with an error, "is suspended: ask again later". A reader's commit of its position
  and an owner's claim are writes. A tenant's audit records, the nodes' repair, retention and the
  upload to the object store go on.
- **A tenant that is suspended whole stands still, its keys and class too.** While a suspension
  holds the prefix `<tenant>/`, the control plane refuses every command about that tenant, or one
  revoked after an operator read its keys to take them to another cluster would be good there. The
  run that suspended it changes it with `Command::Under { token, command }`, taken under that run's
  suspension only (the Frozen model, `crates/models/src/frozen.rs`). It is recorded in no audit
  stream: the tenant's own is brought with it, whose numbers a record written here would take, and
  `Command::Audited` says how far that goes. Audit records already on their way are still written. (Core has no tenants: an edition's.)
- **A run has a number**, `--token` (the time in milliseconds unless given): a command of a lower
  one than a prefix has seen is refused, so one that an operator's lost command line sent and
  that arrives late lifts nothing. Within a run a prefix goes only onward, writes, reads,
  lifted: to suspend it again is a new run. An operator who does not know whether a command took runs it
  again with the token it printed. One who does not know how far a run got goes on from it with
  `suspend --take`: what is suspended stays so under the new run's token, which ends what the lost
  run may still send, and a prefix that it had lifted is not suspended again (the command says so).
- **It holds across restarts.** A node has what it goes by on disk before it says so. Started
  again, and until it has confirmed its copy, it refuses what its own log had suspended. One whose
  control directory was found empty refuses every stream until it has a copy, unless most nodes say
  that they know of no log: a first start. (So a cluster that loses most nodes' control directories
  at once, and hears none of the others, is taken for a new one.)
- **Every node is waited for, first and last.** Before it suspends anything the command asks every
  node whether it knows of suspensions: a node of a version before them cannot read one in the
  control plane's log, and takes nothing after it. A node that is down may hold a write it took. One that is gone for good
  leaves the list first (a step of releases up to 0.10; a cell has none: docs/runbooks/replace-a-node.md).
- **The nodes may still level out after it.** An append is answered at its `target_copies`, and
  its other copies come after; so do an owner's, and a delete's at a node that missed it. A batch
  that a node logged, and answered `Unknown` for want of copies, is copied by repair later. So
  compare what the streams hold and not one node's copy, and expect a batch that its writer was
  told is of unknown outcome.
- **A reader that takes nothing** holds up `--reads`, and not a suspension of writes alone, until
  its connection's `write_timeout_ms`. A feed of several streams ends when one of them is
  suspended; opened again, it says which it is refused.

Limits: 4,096 prefixes of 256 bytes, those lifted since counted too (the token each has seen
stays). A cluster with no control plane has none of this. A snapshot that holds a suspension is of
format 9, which the release before refuses by name; one that never had any is as before.

### Copying a prefix into another cluster

Releases up to 0.10 had `leader0-node copy`. A cell has none, and none will be built: there is no
data of an earlier release to move, and an old data directory is refused by name
([SIMPLIFICATION.md](SIMPLIFICATION.md), "One engine").

## The audit log: what was done to a tenant, in its own stream

Off until configured (`audit: true`, with `control: true`, on every node). Each command of
the control plane about a tenant (`create_tenant`, `issue_key`, `revoke_key`, `set_class`
(its retention and other rules, rate and quota), `delete_tenant`) and each delete of one of its
streams (`stream_deleted`) is recorded once, unless it is a run's that has the tenant suspended
(`Command::Under`, above), in the stream `<tenant>/_audit`, in the order the
cluster took them. The tenant reads it with its keys like any of its streams. Nobody writes or
deletes it but the cluster: an append to it from a client, a scoped token, a key or the
unscoped token is rejected, a delete is `forbidden`. A record is one event, JSON: the command
as it was sent (a key's digest left out) and `at_ms`, the time the node that took it was asked
(its wall clock), which is also the event's time:

    {"op":"revoke_key","tenant":"acme","key":"k1","at_ms":1764150000000}

How (Audit (private:crates/models-private/src/control_tenants.rs), every rule switched off once by a config that must fail):

- **Outbox.** The node sends the command as `Logged { at_ms, command }`. Applying it applies
  the command and, if it applied, adds a record to the replicated state (`State::pending`), so
  a committed action has its record on a majority of disks, whoever then crashes; a command
  that is refused, or never committed, has none.
- **Same.** The record's sequence is the tenant's count of records when it was applied. Its
  batch is a function of the record alone (`control::audit_batch`: writer `audit`, the last
  epoch but one), so the batch identity makes every copy of it one: a record sent again is a
  duplicate. The epoch is above the delete floor a client's `<tenant>/_audit` left, written
  and deleted while the audit log was off (unless that client used one of the last two).
- **AckFirst.** The control plane's leader appends each pending record (`Node::drain_audit`,
  every 250 ms) and, once the append is acknowledged on two nodes, commits `Drained`, which
  takes it out of the state. A leader that crashes between the two, or is deposed, leaves it
  pending; the next leader sends the same batch again.
- **Skip.** Each tenant's records go in order, and one that cannot be stored now (its
  stream's nodes are down) holds up that tenant's alone until the next pass. One the store
  refuses for good (another batch under its identity, written before the audit log was on;
  a floor above it) is dropped: counted in `leader0_audit_dropped_total`, logged as an error,
  and drained, never retried in front of the others. The first version went in order over
  every tenant and stopped at such a record, so all records waited behind it
  (`MC_audit_wedged`).
- A delete is recorded before it is done: one that then fails is recorded as asked, and its
  retry again. Every delete of a name shaped as a tenant's (`<id>/...`) is sent to the log,
  which says whether the tenant exists: the node's copy, confirmed every few seconds, may not
  hold a tenant created just before (a delete sent then went unrecorded), and a delete of no
  tenant's stream is done with no record.
- At most 1,000 records of a tenant are pending (`control::MAX_PENDING`). Past it the leader
  cannot reach that tenant's audit stream's nodes, and the tenant's recorded commands are
  refused ("the audit log is behind") rather than taken without their record; other tenants'
  go on, and so do commands that are not recorded (a drain). The audit record is appended at
  as many copies as the stream's placement holds (one, for a tenant kept on one copy), and
  only a conflict (other bytes under its identity, a floor or retention past it) drops it; a
  rejected append waits.
  `leader0_audit_pending` says how many wait.
- The audit stream is kept by its tenant's class (its age limit), as plain events, never
  packed.

What it does not see. Operators' access to production as far as a node sees it is the
control-plane commands and deletes above: the node cannot tell an operator's unscoped token
from a gateway's, which carries every tenant's reads and appends, so neither's reads or
appends are recorded. Naming operators (a token each, recorded by name) and recording their
reads is not built. Nor is what an operator does to a tenant under a suspension of their own
(`Command::Under`: the cluster's unscoped token alone may send it). A client cannot send `Logged`, `Drained` or `StreamDeleted` itself (`not a
command about a tenant`). Upgrading: turn `audit` on only once every node runs a release that
has it (an older node does not know the new commands, and stops applying the log). The
control plane's snapshot formats are cumulative (a reader of one reads every one before it)
and a state is written in the lowest that holds it: 2 with neither a list nor anything of the
audit log, byte for byte as before both; 3 with a list alone (`Command::Replace`); 4 once it
holds an audit record or a tenant's count of them. A node of a release before 4 refuses a
format-4 snapshot loudly, and does not misread it.

Not built: a deleted tenant's `_audit` stream is kept for good (its id is never reused, and
nobody may delete it while the audit log is on); a static class of the config file that
matches `<tenant>/_audit` is the stream's class, with the rules it says; the Audit model lets
any node drain, the code drains on the leader (a narrower case of the same steps).

## Metrics and positions that do not grow with the sessions

With a stream per session, anything kept or exported per stream grows for as long as the node
runs. Three things did: a metric series per reader group and stream, a reader's position per
group and stream, and nothing said who wrote how much.

**Readers, per class** (`Node::metrics`). A position on a class's stream is counted under the
class: `leader0_class_positions{stream="acme/*"}` and `leader0_class_lag_events{stream="acme/*"}`,
one series each however many streams and groups the class has. The lag is that of the class's
streams in RAM: a scrape loads no stream from disk, and an idle stream's readers are either
caught up or will show when it is next written or read. A stream the config names keeps
`leader0_group_lag_events{group,stream}` and `leader0_group_commit_age_seconds`, as
a Kafka deployment's alerts expect, and so does a stream no config covers: a deployment with
sessions gives them a class (`"*"` covers every stream).

**Traffic, per token.** `leader0_token_{appends,append_bytes}_total`, labelled with the token's
prefixes (`token="acme/"`; the unscoped token is `token="*"`), never the token: it is a secret,
and `/metrics` is not behind one. Tokens with the same prefixes count together, as two tokens of
one tenant do during a rotation. `appends` counts the appends a token is acknowledged and
`append_bytes` their batches' bytes, as the old engine did (`serve`'s `ack`, on a successful
ack): one refused, over its share or its rate or by the leader, is never acknowledged and is not
counted here, and one sent again and acknowledged again (a duplicate) is. An owner's appends (an
owned stream's) are not in either, as they were not in the old engine's. A peer's writes are the cluster's own and are
counted under no token. These are per node: a tenant's total is the sum over nodes. (The old
engine counted `requests`, `sent_bytes` and `refused` too; the cell does not yet:
docs/SIMPLIFICATION.md section 4.)

**What retention and deletes did.** `leader0_retention_trimmed_batches_total{stream}` counts the
batches a stream's own retention forgot, under its config key (its name, or its class), and
`leader0_stream_deletes_total` the deletes this node accepted that deleted something.

**A position expires with its stream's age limit** (`Node::expire_positions`, every retention
pass). A position older than the limit points at nothing the stream still holds, since
everything at or before it has expired, so a reader that comes back with it reads what a reader
without a position reads. The position is dropped from RAM and from the next snapshot; each
node does so by the commit's own time, so they agree without a record. A restart may replay an
expired position from the log, and the next pass drops it again. Kept: positions on streams
without an age limit, and positions from a snapshot of the format before commit times.

Limits.
- A scrape still visits every position the node holds (a prefix match each); the series are
  bounded, the work is by positions (`Limitation:` in the code).
- A stream no class covers and no config names keeps a series per group, and its positions do
  not expire.
- The counters are since the node started, per node. A cluster-wide total, and a bill, are the
  gateway's (plan item C4).

Tests: `node::props_metrics` (the series of a scrape against the rule spelled out, as a
property; position expiry against a reference through restarts; a scrape that loads no stream;
each token's counters; trims and deletes), `node::model_node::a_tenant_s_appends_are_counted_under_its_tokens_prefixes`
on the cell (a scoped token's appends under its prefixes, two tokens with the same prefixes
together, the unscoped token's under `*`, and no token in the page) and `features/metrics.feature`
(real node processes: as many series at 25 sessions as at 5, a tenant's traffic under its prefix
on each node, a position gone from every node after its stream's age limit and after a restart).

## Fair shares: an append rate per token

One log and one group commit per node means one tenant's burst is every tenant's latency
(`private:results/session-log.md`, "Neighbours"). A token may carry `append_bytes_per_s`.

**The limit** (`Limiter`, in `Node::handle` before anything is stored) is the generic cell rate
algorithm: one number per token, the time at which the bytes it has been admitted are paid for
at its rate. An append goes ahead at that time and adds its own bytes' time to it. Time the
token did not use counts as credit, up to one second's worth (`LIMIT_BURST_NS`), so a token
within its rate never waits, however it cuts its bytes into batches.

**Over its rate, an append waits** for its turn: its ack is later, which is what slows a writer
that sends one batch after another. An append that would wait longer than half a second
(`LIMIT_MAX_WAIT_NS`, under a client's RPC timeout) is refused before any side effect and
charged nothing, with the answer a client already retries (`Unknown`, no copy): the SDK's and
the mesh client's retry loops need no change. What a token can have waiting on a node is so
bounded by half a second of its rate.

**It shows** in `/metrics`: `leader0_token_rate_wait_microseconds_total` and
`leader0_token_over_rate_total`, under the token's prefixes.

Limits.
- **One counter for the cluster** (`Node::admit_rate`, modelled in
  `private:crates/models-private/src/rate.rs`). A rate's counter is one node's: the first that answers of the
  cluster's list, sorted by id and turned by a digest of the token (a key's tenant: its
  prefix). The node an append reaches asks that one (`Control::Admit`, the cluster's and the
  peers' tokens only), which counts it and asks no other; so do the gateways, for their
  tokens and keys (`gateway::Keys::admit`). A tenant through any number of gateways and
  nodes gets its one rate. The tolerance: each fault (the counting node down, or back)
  starts a new counter, which grants one more burst (a second of the rate); a node that is
  up but does not answer in time, a partition, or nodes on different lists while a list
  changes, split the count among as many counters, each at the rate, until they agree again
  (within an RPC timeout of the node answering, or a list's round). A rate that changes
  keeps what was counted. Cost: one RPC to the counting node for each rate-limited append
  that does not reach it first, and while that node does not answer, its RPC timeout on
  each. A gateway that no node answers (every node down, or none of a version with
  `Control::Admit`: upgrade the nodes before the gateways) counts alone, as before.
- **A rate bounds bytes, not what one batch costs the others.** A single large batch still
  holds the node's group commit while it is written; `private:results/session-log.md` has what a rate
  buys beside 1 MiB and 4 MiB events. Smaller batches (plan item A4 splits large events) are
  what bounds that.
- Reads and live feeds are not limited, nor is the unscoped token or a peer.
- Rates are static config, as tokens are.

Tests: `leader0_wire::serve::model_limiter` and the cluster's `model_limiter` (properties: what is admitted keeps to the rate plus one burst over
every stretch, a refusal charges nothing, a writer at its rate never waits; on a node, a token
over its rate waits, then is refused and stores nothing, while a token without a rate is held by
none) and `features/limits.feature` (real node processes: a tenant slowed, refused and retried
without losing an append; a writer without a limit beside it).

## TLS

Tokens and every event cross the network between clients and nodes and between nodes. With
`tls` in a node's config (`cert`, `key`, `ca`: PEM files) the node's listener accepts only TLS
and the node dials its peers with it; addresses say so (`tls://host:port`), in `peers` and in
what a client is given. It is rustls with the ring provider (`transport.rs`).

- **Who is checked.** The dialing side checks the server's certificate against the CAs it
  trusts (`transport::trust`: a node's `tls.ca`; a client's `trust_ca`, or `ca` in the CLI's
  `cluster.json`) and against the host in the address. Clients and peers are still known by
  their token, not by a certificate: TLS keeps the token and the events from the network, the
  token says who is asking.
- **All or nothing on a node.** A node with `tls` refuses to open with a `tcp://` peer, and one
  without it with a `tls://` peer: a mix would send the peers' token in the clear one way. A
  client that does not speak TLS gets no answer (the handshake fails and the connection
  closes); one that never finishes its handshake is dropped after 5 s.
- **A certificate is replaced without a restart.** Each handshake looks at the two files'
  modification times and loads the pair again when either changed (`Reloading`). A pair that
  does not load, or whose key is not the certificate's (one file replaced, the other not yet),
  leaves the pair it has serving, and says so in the log. Replace each file with a rename.

Limits.
- **Not a rolling change.** Turning TLS on changes every address in the cluster at once, as
  adopting `peer_token` does ("Upgrading").
- **One set of trusted CAs a process** (`Limitation:` in the code). A node's own `tls.ca`, and a
  client's, are read once: a new CA takes a restart (a new certificate under the same CA does
  not).
- **No client certificates**, and `/metrics` stays plain HTTP on its own port.
- **The Go client dials `tls://` too**.

Tests: `transport::props` (an address keeps its scheme, host and port, and nothing else
parses), `props_tls` in `tests/cluster.rs` (3 nodes over TLS replicate to each other and serve
a client that trusts the CA; a plain client, another CA and another name get nothing; a
certificate replaced on disk is served, half a pair or a damaged one is not; configs that
cannot hold are refused at the open) and `features/tls.feature` (real node processes:
replication, repair and a restart over TLS, a plain client refused, a certificate replaced
under a running cluster).

## Events larger than a batch

A batch is at most 8 MiB (`MAX_BATCH_BYTES` in `proto.rs`), and one that size holds the node's
group commit for tens of milliseconds while it is written. The broker's cap stays; the SDK cuts
large events instead (`clients/rust`, `Producer::set_chunked`, `Consumer::set_chunked`).

**A batch must fit a segment.** A batch is one record, and a record does not span segments:
a node refuses, before any side effect, a batch whose record (with the longer key of a
replacement) is larger than its `segment_size` less the 4 KiB header (`Wal::fits`), from a
client and from a peer, with `Rejected`, unless the node holds that batch already (stored
when `segment_size` was larger: a byte-identical retry is a duplicate). Size segments above 8 MiB and 8 KiB when clients may
send the largest batches (the default is 1 GiB). Before this the node queued such a batch and
the log refused it: the client was told `Unknown` and retried every node until its deadline,
the node that had claimed its dedup ids fenced itself and exited, and a peer that had
recorded those ids dropped the event from the client's retry as a duplicate and acknowledged
an empty batch (on three nodes, the release before: the 1.1 MB event was acknowledged on two
nodes that held 54 bytes of it; `features/single-node.feature` now checks the refusal on one
node).

- **On the wire and on disk, a large event is several events** of its writer log, in sequence,
  each at most 512 KiB (`CHUNK_BYTES`) with a one-byte tag in front: whole, first, middle or
  last chunk. The broker stores, replicates, repairs and trims them as any events. A chunked
  producer sends what it has buffered as batches of about 1 MiB, up to 128 (8 MiB) in flight.
- **A chunked consumer yields an event only whole**, with its first chunk's sequence and time.
  Chunks whose first it did not see are passed over (it started inside the event, or retention
  cut it), and an event with a chunk missing is dropped (a producer that died between two
  chunks never ends its event). It never joins the head of one event to the tail of another:
  chunks of one event have consecutive sequence numbers.
- **Its position is at an event's start.** `cursor` and `commit` give no later than the first
  chunk of an event not yet yielded, so a consumer that resumes reads that event from its
  start, and none twice.
- **Dedup.** To the nodes' dedup an event of several chunks is one event, stored whole or a
  duplicate, and one that spans batches (one over 1 MiB always does) is read whole once it is
  acknowledged (`ChunkedDedup`, `crates/models/src/chunked_dedup.rs`); one within a batch is as
  any event of the batch. Its last chunk alone carries a key, `chunked_key`: the
  event's id and a suffix. The batch that ends an event begun in an earlier batch is sent once
  every batch before it is acknowledged. An append refused inside an event drops the rest of the
  event from the producer's buffer; the caller, told of it, sends the event again. A duplicate
  loses its last chunk at the broker, and the consumer passes over the rest (a reader of parts,
  `set_deltas`, gets them and an `ABORT`).
- **Bounds.** A consumer holds one event per writer log in memory while it is being put
  together, at most 256 MiB (`MAX_EVENT_BYTES`); a larger one is passed over and reported as an
  error by the next `poll`, as is an event without a tag (the stream is not chunked).

Limits.
- **Opt-in, per stream, at both ends.** A consumer that is not chunked sees the tagged chunks
  as events; a chunked consumer on a stream that is not refuses its events. Nothing on the
  broker says which streams are chunked.
- **An event is not atomic on the broker**: its chunks are acknowledged batch by batch, and a
  reader sees it only when its last chunk is durable. Retention by bytes counts chunks.
- **Not for compacted streams** (a `put` is tagged and never cut: the newest value of a key
  is one event), and not in the Go client.
- **An event with a dedup id that spans batches costs a round trip more**: its end is not in
  flight beside any batch before it, so such events go one after another. Events without an id,
  and those within a batch, wait for nothing.
- **The SDKs of 0.9.0 and before key such events otherwise**: beside a newer one within the dedup
  window, an event of several chunks that both send is stored twice. So is one id used for two
  payloads, one of a single chunk and one of several. An id that ends in `\0chunked` may be
  another event's key: do not end ids so.
- **A chunked consumer skips an event it delivered**, as any consumer does: by its dedup id,
  within the window, at the event's last chunk. Only an event it has whole claims its id. A
  consumer of parts (`set_parts`) gets a second copy's parts as they come, then an abort in
  place of the last. Events keyed as an SDK of 0.9.0 keys them (the id on the first of several
  chunks) are not looked up: each copy is delivered.
- **A Rust consumer's position says what it missed** (`Missed`, `crates/wire/src/cursor.rs`): the
  events before it that the consumer passed over without having them whole (it began inside one,
  or the node it read had lost a part), by the sequence of their last chunk, and, for a consumer
  chunked or not, a floor where it went on past what retention took. A consumer that starts there
  takes every other event before it, in the window, for one delivered, and delivers a missed one
  from another copy (`ChunkedRead`, `crates/models/src/chunked_read.rs`, rules `missed` and
  `jumped`). An event the node it read had dropped as a duplicate is one of them, unless the
  consumer delivered another copy of it: the stored batch keeps the event's key (rule `dropped`).
  `commit` stores it; a caller that keeps `cursor` itself keeps `missed` beside it
  (`set_missed`), as an agent's `Checkpoint` does. The Go SDK's consumer, which puts no chunks
  back together, says the floor and the dropped ones, and reads all of it (`Missed`, `SetMissed`). A position names 8 events a writer log
  (`MISSED_MAX`), past which the floor rises over the lowest: an event below the floor may be
  delivered twice.
- The bytes of a 64 MiB event are in the producer's memory twice while it is sent (the
  caller's and the buffered chunks), and once in the consumer's.

Tests: `leader0-client`'s `props` (any events round-trip in chunks of any size; a reader from
anywhere yields whole events and resumes at an event's start; whatever chunks are missing, it
yields only events that were sent; the bound), `model_chunked_dedup` (two producers of the same
events, one stopped or refused anywhere: each event read whole, once), `model` (a 3-node cluster with a node down or
not: events of up to 3.5 MiB whole, once and in order, a duplicate dropped, a reader that
commits and resumes, a reader that is not chunked) and `features/large.feature` (real node
processes: a 64 MiB event through a node's restart; an event sent again under its dedup id).

## A live feed from a cursor

A reader that follows a session (a UI, a second device) opens a feed of the stream from its
own position (`Subscribe::cursor`, `MeshClient::tail`, `Node::cursor_feed`;
CursorFeed (crates/models/src/livefeed.rs)): it is sent what a cursor read from there gives, then every
batch after, per writer log in sequence.

- **It resumes anywhere.** A cursor is valid on every node, and the reader keeps its own
  (`Tail::cursor`: per writer log, the sequence after the last batch it took). A feed that
  ended with its connection or its node is opened again from there through any node:
  nothing twice, nothing missed. It is the only feed of one stream: a request without a
  cursor (the feed from the node's log, from its start or from now, which had no position a
  reader could come back with) is refused, saying so (`Subscribe::decode`, `PEER_PROTOCOL` 6).
  A reader from the start sends an empty cursor; from now, `MeshClient::end` (`Control::
  CursorAt` at `u64::MAX`).
- **It reads its stream, not the node's log.** Each round is one `Store::read_cursor`.
- **A parked feed is a map entry.** While its stream has nothing new the feed waits on the
  stream's own wake-up (`Store::watch`): an append to another stream does not wake it. The
  entry goes with the stream's last feed. A million parked tails cost a million entries and
  no work per append.
- **Woken when a batch can be read, not when it is durable.** A cursor read serves what lies
  below the node's contiguous point (every record before it durable). A batch that is
  durable behind another stream's record that is not yet cannot be read, and the record
  that then makes it readable is another stream's. So the stream's feeds are woken where the
  contiguous point passes one of its batches (`Inner::advance_contiguous`), and where
  retention moves its start (a reader behind a trim reads on from it). The feed registers
  for the wake-up before it reads. The model has a config for each rule turned off, and
  each fails.
- **Through any node.** A node that does not hold the stream carries the feed of one that
  does (`relay_feed`), as for the feed from the log. A token needs to read the stream.
- **Retention.** The stream's own retention is applied before each read, so a feed open for
  longer than the age limit serves nothing past it.

Limits.
- **One stream a feed.** A cursor names writer logs of one stream; with no stream named the
  request is refused.
- **The feed does not say when it has caught up.** A reader that must know asks for the
  stream's end (`Client::end`) and compares.
- **A feed on a node that is still repairing** sends what that node has, in order, and the
  rest as repair brings it: late, never out of order.
- **The SDK's `Consumer` still polls**; the feed is the mesh client's, the Rust SDK's
  `Client::tail` and the HTTP door's tail, and the Go client's `Tail`.
- **Nodes of a version before this** ignore the cursor and send a feed from now: upgrade
  nodes before clients use it.

Tests: `store::model_watch` (any order of writes, durable batches and trims of two streams:
a feed registered before a read is woken whenever the read would give more; the entry goes
with the last feed), `props_tail` in `crates/cluster/tests/cluster.rs` (a tail resumed on
another node misses and repeats nothing, gets nothing of another stream, and leaves nothing
behind; refused outside a token's prefix and without a stream; carried by nodes that do not
hold the stream), `CursorFeed` (`crates/models/src/livefeed.rs`) and `features/tail.feature` (real node
processes: the reader's node stopped under it).

## Listing streams

A tenant has a stream per session and may hold no other record of them. `Control::Streams`
(`MeshClient::streams`, `Client::streams`, `leader0-node streams --prefix`) answers with the
names of the streams under a prefix that hold something, in order, a page at a time
(`Node::streams`, `Store::streams`).

- **Any node answers for the cluster.** A stream is on some of the nodes, so the node that is
  asked asks every peer for the names it holds and merges the pages (`merge_pages`). A node
  that has more names than its page says nothing of the names after its last, so the merged
  page ends at the first such name: paging on from it passes over no stream and names none
  twice.
- **A stream is named while it holds a batch.** One that was deleted, one a node gave up
  (it is named by the nodes it moved to), and one whose every batch retention took are not
  named. Each candidate is looked at as a read of it would be: a stream idle on disk past
  its age limit is trimmed then (`Node::expire`), so nothing is named that cannot be read.
- **A token lists what it reads.** A scoped token needs to read the prefix it asks for: the
  prefix must start with one of its own, so it never names another tenant's streams, and
  never the nodes' own (`__...`), which are named only under a prefix that says so.
- **With nodes down, the list is whole or an error.** A batch is acknowledged on two nodes (on
  one, where its stream has one place), whatever the number its stream is placed on: a stream
  created while one of its three nodes was down is on the other two. So a list tolerates one
  silent node where streams have two places or more, and none where a class has one; with more
  silent the request is refused: a short list would read as "that session does not exist". While
  nodes go by different lists the silent ones are counted against the newest and the one before
  it, each by itself. A stream written only by a writer that asked for one copy (`copies` 1) may
  be missing from a list while the one node that holds it is silent.
- **While the list of nodes changes** a stream may be on nodes the newest list leaves out, until
  they have handed it off, and moves while the nodes are being asked. So each node that is asked
  also names the lists it goes by (the newest it adopted, and those since it last settled), the
  nodes of all of them are asked, and there are as many rounds as lists: a stream moves at most
  once for each list after the first, and a round misses it only if it moved meanwhile.
  Once more than one list was heard of, a node also names the list it last settled from: a node
  that was away, or is new, may pass over it, and the stream be on nodes it alone names. Those
  nodes are asked too, but their silence is no error: they may have been switched off since. Nor is
  that of nodes only a list older than the last two names, as a node that was away or wiped may
  (`crates/cluster/src/node/list_streams.rs`; ListStreams, crates/models/src/list_streams.rs).
- **Cost.** A page asks every node once, all at a time. While the list of nodes changes it does so
  once for each list heard of, and asks the nodes that only an answer named after the others; each
  looks at the streams it has in RAM (trimming those past their age limit, as a read would) and
  reads the summaries from the page's start in name order (`Db::after`: the summaries' table is
  ordered by name). A stream idle on disk is named or passed over by its summary alone (it holds
  nothing, or its newest batch is past its class's age limit) and is never loaded: a list puts no
  stream in RAM and reads no index, however many of a tenant's sessions have expired. What is not
  bounded is the summaries it decodes on its way past streams that hold nothing (`Limitation:` in
  `Store::streams`). A page is at most 1,000 names. A summary that does not read is an error of the
  list.

Limits.
- **Not a snapshot.** A stream created or deleted while a caller pages may or may not be
  named. While a stream moves, either of its nodes names it.
- **A list forced with `place --force`** while more than one node had not settled is checked on four
  nodes only (ListStreams `MC_list_streams_forced`): wait until every node has settled.
  `place` checks that, so give a list with it, not straight to a node, and run one `place` at a
  time.
- **A node of the release before** does not say whose page it sends, so it counts as silent: with two
  of them left in a rolling upgrade, an upgraded node refuses lists.
- **A node that restarts** names the list before its own from its disk, but neither a config's (under
  the first list `place` gave) nor, before it has settled, one older. So restart no more than one node
  while a list settles: a stream may else be missing until its hand-off ends.
- **Nodes that only an earlier list names** (one the others have settled from, or one older than the
  last two) may be silent without an error. So while a list settles, a stream may be missing if one
  of them and another node are silent at once (ListStreams `MC_list_streams_window`, which must
  fail). A stream of a class of one copy may be if one of them is, or if the node it moves to is
  taken out again before it holds it. Let nodes taken out settle before you switch them off
  (a step of releases up to 0.10; a cell has none: docs/runbooks/replace-a-node.md).
- **A node back that missed a list** names the nodes of the last one it went by: a wiped node its
  config's, which count only under the first list `place` gave. With two of them switched off (one
  for a class of one copy), lists are refused until it settles, and it does not while a node of the
  newest list is down. Bring a wiped node's `peers` up to date first (the runbook, step 4).
- **A node the others settled without** (`leader0_settled_without`) is no error: a machine lost for
  good would end every list. A stream only it held is not named.
- **Names only**: no size, no time of last write, no count. A stream's bytes are
  `Store::stream_bytes` on a node, not yet in an answer.
- Not in the Go client.

Tests: `store::model_list` (the list against the set of streams that hold a batch, through
writes, deletes, absorbed segments, streams out of RAM and restarts, at every page size and
prefix; a summary that does not read is an error), `node::props_list` (paging through any
nodes' pages names every stream once, in order), `props_list` in `crates/cluster/tests/cluster.rs`
(five nodes: every node lists a tenant's streams, in pages, with two nodes down; streams on nodes
that left the list, before and after they handed them off, and with one of them down; refused with
three down, outside the token's prefix and to a token that only writes; a deleted stream and
a stream past its age limit are not named), `node::list_streams::model_list_streams` (the rounds
against a cluster that takes the model's steps) and `features/list.feature` (real node processes).

### What a prefix stores

`Control::Stored` (`MeshClient::stored`, `leader0-node stored --prefix`) is the usage meter's
sample: how many streams under a prefix hold something on the node that answers, and the bytes
of their batches (`Store::stored`). A node answers for itself and the asker asks each: a
stream's bytes are on each of its nodes, so a tenant's stored bytes are the nodes' answers
summed and divided by its class's copies, and a node that is down is a gap the meter sees.

No stream is loaded for a sample. A stream in RAM is counted from RAM; one out of RAM from its
summary, less the absorbed segments the node dropped since the summary was written (what the
stream takes off itself when it wakes, `retained`), and nothing at all once its newest batch
is past its class's age limit: the passes trim only streams in RAM, so an idle session's
bytes past the limit stay on disk until something loads it, are gone to every reader, and
are not counted. The list uses the same rules. The cost is
one read of each of the prefix's summaries per sample, which is why the meter samples hourly
and `/metrics` has no such series (the design notes).

## Upgrading

**This release reads only its own formats and speaks only its own peer protocol.** There is no
rolling upgrade and no rollback before v1.0 (the owner's decision): no release reads what the
release before it wrote, nor what the release after it will write. A data directory or a
cluster of an earlier release does not open on this one, and one of this release does not
open on an earlier one. Stop the whole cluster, start every node of this release on an empty
data directory and an empty object-store prefix, and move every SDK with it.

What a node refuses, each by name and before it writes anything (the format invariant: old
data is refused loudly, never read as damage or truncated):

- **Its log.** A segment of format 1 or 2 (`segment N is format 2: this release reads only
  format 3 ...: start on an empty data directory`), listed or a roll's successor; a `MANIFEST`
  slot of format 1 (this release writes 2, a log without write caching, and 3, one with it); a
  log whose oldest batch is of a batch format before 4. An index of another version is rebuilt
  from its segment, which is refused first.
- **Its database.** A stream summary, the checkpoint or an object store's row of another
  version than `summary::VERSION` (12); an owned stream's copy of a version before 4; the files
  a release before kept beside it: `owned.redb`, `placement.json`, `compact/` (the compacted
  streams' snapshots) and `floors` (PCF1).
- **Its object store.** An archive pack of a version before 3 (`PCAP` 2, no flags).
- **Its peers and clients.** A hello, or a hello answer, of a peer protocol before 19 (`peer
  protocol 18: this node speaks only peer protocol 19 ...`), at a node and at a gateway alike,
  and in each SDK. A hello that says no protocol is of 19: nothing is answered in a layout of
  before (the acks that named nodes by a bit each of 32, a read's batches without their times).

A release refuses a format newer than it knows the same way: `MANIFEST is format 4: this node
reads format 3`, naming the file, and writes nothing.

Not rolling changes either, each a stop of the whole cluster or a second listener: turning TLS
on (every address changes at once, "TLS" above), adopting `peer_token` (a node that has it
refuses a peer that does not, "Tenants: scoped tokens"), a new CA (read once).

Config defaults that changed (a config that names the field keeps what it says):
- **`fallocate_spares`**: unset, a cell reserves its spare segments by `fallocate`
  (`crates/cell/src/node.rs`: zeros are written ahead at 64 MiB/s at the most); the old
  engine's write-caching node did too, and its node that fsyncs every group zero-filled them. Configs
  that `leader0-node init` wrote before carry `"fallocate_spares": false`: on a write-caching
  node that keeps the zeros between its deferred fsyncs (ack p99 up to 2x), the node warns of
  it at the start, and `leader0_spares_zeroed_total` keeps rising. Remove the line from each
  write-caching node's config. Whatever it says, a write-caching roll that finds no spare
  reserves its segment by `fallocate` (an earlier change zero-filled it on the WAL thread: 1.3-2.2 s stalls).
  On a fast NVMe-class disk, `fallocate_spares: false` buys write-caching throughput back (CI's
  perf gate: about 16%), at the cost of the zeros between the deferred fsyncs (on a slow disk,
  ack p99 up to 2x); a roll still never stalls on them.

Tests: `features/formats.feature` (a log of a release before, and of a newer one, refused by
name with nothing written; batches of an earlier format refused at the start), and each
format's refusal in its crate (spec/README.md, "Format versions read").

## A reader's cursor across writer starts

A cursor names, per writer log it has read, the sequence it reads next, and every start of a
producer is a new writer log `(writer, epoch)`. A reader that only added to its cursor named a
log per start of every writer of its stream: past `MAX_CURSOR_LOGS` (4,096) every node
refused it, and its group's commit of it, for good. A producer that crash-loops at
Kubernetes' backoff starts that often in about two weeks.

- **A writer's older epochs fold into one entry** (`Consumer::fold`; the
  CursorBound model). Once its cursor names a quarter of what a node takes, a reader asks each
  of the stream's nodes (`Control::Ends`) for each log's end, reserved batches counted, and
  where retention took it to, and for the epoch of each writer below which it takes no
  batch. Per writer, the epochs below the lowest of those that the reader, or retention,
  stands at the end of on every node are dropped from the cursor, and the newest of them stays
  as the writer's mark (its sequence `store::FOLDED`): an epoch at or below it the cursor does
  not name is read to its end (`store::position`). One below the mark not at its end on every
  node stays named. A cursor names about a log per writer, however often each starts, and none
  that retention took.
- **A writer name is one producer at a time.** A node takes no batch, from a client or a peer's
  replication, of an epoch below the newest of its writer it holds a durable batch of
  (`Store::reserve_fenced`), and a retry of one it holds is refused too, not a copy: a process
  still sending on an older epoch is refused once the newer one is stored, as Kafka fences a
  zombie producer, and so is an older epoch whose clock was behind. Refused, not a conflict:
  nothing yields to a majority for it. Repair and a hand-off (a replicate whose origin has
  `proto::HANDOFF`) are not fenced: what they copy was durable on a peer, and may be
  acknowledged. The newest epoch comes from the logs' frontiers and the retired logs' records,
  so retention, a dormant stream and a restart keep it; a delete's floor resets it. The nodes'
  own streams (`__`) are not fenced.
- **What it rests on.** Fewer than `copies` of the stream's nodes may start with nothing (a node
  added, a replacement, a lost disk, an unsynced tail lost at a power cut) between a fold and
  repair bringing them back: such a node takes an older epoch's batch, and only `copies` of
  them could make it acknowledged. That many losing what they made durable loses acknowledged
  batches anyway.
- **A cursor kept from before reads on.** A group's or a checkpoint's cursor longer than a
  node takes is folded before the reader's first read; a fold is tried before every read, at
  most once a second, while the cursor is near or over the cap (a node down holds a fold up,
  and a cursor over the cap its reads). A commit of a cursor no read would take is refused when
  it is made.
- **The Go client folds as the Rust one does** (`Consumer.fold`, the same requests), tested by
  the Rust fold's tests ported to Go and against a cluster.
- **A live feed is opened from a folded cursor.** A feed's position (`Tail::cursor`) names a
  log per writer start it has seen; `Client::tail` folds a cursor of a quarter of the cap or
  more (the same `Control::Ends` and rule) before it opens the feed, so a feed opened again
  from where one ended goes on past any number of starts (`a_feed_goes_on_past_more_writer_
  starts_than_a_cursor_names`). The gateway's tail reads with a consumer, which folds.
- **The HTTP door takes a position of at most what a node takes**: a token of more than
  `MAX_CURSOR_LOGS` logs, or over `http::MAX_CURSOR_BYTES` (256 KiB), is refused (400, saying
  which) before anything is sent to the nodes. A URL holds at most 64 KiB (hyper's and the
  clients' libraries' limit on a URI), about 1,400 logs of short names; a tail resumed by
  `Last-Event-ID` can carry the rest.
- **Upgrades.** A node of a version before this refuses `Control::Ends`, and a reader folds
  nothing while one of the stream's nodes does. Once readers have folded, a node rolled back to
  a version before this reads a folded cursor's epochs under the mark from their start (it
  takes the mark for one log at its end), and takes an older epoch's batches again: roll back
  the readers' cluster only to this version or later. A hand-off to a node before this is
  refused (it is not the peer's id) and is tried again until it is upgraded.

Limits: writers named anew at every start are not bounded (the gateway names its writer per
process start, which is a deploy, not a crash loop); a feed that stays open is not folded
while it runs: the node's in-memory cursor of it grows a log per start it sends, which costs
its reads, not a refusal, and the client's (`Tail::cursor`) is folded when a feed is opened
from it.

## The off-site archive, and a restore

The nodes of a cluster are in one place. The archive is what is left when the cluster is gone (the design notes, O3;
`Archive` (`crates/models/src/archive.rs`) is the model, written first; `crates/cluster/src/archive.rs`).

```json
"object_store": {
  "url": "s3://backups/leader0-prod",
  "destinations": { "eu": { "url": "s3://acme-eu/leader0" } },
  "interval_ms": 5000, "timeout_ms": 10000, "takeover_ms": 30000, "compact_grace_ms": 60000,
  "split_stream_bytes": 2097152, "upload_bytes_per_sec": 52428800, "upload_burst_bytes": 16777216
}
```

One config of the store (the design notes, U5): `url` is the default
destination, and `destinations` those a tenant can name, by `object_store`'s urls and options
(anything `object_store::parse_url_opts` takes; `file:///dir` for a directory, which the node
has sync each object and its directories before a PUT is answered), credentials in the options
or the `AWS_*` variables. Every node of a cluster has the same. A `file://` directory has one
writer process: nodes that share one, on a mount or on one host, are for tests and single-host
development only, and it is unsafe on ext4 (network filesystems are untested). A production cluster uses an object store. With no
`object_store` nothing changes on any path. The one-node binary (`leader0-node-single`) takes `object_store` and refuses
`takeover_ms` and `destinations` by name: they are a cluster's, and a cluster is `leader0-node`'s (Core).

**Packs** (private:results/archive-packing.md, `crates/models/src/archive_pack.rs` is the model,
written first; the archive's only objects). A pass puts one object a
scope of every new chunk of the logs it archives (`<scope>/pack/<ms>-<node>-<n>.<bytes>`),
not an object a log: at 50k quiet streams that is a PUT a pass, not a PUT a stream. The pack's
index (sealed by a checksum of its own) names each chunk's log, range, generation and offset;
a chunk is the same self-validating object as before. A pack holds other logs' chunks, and
after a move other archivers' logs, so no archiver removes bytes from one: it records what it
decided as marks in its next pack (a log's delete, how far retention dropped it, and on a
replaced batch the log's next generation). A restore leaves out a log a pack marks deleted,
begins each log at the highest floor the store holds, and takes the newest generation of each
sequence. A node learns where its logs are archived to from the packs' indexes at its look at
everything, and archives nothing before. Each node compacts the packs it put, and the
first fresh node those of a node that is not (`archive_pack`'s `owners`: two compactors never
of one pack), judging from the marks alone: at its look at everything a pack with nothing live
goes, and one with fewer live bytes than `pack_live_percent` (50) is put again with them; a
node's own packs with a deleted log's chunk are put again at once once its tomb is in the
store, and while a node is away the first fresh node looks at its packs' scopes each pass, so
the deletion bound holds with packs (`delete.feature`). `leader0_archive_pack_live_ratio` is
the packs' share of live bytes: 0.90 at 50k quiet streams under a minute's retention, the packs
1.11 times what a restore takes.

**A node alone's object store** (`object_store`; the design notes, U3; the
`Tiered` model, `crates/models/src/tiered.rs`). The packs, their read-back and compaction are
`leader0-node`'s (`crates/node/src/tier.rs`, a `Packer` the archive's destination is too). A
node with no cluster (the Community node) puts its streams' durable batches in packs of the
same layout by passes of its own (`interval_ms`), and records each chunk in `REMOTE`, a table
of `streams.redb` (the log, the chunk's end: its pack's number in `PACK_NAMES`, its range and
offset, its generation, when its last batch was accepted), only once its pack reads back. It
looks at all the store holds at its first pass, after a PUT it does not know landed (torn, or
its answer lost), and an hour apart: a replaced node, and a pack whose answer a crash or the
network took, are taken into `REMOTE` from the packs whose index reads and whose chunks decode,
and the rows of a pack whose index no longer reads go (what it held is put again). A delete and
retention are marks in its next pack, their rows dropped once it reads back; a pack the delete
leaves holding the deleted log's bytes is put again at once, one with nothing live left goes at
once, and one put again for space alone waits for the look at everything; an old pack goes
`compact_grace_ms` (60 s) after `REMOTE` moved to its rewrite. A backup of the node's disk
says the store is not in it.

**One sync loop** (the design notes §6.2; the `SyncLoop` model,
`crates/models/src/sync.rs`, written first). A node alone's passes and a cluster's
destinations' are one loop (`tier::Sync`): each log, the packs it fills, the compaction its
marks call for, the old packs reaped; what differs is the owner (`tier::Owner`): a node alone
owns every log of its one store, a destination the streams it is the first fresh node of,
within its look, and drops a copy of a dedup id it holds. **Stream splitting** (§7.2): a
stream that puts at least `split_stream_bytes` (2 MiB; 0: never) in a pass's pack goes to a
pack of its own, marked so in its head (`PCAP` 3, `SPLIT`; a pack of 2 still reads, as shared),
which compaction never puts again for space: the stream's retention removes it whole, and the
quiet streams' packs are left as they were. **The upload limit** (§7.2): every background PUT
of the node (packs, compaction, the export's files) keeps to `upload_bytes_per_sec` past a
burst of `upload_burst_bytes` (two chunks), so a backlog does not take ingest's disk and
network; it is lifted while the write gate is closed for the disk or the memory (not the log's segments), as a tiered stream's disk then
drains only by uploading. None (the default): no limit.

**In a cluster** (U5) the archive's pass is the uploader: the first fresh node of each
stream's list puts it, and the node's own uploader puts nothing (`LocalNode::uploads`; it
serves cold reads and a tier stream's delete). What the store holds of a log is the node's
`REMOTE` table there too, not a map in memory: a pack the archive puts is recorded once it reads
back (`Uploader::record`, through which both write), compaction moves its rows
(`Uploader::moved`) and removes the old pack `compact_grace_ms` later, and the look at
everything takes what the packs' indexes say (`Uploader::take`) before the node puts anything
(a node restarted behind its peers takes their pack and puts none of what it holds), of
the logs it archives and of the tier logs it holds. A node holding a tier log another node puts
looks at the log's scope each pass until `REMOTE` names all it holds of it, so it trims the log
and serves its cold reads too. A tenant's destination's packs are named in `PACK_NAMES` after
its name. The archive's index of dedup ids is off for a tier stream: its chunks are its cold
reads, the bytes the node holds.

**Tiered streams** (`tier: true` on a stream or class, with `retention_ms`; U4). Such a stream
stays in the store past its age limit on the node: local retention drops of each writer log
only what ends within the chunks `REMOTE` confirms, contiguous from its first
(`tier::trim_tiered`), so with the store away nothing more of it leaves the disk. A cursor
read that stands below what the node holds of a log (trimmed, or a log only the store holds:
a node replaced empty) is served the chunk `REMOTE` names there, by a ranged GET of its pack
(`Uploader::read_cold`), its batches byte for byte as the node took them; a pack gone under
the read (compaction's rewrite moved `REMOTE`, and the grace ran out) or a chunk that does not
read is looked up again, and read while the look-up names another pack, and one `REMOTE` still
names is looked for in the store (the scope's packs adopted) once; else the read is refused,
to be tried again. A node reads cold only once it has looked at all the store holds since it
started. The store keeps a
tier log for good, or until `remote_retention_ms` past each chunk's last accept time: the
uploader's floor mark and each chunk's `begin` are the log's remote floor (never past what the
node still holds; a quiet log's is put at the look at everything, an hour apart), compaction
drops below it, and a read from the start begins there. A delete
of a tier stream adopts the stream's scope from the store and takes its logs' epochs before it
picks the floor, and is refused ("try again") while the store does not answer. A stream not
tiered is mirrored: its retention and deletes go on whether the store answers or not. A node
is refused `packs` (the retired packs store, by name), a tier class
without `object_store`, and the node's own `retention_ms` beside a tier class. `Class::tier` keeps its JSON name `pack`;
`Class::remote_retention_ms` takes the control snapshot to format 7.


- **A stream is in the archive once.** One of the stream's nodes archives it: the first of
  the stream's list (`placement`) whose heartbeat in the destination is fresh. A batch on
  three nodes is in the store once, not three times (measured below).
- **There is no failure detector but the store.** Each pass a node puts its heartbeat
  (`<url>/_/nodes/<id>`) and lists the others'. One whose heartbeat is more than
  `takeover_ms` older than this node's own, by the store's clock alone, is taken for gone,
  and the next node of each of its streams' lists archives them. No node asks another
  anything, and no clock of a node is compared with another's. A pass goes by that look
  for three quarters of `takeover_ms` from before its heartbeat's PUT, and makes a call
  that puts or removes only if the call's deadline ends within it (Deadline: past it, it
  puts nothing more and the next pass looks again; a config whose two deadlines do not fit
  in that, or whose `interval_ms` is not below `takeover_ms`, is refused), and a node new to the heartbeats (started, or back from its own
  lapse) archives nothing of its own until each other fresh node has put a heartbeat
  again (Handover: one may be in a pass by a look that did not have it, and would put
  under what the new archiver prunes).
- **The unit is a chunk of one writer log**: the batches of some of its sequences as the
  nodes store them, each with its own CRC, in a pack under `<url>/<scope>/pack/`. `<scope>`
  is the stream's tenant, or `_` for a stream of no tenant. A log's batches are the same
  bytes on every node, so a chunk's range means the same whoever put it: a node that takes
  over reads the packs' indexes and goes on from the log's last chunk's end (Resume), never
  from the log's start. A chunk has a magic, a version (`archive::VERSION`, 3), its log,
  its range and a CRC-32C, and is refused under any other range, cut, or with a byte
  changed. A pack's length is in its name: an object of another size is no pack (a PUT that
  left less than it sent), and is removed by the node that lists it. An object of any other
  name (a writer log's object of its own, of an archive before packs) is not the archive's:
  a restore refuses it.
- **A pass** (the model's rules), per destination: the heartbeat; then each log with
  something appended since the last pass, if this node is the stream's archiver: the log
  is made durable (under write caching a crash would take back what a chunk holds), and
  only what that sync made durable is put: a batch logged past the LSN it returns, written
  meanwhile, replaced or copied, waits for the next pass (Bound). What the node holds past
  the store's last chunk is put in the pass's pack, and the pack read back
  (Confirm, Reads), up to what the node holds without a hole (past one it waits for
  repair). A PUT that fails makes the node forget what it knew of the packs, and look at
  everything again. A node that sees its own heartbeat was stale, or the heartbeat of
  a node that was not fresh, forgets all it knew of the store and looks at everything
  again (Lapse, Yield: the model found the second; a node that had stood back for another
  went on from where it had been).
- **A takeover's overlap is bounded, and counted.** While a node is taken for gone and is
  not, two nodes may put the same sequences under different names, until the first looks
  again: one pass at most, since a pass begins with the heartbeat
  (`leader0_archive_takeovers_total` counts each time a node looked at everything again).
  A restore takes a batch once whichever chunk it reads it from.
- **The archive follows the nodes.** A chunk whose every sequence the archiver has
  trimmed is said dead by a floor in its next pack, the lowest first (Lowest: so that what a
  trim leaves is never taken for a missing object); a deleted stream's chunks by a tomb at
  the archiver's next pass (Gone), and compaction removes their bytes, which is how a delete
  reaches the archive: nothing of it is left to restore. A batch a node replaced with the majority's bytes (`yield_to_majority`) has
  its log put again. Logs that nothing is appended to are looked at once an hour, and
  whenever the nodes that are fresh change.
- **Nothing waits for the store.** A pass is a task of its own. An append is acknowledged
  as before, retention never waits (a full disk stops appends), and a store that is away
  costs the recovery point, not availability. What a node drops before any chunk held it
  is counted (`leader0_archive_skipped_total`), and the log goes on in the store from
  where the node has it. The count starts where the store's chunks of the log end, or,
  with none, where the node held the log when a pass first looked at it, so a log's first
  chunk counts too; a log the node had trimmed before then, with nothing in the store,
  begins where the archive cannot vouch for (`leader0_archive_unknown_starts_total`).
- **A destination per tenant.** A tenant's record in the control plane names a
  destination (`leader0-node tenant --id T --archive NAME`; a name, never a url or a
  credential: the state is replicated and logged). Its streams go there, under
  `<tenant>/`, with its part of the control plane's state beside them (`<tenant>/tenant`:
  its class, its keys' digests, its revoked keys' ids), put by the first node that is
  fresh when it changes and once a minute whether or not (a node taken for gone may put
  an older state after it, and die). Streams of no tenant, and the ids of deleted tenants
  (`_/control`), go to the default. No object holds two tenants' data.
  A node refuses the command that names a destination its config lacks; one that finds
  such a name all the same (a config that lost the entry) archives that tenant's streams
  nowhere, never in another's place, and says so
  (`leader0_archive_unconfigured_total`). A node archives no tenant's stream before it has
  confirmed its copy of the tenants: it cannot say where it goes. Name the destination
  before the tenant's first key is issued: a node takes a key only from a copy that has
  the name too.
- **A tenant that names another destination**: what the nodes still hold of its streams
  is archived there, from each log's start on the nodes, and its part of the control
  state goes there (the old one is removed once the new destination holds it); the chunks the first destination holds stay until they are removed
  there, and a restore does not read them (it takes a tenant's streams from the
  destination the restored state names).
- **A stream of no tenant** whose name looks like one (`app/events` on a cluster with
  tenants, by a client's token) is archived in the default destination under that
  scope, and restored as any stream of no tenant's.
- **A deleted tenant** is archived nowhere from then on (not in the default's place), its
  packs and its part of the state are removed from its destination at the next look at
  everything (a change of the deleted tenants starts one); a destination a tenant named
  before keeps its old chunks with a mark (`<tenant>/moved`) that a restore goes by
  where the restored state does not name that destination (by url, or a tenant it does
  not know); one named again keeps the mark until its next look at everything, and its
  chunks are restored meanwhile; `restore --from` takes the deleted tenants' ids from the
  config's archive (it refuses if they do not read); and
  a restore brings back neither it, its keys nor any of its streams: its id is replayed
  as created and deleted, so that it is not given out again.
- **Each destination is passed by itself**: one that does not answer holds up no other,
  and the series are per destination.
- **A dedup id once** (crates/models/src/dedup_read.rs): the log may hold an id twice (a
  failover's retry). For a stream with a dedup window, a pass keeps an index of the ids it put,
  each with the copies (log and sequence) it kept and when the node took each, and puts a copy
  of another batch within the window of one it kept with its event dropped (`Batch::without`:
  identity and sequences stay), its own copy again as it was (a retry after a failed put). A
  pass meets a stream's logs one after another, in no order of time, so only the two times
  decide, whichever came first: two events of one key a window or more apart are both archived
  (an earlier change's review). A node that takes the stream over rebuilds the index from the archive's
  chunks, each id timed by when it took the batch (never when it was put); one it does not hold
  yet it cannot time, and holds none (a copy may be kept). Every bound is a copy kept, never an
  event lost. `leader0_archive_late_copies_total`, and at the index's cap
  `leader0_archive_ids_dropped_total`.
- **What an operator reads** (the design notes), each by `destination`:
  `leader0_archive_lag_seconds` (how long ago the oldest batch was logged that this node is
  to archive there and has not, rounded up: 0 only when there is none, however new),
  `leader0_archive_owed_entries` (a cell's node: the entries from the oldest it owes the archive
  to the newest it applied, 0 only when it owes none), `leader0_archive_failures_total`,
  `leader0_archive_skipped_total`, `leader0_archive_unknown_starts_total`,
  `leader0_archive_late_copies_total`, `leader0_archive_ids_dropped_total`,
  `leader0_archive_takeovers_total`, chunks and bytes; the
  alerts `Leader0ArchiveBehind`, `Leader0ArchiveFailing`, `Leader0ArchiveSkipped` and
  `Leader0ArchiveUnconfigured`; the design notes.

**A restore** (`leader0-node restore --config node.json [--tenant T]`, on every node of an
empty cluster before it is started; then `leader0-node restore-tenants` once;
the design notes) reads the store alone, every destination of the config, or
one tenant's prefix:

- Every writer log of the streams that are the node's by its list goes to its log as a
  repair's batches do: under its identity `(stream, writer, epoch, first_seq)`, so a
  producer's byte-identical retry is a duplicate and other bytes under the identity a
  conflict.
- **Where a log begins, and what must be there** (Begin). Of a log the run of chunks that
  reaches its newest sequence is taken, from where the newest chunk says the log began on
  the node that put it. What lies under a hole below the run is passed over (a node
  dropped it before it was archived). A chunk of the run that does not read, with no
  other that holds its sequences, fails the restore; so does a run whose lowest chunk
  says the log went on below it while the store lists chunks under the hole: an object is
  missing, and a missing object is not a shorter archive. `--lossy` goes on and prints
  what it passed over; an error of the store itself (no answer) fails it either way.
- A node that holds anything is refused, and a name under the prefix that the archive did
  not write fails the restore: it may be a chunk someone renamed.
- **Tenants and keys** come back as the commands that make each tenant's part of the
  state (`State::commands`): a key is issued again under the digest of its secret, so the
  key a tenant holds opens its streams; a revoked key's id is issued and revoked, and a
  deleted tenant created and deleted, so neither id is given out again. One tenant alone
  comes back with its own part. `restore-tenants` returns once every node lists them.
- **Each part comes back whole** (`State::restore_commands`, RestoreTenants (private:crates/models-private/src/archive_tenants.rs)):
  a tenant's commands, and the deleted ids', are committed as one `Command::Restore`, all or
  none. The new cluster archives its state again from its first pass, and a pass between
  two commands put a part without the tenant's keys (one naming no destination yet, so in
  the default destination, home there by what it said, and newer than the whole part in
  the tenant's own) or the deleted ids without some: a cluster lost before the next pass
  was restored without them. A `Restore` is refused by a node of a release before it: a
  restore is into an empty cluster of this release.
- **A restored cluster archives where it was restored from.** Its nodes hold the same
  logs under the same names, and go on from what the store holds.
- Measured (`features/archive.feature`, a debug build, three nodes and stores on one
  machine's disk): 300 batches of 1,215,900 bytes on each of three nodes are 1,217,154
  bytes in the archive, in one chunk: 1.001 of one copy (the old shape held three). A
  killed archiver's stream was taken over 5.7 s after the kill with `takeover_ms` 6000.
  A restore of 2,005 batches and 8.1 MB: 0.2 s a node, three at once, and 3.5 s until
  every node lists the tenants. Nothing larger was run.

Limits.
- **The archive is as old as its lag**, and after an archiver is lost, as old as the
  takeover: what was acknowledged in the last `takeover_ms` plus a pass before a cluster
  is lost may be in no chunk. A delete within that time is not in the archive either: the
  stream is back after a restore. So may what was acknowledged on the other nodes and
  not yet brought to the stream's archiver by repair: no node's lag shows it, the others'
  `leader0_under_replicated_batches` does (the scenarios wait for both).
- **One PUT a writer log with something new a pass**: with ten thousand live sessions and
  a pass every 5 s, two thousand PUTs a second. `interval_ms` is the knob (the recovery
  point grows with it); chunks of several logs in one object would not be per stream.
- **A chunk a log, a pass, is small, and none is merged**: a log appended to for an hour
  is 720 objects until its node trims them. A restore reads each.
- **A log's newest chunk lost, or all of a log's chunks, or its lowest**, is not missed
  by a restore: the log ends, is absent, or begins later, as after a trim.
- **A node's own streams are not archived** (`__floors`, `__positions`): a delete reaches
  the archive as the removal of the stream's chunks, and reader groups' positions are
  not restored.
- **A node that archives a stream holds what it archives.** If it holds bytes that no
  majority held (written while it was cut off), those are in the archive until the node
  replaces them and puts the log again; a cluster lost in between is restored with them.
- **Two archivers that held other bytes under one identity** (around a takeover) leave
  two chunks that disagree: the restore fails on it, and `--lossy` keeps the bytes read
  first and lists the others.
- **Which nodes are fresh is the store's clock's to say.** `takeover_ms` must be longer
  than a pass takes: a node with more to put than fits in it is taken for gone while it
  puts (its heartbeat is put once a pass).
  Limitation: a heartbeat between chunks if passes are that long.
- **A node looks at all a destination holds** when the fresh nodes change and once an
  hour: one listing of the destination a node.
- **Dedup ids are not restored**: an event sent again under a new batch identity within the
  dedup window after a restore is stored twice. A batch sent again is a duplicate.
- Not built: a restore at the size of a real cluster, on real machines and a real object
  store; a restore run on a schedule; `deploy/` rendering `object_store`; a restore to a point
  in time; the removal of a tenant's or a destination's objects when a tenant leaves it.

Rejected, with why.

| Considered | Why not |
|---|---|
| Each node mirrors its own log (the first design of this stage) | The store held a batch once per node that holds it. The owner's decision: one place, one copy |
| A chunk of a node's log between two LSNs, by one archiver per stream | LSNs are a node's own: another node cannot go on from them. Sequences of a writer log are the cluster's |
| A leader elected by the nodes to archive | A failure detector and a protocol, where the store's own clock and a heartbeat object do |
| Objects that hold several streams, one a node a pass | Fewer PUTs, but an object would hold two tenants' data, or a tenant's streams could not be removed alone |
| A tombstone object for a deleted stream | The stream's chunks removed say the same, and leave nothing to remove later |
| A tenant's destination as a url in the control plane | Credentials and urls in replicated, logged state. A name is resolved by each node's config |
| Falling back to the default destination when a tenant's is unknown | A tenant's data in another's store: the one thing the destinations are for |

### Deletes followed to every copy (stage 12b)

A delete is logical: from the moment a node applies its record the stream is never served
there again (Delete (crates/models/src/mesh_a.rs)). Its bytes are still in the node's segments, in spare files
that were segments, in the packs' store and in the archive. Stage 12b follows them there
within a bound that is configured and stated: `delete_within_ms`, a week by default. Modelled
first: `Followed` in `crates/models/src/deletes.rs` (the nodes, repair, the stores) and
`FollowedDisk` (where the bytes lie on one disk, and what the node's own
rules do to them meanwhile), a rule per switch and a config per rule that fails without it.

1. **The nodes' disks.** A node that applies a delete records what it dooms
   (`Store::set_floor`, `Inner::doom`): the log up to each deleted log's highest record
   (`Log::top`, kept in its summary for a log out of order, `LogSum::top`, summary format
   8), or, where that is not known, up to what it holds if its records are in the order it
   took them, else (a log copied forward or repaired before summaries kept its top: its
   trimmed records may lie past what it holds) to the log's end so far. The time is the
   delete record's own (its event's time, which `Node::delete_stream` sets), clamped to the
   node's clock, so a node that learns of the delete late, by repair after it was down,
   counts from when it was made (ByDeleteTime), and a fast clock where it was made does not
   postpone it (Clamp). A batch of a deleted log durable after the delete (reserved before
   it) is doomed from the delete's time (LateDeleteTime). What is doomed is a staircase of
   (LSN, time) steps in the checkpoint (`Checkpoint::doomed`), and so is the residue: since
   when the spare files, the active segment's tail and sealed segments' slack are to be
   scrubbed, for a file that was a segment holds what it held until a roll writes over it
   (Residue). A restart finds
   the floor in the summary and applies nothing again, so without the checkpoint the bytes
   would stay (Persist).
   - **Before the rewrite**, the node's own bounds may drop a doomed segment (its cap, its
     age limit): that drop removes the files rather than keep them as spares
     (RemoveDoomed), and drops the steps below the log's new floor; the residue stays.
   - **Once the oldest step or the residue is half the bound old**, the retention pass
     (`Node::follow_deletes`, `retain_segments`) scrubs the spares, the active segment's
     tail and the slack of every sealed segment the open found (`Log::slack`: a roll that
     crashed between its manifest and its cut, the open's own seal of a successor's
     predecessor, and segments sealed before cuts were made, with up to a group of old
     records past their ends; SlackCut) in place, and seals the active segment if it holds
     doomed bytes, in one job of the WAL (`Wal::scrub`: each such file is cut and grown
     again, so it reads as zeros and is a spare or a segment as before; the pool keeps its
     spares, and no roll waits for a zero-fill). A scrub that fails keeps the residue, said
     by the gauge, and the pass goes on with the node's own bounds, its checkpoint and its
     eviction (the next pass scrubs again): the disk does not fill for it. Then it rewrites the log past everything doomed: it copies forward what
     every stream retains in those segments (not only those with a retention of their own:
     nothing of them is the cap's to drop), drops them and removes their files, at most
     `DOOM_PASS_BYTES` (256 MiB) of copies a pass, each pass dropping what it copied, so a
     long rewrite goes on at the next passes and a crash costs one pass of it. A summary,
     an index or a record that does not read stops the rewrite before anything is dropped
     (Abort): what it copies is within retention, and none of it may go with its segment
     as the cap's drops let it. With less than twice the copies' bytes free on the volume
     the rewrite waits, said in the log and by the gauge, rather than fill the disk. No
     spare ready for the seal: it waits a pass (Seal). The removals sync the directory once
     for the lot; a file a crash or an error leaves is below every segment the manifest
     lists, and the next open removes it (and a seal's index not yet renamed into place,
     `seg-*.idx.tmp`). A sealed recycled segment is cut past its records and grown again
     too (`Log::roll`), synced. A scrubbed file is sparse until rolls write it again (the
     preallocator zero-fills its own spares): a roll into it allocates blocks as it writes,
     and a roll from a recycled file costs one sync more.
   - Half the bound, and everything doomed: one rewrite at most every half bound, however
     many deletes, and the other half for passes that fail, a node that is away, a full
     volume. A delete dooms only its own logs' range where the node knows it; a log copied
     forward is out of order (`Log::ooo`, which the reads go by: a copy is later in the log
     than batches after it in sequence), so its summary keeps its top: only one whose
     summary was written before format 8, and not indexed since, dooms the log to its end.
2. **The packs' store**: retired (U6); its removals with it. A tier stream's chunks are the
   archive's, below.
3. **The archive.** A deleted stream's chunks are removed at its archiver's next pass, by
   listing one prefix; a node that takes over, or starts, removes what was left by its first
   look at everything (Sweep; stage 12a). A deleted tenant's chunks go the same way, every
   log under its scope. A delete stays noted until the node has looked at everything since
   it started; the deletes a start notes again are counted from the start.
4. **The gauge and the alert.** `leader0_deleted_oldest_seconds{copy="disk"|"archive"}`
   is how long ago the oldest delete was made that each copy this node keeps may still hold
   bytes of (for the disk, the oldest step or the residue: a spare or a tail not scrubbed
   counts), `leader0_delete_within_seconds` the bound, and `Leader0DeleteOverdue` fires on a
   copy past it (the design notes). Run in `features/delete.feature`: a
   delete while a node is down, gone from every file of every node and the archive within a
   bound of 20 s, and from the node that was down soon after it is back.
5. **The bound, as the models state it**: past `delete_within_ms` after a delete, nothing of
   the stream is in the archive, nor in any file of a node that is up;
   a node's time down since the delete is added to its bound, the longest of them to the
   stores' (the first node up archives, and learns of the delete by repair), and a pass to
   either for each crash, restart, failure of a store or of a read, seal with no spare and
   late batch, and for each `DOOM_PASS_BYTES` the rewrite copies past the first.
6. **What is left, and must be said with the bound**:
   - a node that does not come back (its disk holds the bytes until it is wiped), and one
     away for longer than its peers keep the delete's record, which never learns of it
     (the design notes);
   - a destination that does not answer; a tenant's old destination after it named another
     (removed there by hand); objects the store itself keeps (versioning, replication);
   - **a deleted tenant**: `tenant --delete` stops its keys and drops its class, and deletes
     none of its streams (above, "Deleting a tenant"): a leaving customer's bytes reach the
     bound only once each stream under `<id>/` is deleted (`leader0-node streams --prefix
     <id>/` names them). A delete of every stream under a prefix in one request is not built;
   - **deletes made before the upgrade to stage 12b** are not doomed: their floors are in
     the summaries, and nothing applies them again. Their bytes go with their segments, as
     before. The same holds for a node rolled back with its `streams.redb` rebuilt and
     upgraded again (`reapply_floors` applies only the floors a summary lacks);
   - the device's own blocks under a removed or cut file (encryption at rest is the
     volume's, the design notes, S2).
7. **Formats.** Both took format 8, after an earlier change's 7 (dropped ranges). Since an earlier change the checkpoint and every summary are written as the release's own version
   (12), whatever they hold, and a database of another version is refused (Upgrading, above).

Not built: a delete of every stream under a prefix in one request; a gauge read on a soak
to publish N days for the service (the default is a week, stated, not yet measured); the
summaries of dormant streams that a rewrite's segments name are read under the store's lock
as the cap's copies read them (a few hundred streams at a time, with the pass's relief).

Rejected, with why.

| Considered | Why not |
|---|---|
| Rewriting every segment older than the bound, deleted or not | The whole log written again each bound on a node that deletes nothing |
| Each deleted batch's LSN doomed exactly | A log's trimmed records are not indexed any more; a log that holds nothing says nowhere where it was |
| Counting the bound from when each node applied the delete | A node that learns of it by repair holds the bytes for the bound after that: up to its time away more (the Followed model, ByDeleteTime off) |
| Removing the spares that were segments before a rewrite | The pool empties and the next rolls zero-fill their segments with every append behind them; a scrub in place costs two truncations a file |
| Not marking a log copied forward out of order (`ooo`), for a tighter doom | Reads go by it: a copy is later in the log than batches after it in sequence |

## Guarantees (and what is traded away)

What a cell provides:

* An acknowledged append is in a committed entry of the log: fsynced on a majority of the cell's
  nodes (two of three, or the one), and applied by the node that answers. The ack says which nodes
  are known to hold the entry (`Core::copies`); an append that asks for more `copies` than that
  waits for them up to `rpc_timeout_ms`, and is answered `Unknown` if they do not come. One that
  asks for more copies than the cell has nodes is refused.
* Every op (append, delete, claim, commit of a position, drop of old data) is decided as its entry
  is applied, in log order, by the table alone (`table.rs`): every node that applied the same
  entries holds the same streams, and a read is of applied entries alone (`read.rs`).
* Per writer log, order equals sequence order, dense from 0 within an epoch. A batch past a gap of
  its writer log is held, and shows to readers once the gap is filled (`Log::held`, up to
  `HELD_MAX` batches; one more is refused); it is not acknowledged before, and once it is due its
  writer sends it again. The SDKs' producers never leave a gap (a batch whose outcome is unknown
  is sent again as it was, and after one refused the producer goes on in a new epoch from 0).
* Exact retries are duplicates on any node, so at-least-once from the client becomes exactly-once
  storage. Other bytes under a batch identity `(stream, writer, epoch, first_seq)` are a conflict:
  the bytes the log has first are the stream's, on every node (`read::same`).
* A writer name is one producer at a time: the table takes no batch of an epoch below the newest of
  its writer (`Refusal::Fenced`).
* A batch that returned `Unknown` may still be stored. The client sends the same bytes again, and
  they are a duplicate if they are.
* **A start at a time is by the cell's clock.** A reader that starts at time `T` (`cursor_at`)
  starts, per writer log, at the first batch the cell stamped at or after `T` (`read::at_time`).
  The leader stamps an entry by the middle of its nodes' clocks as it knows them (`clock.rs`),
  never by its own and never ahead of the true time (`NotAhead` of `Clock` in
  crates/models/src/cell_log.rs). It knows each peer's clock a little late: the peer's message
  took time to arrive, and both clocks are counted in ms. So a stamp can trail a client's clock by
  that error: about 1 ms on one machine, and more across machines by the clocks' own difference.
  No model or code bounds it. A batch sent just after a client read `T` on its own clock may be
  stamped before `T`, and a start at `T` then begins past it. The batch is stored like any other,
  and a reader from before it reads it.
* **An owned stream has one owner at a time.** A claim (`Client::own`) is an op of the log: it
  raises the owner's epoch, and is refused while a plain writer's batches are in the stream. The
  owner appends at the stream's next number, an older owner is refused at its next batch, and the
  owner's checkpoint (`Owner::checkpoint`, `read_checkpoint`) is the same on every node. An owned
  stream takes no plain writer's batch until it is deleted.
* **A stream has at most `max_writer_logs_per_stream` writer logs** that clients open, and 10,000
  whatever the setting: an append that would open one more is refused (`Rejected`) with nothing
  stored, and the node's log says why. The writers it has go on, and a retry is never refused. The
  leader's setting is the cell's, said in the log (`table::Limits::logs`), so every node decides
  the same. Past a tenth of the cap, logs that retention emptied go when a new one is opened.
* A dedup key seen within the window leaves its event out as the leader logs the batch
  (`dedup.rs`), so every node stores the same. **Known limit:** an event sent again under its key
  just after a new leader took over may be stored twice; a consumer of the SDK still delivers it
  once ([proposals/cell.md](proposals/cell.md), Known limits).

What the cell trades for this, against the releases up to 0.10 ([proposals/cell.md](proposals/cell.md),
What the switch release says):

* **Writes pause when the leader dies**, for an election. Reads of what is applied go on; a node
  without word of a majority refuses writes, and after a few seconds reads too.
* **Writes need a majority** of the cell's nodes, whatever `copies` an append asks for.
* **A cell is one node or three**, and every stream has the cell's copies. More capacity is more
  cells; the mover that takes a tenant from one to another (`mover.rs`) has no command yet.

## Not built yet

The cell's engine ([proposals/cell.md](proposals/cell.md)) does not have these yet, whatever the
sections above say of today's. A config that asks for one of the settings named is refused by name,
saying it is not built yet or dropped (`crates/cell/src/config.rs`), and so is one of the
releases before's mesh and one that is no setting at all; the two settings of the object store's
packs alone are read and do nothing. A restore from the archive is built.

- **A cell does not check its log's batch formats at its start.** A batch of another format is stored and served as it is, and every SDK's decoder refuses it, naming the format (`formats.feature`).
- **Compacted streams (`compacted`, `compacted_stream_bytes_max`): dropped, not before 1.0.** A stream cannot keep the newest value of each key: it is kept by age and size alone. They come back, if ever, on the cell, with their model first. Scenarios removed: "A compacted stream at its cap refuses a new key and takes an overwrite of no more bytes"; "A stream past a cap lowered across a restart still serves its values, and only growth is refused"; "The newest values of a stream too large for one answer say to read it from a consumer"; "A consumer reads every put of a compacted stream's key, on a node with a dedup window"; "The archive holds every put of a compacted stream's key, and a restore gives back the newest"; "Dedup ids on many streams, a compacted stream of many keys, many reader groups"; "The newest values hold a put that node <node> missed"; "A value deleted while node <node> was down does not come back"; "A node that refuses a damaged compacted snapshot is recovered from its peers, as the runbook says".
- **Write caching (`flush_delay_ms`).** Until it is back every append waits for a disk sync: no lower latency is to be had by giving that up. Scenarios removed: "With write caching, a subscriber that stops reading while 900 batches are written gets each of them once and in order when it reads again"; "With write caching, what a node acknowledged and lost in a power cut is still on its peers"; "With write caching, two nodes that lose power at the same moment lose nothing the third still holds"; "With write caching, a node back from a power cut tells no reader that it has all of a stream until it followed its peers"; "With write caching and one copy, a power cut loses batches the node acknowledged"; "A node that lost power under write caching starts though its operator has turned write caching off"; "Damage followed by later data stops the node, though its operator has turned write caching on"; "Appends are answered within seconds while a capped log rolls and retention copies forward"; "A write-caching node whose config does not name the spare fill writes no spare of zeros and keeps acknowledging across rolls"; "A node whose fsync fails while a client holds its drain exits 70 at the deadline". They come back with the feature.
- **The agents' features on more than one node** (forks, the extents class, the extents event read and the traces export, `export.kind` `otel_traces`, are on a cell of any size; the event read, `Control::ReadEvent`, rebuilds an event from its writer log's stored events from its arena's start, as `read::event`, and says no event, never gone, for what is not held: nothing of an extents stream is trimmed). `leader0-node` has the rest not and refuses their settings and requests by name. An extents class on a cell is kept whole, till its streams are deleted: it takes no `retention_ms` or `retention_bytes`, nor an owner, and the node's own `retention_bytes` is refused beside it, since each would cut a stream in the middle, where its events cannot be read; the old engine trimmed it at an arena's start. That a stream is kept whole is a fact of the stream (`Stream::whole`), set once by the append that opens it (the high bit of its op's kind, said by the node that took the write from its class), kept by snapshots (L0CSNP27) and moves, and no node's config takes it back; an append that says so to a stream that holds batches and is not whole is refused (`Refusal::Whole`), so an extents class is to be set before its first write. A whole stream takes no batch with a dedup key from any node. A move sends the mark with the stream's first chunk (as a lead byte on its name that an older cell reads as damage and refuses), before its batches, and a delete ends it: the stream is opened again as its next append says. Until they are back an operator who needs them runs one node, and loses what the other two give: writes and reads stop while it is down, and a lost disk takes what the object store's archive does not have yet. Scenarios removed: the agents' scenarios of several nodes; those of the Kafka listener and of the Claude Agent SDK and LangGraph stores run on one node.
- **A one-node file backup and its restore (`backup`): dropped.** The cell's archive covers it: an object store, a directory (`file:///dir`) included, and `leader0-node restore` from it. `leader0-node backup` is refused by name. Scenarios removed: "The operator backs up a stopped Community node, wipes it, and restores it: every acknowledged event and the saved positions come back"; "A restore killed in the middle leaves a node that refuses to start until the restore is run again, which finishes it"; "A restore killed in the middle and run again with another backup file of the same length is refused, and finishes with its own file's streams alone"; "A backup file <how> is refused, and the node is left empty"; "The operator backs up a stopped node that has an object store: the file holds its disk, and says the store is not in it". The archive's own scenarios (`archive.feature`) hold a restore's promise.
- **Fair group filling between prefixes.** Until it is back one busy prefix can make a small writer under another wait behind its backlog. Scenarios removed: "A small writer is acknowledged ahead of a neighbour's backlog of several groups". They come back with the feature.
- **A bound on when deleted bytes leave the disk and the store (`delete_within_ms`, and a store's retention).** Until it is back there is no promise when deleted or expired bytes are gone from the disk or the store, and the store is told of neither a delete nor retention. Near a full disk a delete frees no room soon: it waits for the log's oldest segments to go. Scenarios removed: "A delete's rewrite of old batches past a dedup key's hides it from no restart within the window"; "A delete reaches the store as a mark, and the packs are rid of the deleted stream's bytes"; "Retention reaches the store as a mark, and the packs are rid of what it dropped"; "Writes are refused near a full disk, taken again once a delete frees room, and nothing acknowledged is lost". They come back with the feature.
- **A key for each node (`node_key`, `require_node_keys`).** Until it is back nodes are told apart by the shared peer token alone: one node cannot be shut out without changing it on all. Scenarios removed: "A node whose key the operator takes out of the list is refused by the others, which go on". They come back with the feature.
- **Tiered streams (`tier`, `remote_retention_ms`).** Until they are back no stream can keep history in the object store that has left the disk, and be read from there. Scenarios removed: "A tiered stream read from the start after its age limit on the node is served whole from the store, and listed"; "A tiered stream's writer goes on past the age limit while what is past it leaves the disk, through kills, and a cursor reads it all back"; "A tiered stream reads whole across a compaction of its pack, the node killed, and the node replaced empty"; "With the store unreachable a tiered stream stays on the node, and a mirrored one goes by its age limit"; "Restarted with the store unreachable, a node reads a tiered stream it holds from its disk"; "With the store unreachable a tiered stream's delete is refused, to be tried again, and a mirrored one's goes through"; "A tiered stream kept in the store for a time loses its oldest batches there, and a read says where it begins". They come back with the feature.
- **A busy stream's own packs and a limit on uploads (`split_stream_bytes`, `upload_bytes_per_sec`).** Until they are back a busy stream shares its packs with the others, and uploads cannot be slowed to spare appends. Scenarios removed: "A busy stream's batches go to packs of its own, so its age limit leaves the other streams' packs as they were, and they read whole"; "With an upload limit, appends keep their latency while a backlog uploads, and the node says its uploads waited". They come back with the feature.
- **Moving a tenant from one cell to another.** The mover is built (`crates/cell/src/mover.rs`, the model `CellMove`), and no command runs it. Until it is, a cell's tenants stay in it: more capacity is a new cell for new tenants. Nor does a cell take a node out for good or a fourth node: it is of the nodes its configs name, one or three (`leader0-node voters` and `place` are refused by name; docs/runbooks/replace-a-node.md).
- **A panicking append failing alone.** A panic in a read's job fails that read (`node::caught`) and the node goes on; a panic on the log's thread aborts the node (`panics`), which restarts whole. An append that panics in the node's loop ends the node (exit status 101) too: one bad append takes it down, and what it acknowledged is held when it comes back (`panic.feature`).
- **Idle streams leaving memory (`dormant_after_ms`, `hot_streams_bytes`).** Until it is back the node's memory grows with every stream that was ever written, idle or not. Scenarios removed: "Streams that come faster than their segment fills leave RAM all the same"; "A million streams of one batch each, read in random order, then a restart" (a cell peaks at 922 MiB there, where the bound was 640).
- **A bound on what retention copies forward (`copy_ratio`): dropped.** A cell copies nothing forward in its log: what streams keep past the cap is in a file of its own (`old-N`), at most half the cap. Scenarios removed: "A node says at its start that its streams retain most of its cap"; "A node whose streams retain half of its cap says nothing of it"; "A node told to bound its copies copies forward no more than it takes in"; "A node whose class of streams retains more than its copies allow says so when it first cuts one"; "A node whose streams retain more than its copies allow cuts them, with no copy_ratio set".
- **Some metrics (index entries in memory, what appends waited for, peer links).** The appends per token prefix are back (`leader0_token_appends_total` and `leader0_token_append_bytes_total`, "Metrics and positions that do not grow with the sessions"). Until the rest are back an operator cannot see what the index takes, what held up an append, or whether a peer's link is up. Scenarios removed: "A node counts what its index holds in RAM"; "A node says what its appends waited for and who held it up"; "A node closes its idle connections to its peers, says they are up, and opens them again for an append".

## Not implemented

* Storage is one segment log per node (`crates/storage`): segments, index files, a
  manifest, recovery, the node cap and each stream's own retention (the segment cleaner
  above). A compacted stream keeps each key's newest value in a snapshot; segments are not
  rewritten by key. The only cold tier is the object store of a class that says `tier`
  ("Tiered streams"); no other stream leaves a node's disk. For every other stream the
  off-site archive ("The off-site archive") is a copy for a restore, not a tier: nothing is
  read from it while the cluster runs.
* Placement ("A stream's nodes", "Changing the list of nodes"): a stream is on 3 nodes chosen
  by a hash, one per failure domain, and moves when an operator changes the list. There is no
  controller that moves streams by load or size. Zones are looked at only in a list with
  placement groups that says so, and no stream is then in two regions ("Placement groups"); a move still waits for
  every node.
  A node that stays unreachable is replaced by the control plane's leader when `replace_after_ms`
  is set ("Replacing a node that stays unreachable").
* Security: a config's tokens are static; a tenant's keys are issued and revoked through the
  control plane ("The control plane"). TLS is opt-in ("TLS"). A scoped token is confined to
  stream prefixes ("Tenants: scoped tokens"); there is no per-writer authorization within a
  stream. A tenant's quota is its class's `stored_bytes`; a config's token has none.
* A live feed of several streams (`Kind::SubscribeMany`) starts at now and has no position to resume from; a feed of one stream from a cursor (`Kind::Subscribe`) has both resume and failover ("A live feed from a cursor"). Repair follows each peer's log from a
  cursor kept in the checkpoint across restarts (a new data directory from 0), not by
  Merkle ranges.
