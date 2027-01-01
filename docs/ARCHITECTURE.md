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

## The control plane: tenants and keys as the cluster's own state

- **A log of commands**, replicated by Raft (`openraft`, chosen in `private:results/control.md`) over
  the peers' own connections (`Kind::Raft`, a peer's alone). A command is answered once a
  majority of the voters (below) holds it on disk and the leader has applied it; a command the state refuses is
  committed too and changes nothing. The log and the votes are files of checked records under
  `<data_dir>/control`, synced before a node answers for them.
- **Its timing is the config's:** `control_heartbeat_ms` (250 ms by default) and
  `control_election_ms` (`[1000, 2000]`), each election timeout drawn from that range and
  above the heartbeat, or the node does not start. A dead leader is replaced in two to three
  times the range's end (2 to 6 s by default). A vote is synced by the candidate and each voter
  before it counts, so the range's start must be above what a sync of `<data_dir>/control`
  takes under load: with the library's 250 to 500 ms, a loaded disk let no election end
  (`consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`).
- **A tenant's streams are those under `<id>/`.** The service names the prefix, and ids hold
  no `/`, so no tenant's prefix reaches another's.
- **Deleting a tenant** stops its keys and drops its class. Its streams stay as they are,
  with no class any more (nothing trims them): `leader0-node streams --prefix <id>/` names
  them, and whoever deleted the tenant deletes each as any stream is deleted
  (`Control::Delete`, with the cluster's token). So the id is kept as deleted and is no
  tenant's again: a tenant created under it would read what the other left.
- **A key is `pk_<tenant>_<key>_<secret>`**, printed once when it is issued. The state holds
  the SHA-256 of the secret. A key's id is issued once in a tenant's life: a revoked key stays
  revoked though the command that issued it arrives again. The same key issued again, while
  it is good, is issued and changes nothing: the command line asks the next node when one
  gives no answer, and the secret it prints is the key's either way. A command refused after
  a node gave no answer may be the first try's own doing ("no such key" for a revocation that
  took), and the command line says so.
- **Every node answers for a key from its own copy**, at the hello and again at every request,
  so a revoked key stops on connections that are open. A live feed is a request for as long
  as its connection lives: the node it was opened on (one of the stream's, or one that carries
  the feed of one of them) asks again before it reads what it will push, and every quarter of
  a lease while there is nothing to push, and ends the feed with the refusal
  (`Node::feed_goes_on`; what it had read before may still arrive). A node takes keys only while it has
  confirmed its copy with the leader within the lease (`LEASE_MS`, 10 s; it asks every quarter
  of it), counted from when it asked (`KeyLease` (`private:crates/models-private/src/control_tenants.rs`)): no node takes a key a
  lease after its revocation was committed, and a node cut off from the others takes none
  after a lease. Tokens of the config file are untouched by any of this: they are compared
  first, so one shaped like a key (`pk_prod_ingest_8f3a`) is the token it was, and a node
  with `control: false` takes no key.

- **Both doors of the gateway take a key** beside the tokens of their config, which go on as
  they were (`gateway::Keys`). A token shaped as a key that is none of the config's is asked
  of the nodes (`Control::Scope`, for the cluster's own token and peers only: a node tells
  what a key opens to no tenant). The nodes are asked in turn: one that takes the key is
  believed, one that does not may be cut off and the next is asked, one that is down is
  passed over. The gateway goes by the answer for `KEY_TTL` (1 s) and asks again at the next
  request after that, on a connection that stays open too; a feed and an HTTP tail ask as
  they go. It keeps the answers of 10,000 keys, each under a digest of the token. A key's
  tenant is confined to `<tenant>/` as a config's token is to its prefixes, counted and
  metered to that prefix's ledger (`GET /v1/usage` answers for it), and held to its class's
  `append_bytes_per_s` across the cluster (Fair shares).
- **A batch sent again is metered once.** A node that held the batch answers `Duplicate` (as
  durable as `Ok`), and an append of the frames door, or of the HTTP door with an
  `Idempotency-Key`, is metered if any node it was sent to says `Ok`: once, after the tenant was
  answered too. A batch may be answered `Duplicate` every time, and is then never metered, the
  tenant's favour, if it was first stored by an attempt that ended `Unknown` (too few copies in
  time, or its answer to the gateway lost), if two nodes were sent it at once (by its tenant, or by
  the gateway when the first was slow) and each held it when the other's copy came, if a repair
  pass brought it to a peer before its own replicate did, or if the gateway stopped before a slower
  node's `Ok`. One acknowledged on fewer copies than a majority of the stream's nodes and sent
  again to a node that has none of them is new to it, `Ok`, and metered again. An event the HTTP
  door sends in several batches (over 1 MiB encoded) is metered by the request that is answered for
  it and stored any of them (`Producer::stored`): twice if two at once stored some each, never if
  one that failed stored all. That door's other appends, which have no identity of the client's,
  are metered each time, one with a `Leader0-Dedup-Id` too.
- **A tenant's quota** is its class's `stored_bytes` (`leader0-node class --stored-bytes`):
  the bytes its streams hold on the nodes' disks, every copy counted (a tenant on three
  copies stores three times its events, and is billed so). A gateway sums what each node
  says the tenant's prefix holds (`Control::Stored`), goes by the sum for 10 s
  (`Keys::quota_ttl`), and takes no append from a tenant at its quota: 507 with the two
  numbers at the HTTP door, `Rejected` over frames. Reads and deletes go on, and a delete
  frees the quota at the next sum. A tenant passes its quota by at most what it appends in
  those 10 s (its rate bounds that); nodes that do not answer count nothing, so a tenant is
  never refused on no evidence, and if none answers the last sum stands. When the sum is 10 s
  old one request asks again and the others go by it meanwhile. The quota is checked before
  the batch is looked at: a retry of a batch the nodes already hold is refused like a new
  one (`Rejected` over frames, which a producer otherwise reads as a conflict), so a producer
  at its quota cannot learn that its last batch was stored until the tenant deletes. A
  config's token has no quota.
- **A tenant's quota of streams** is its class's `streams` (`leader0-node class --streams`):
  a gateway takes no append that would start a stream past it (507, "holds n of q streams",
  at the HTTP door; `Rejected` over frames), and appends to the streams it holds go on. The
  gateway lists the tenant's streams from the nodes (`Control::Streams`) every 10 s
  (`Keys::quota_ttl`) and counts a stream it lets start from then; a tenant passes its quota
  by at most the streams it starts through other gateways in those 10 s. A delete frees a
  stream's place at the next list. With no list (the nodes cannot give one), the last stands,
  and with none nothing is refused. A quota of streams is format 6 of the control plane's
  snapshot (`control::VERSION`), which a release before it refuses.
- **A class changed after a key is issued** (a quota or rate tightened) reaches a gateway
  within `LEASE_MS + KEY_TTL` (11 s), as a revocation does (below): the gateway goes by a
  node's answer about the key, scope and class together, for a second, and a node answers
  from a copy confirmed within the lease.
- **A revoked key stops at a gateway within `LEASE_MS + KEY_TTL`** (11 s) of the revocation
  being committed: no node says it is good a lease after, and the gateway goes by a node's
  yes for a second (`KeyLease`, `GwBounded`). A node whose copy is not confirmed
  within the lease answers that it cannot say, which is not that there is no such key
  (`Plane::said`). With no node that can say (none in reach, or the ones in reach cut off
  from the control plane's leader), a key opens nothing and its holder is told that it could
  not be checked (503 at the HTTP door, an error to a hello and to a request, `Unknown` to
  an append, which the SDK sends again), not that it is bad (401, the connection ended at
  its hello, `Rejected`). An HTTP tail of a quiet stream may stay open, sending nothing but its keep-alive, a
  keep-alive (15 s) longer.

- **The first start names them**: `control_voters` in every node's config, 3 (the default)
  or 5; a cluster of fewer nodes has every node vote, and an even count above two is one
  less. One node of each failure domain in turn (the domains by name, their nodes by id), so
  a domain lost takes as few voters as it can; the same set whatever order a config lists the
  nodes in. The set is the log's first entry, which must be the same on every node: a node's
  probe answer names its voters, and a first start waits, logging "a peer's config names
  other voters", while two configs disagree. Any other count is refused at the start.
- **Then the log says who votes, not the config.** Changing `control_voters` later changes
  nothing. The leader adds every node of the list that the log lacks as a learner, and removes
  a learner the list leaves out (`Consensus::reconcile`, after each confirmation that succeeded, in a task of its own so that
  a change waiting on the voters holds up no confirmation); a voter
  the list leaves out stays a voter until an operator changes it, or, with `replace_voters_after_ms`,
  the leader does (below).
- **An operator changes the voters one at a time**, through any node (`leader0-node voters
  --cluster cluster.json [--promote ID | --demote ID | --replace DEAD --with ID]`,
  `Control::Voters`, the cluster's token; it prints the leader's voters, learners and leader once the log holds the
  change). A promoted learner must answer the leader and hold its log; a demotion that would
  leave fewer than three voters in a cluster of three nodes or more is refused (promote a
  learner first, or replace). `--replace` promotes, then demotes, each committed before the
  next, and the leader makes one change of the membership at a time (a rejoin, an operator's
  change, `reconcile`: `Consensus::changing`); the dead node is then a learner, and goes once the list leaves it out (`leader0-node
  place`, or `replace_after_ms`). A leader changes the voters only once it has committed an
  entry of its own term, and one change at a time (the library refuses another under way):
  each rule's absence is a failing config of the model. A refusal says "refused:". A change
  is what the log ends up holding: a step the log already holds is skipped, so a change asked
  again after an error, or the leader's own demotion (it steps down once the log holds it), is
  answered done; a leader deposed between two steps, or one with another change under way
  (the leader's own `reconcile`), leaves the rest to whoever leads next. A learner marked as a
  rejoining voter is not removed with the list: `voters` names it (`"rejoining"`), and a
  `--demote` gives the rejoin up. A replacement names a voter as `DEAD`, or is refused; the
  fewest voters a demotion may leave are counted of the membership's nodes. A wiped voter
  probes the voters the answers name as well as its config's nodes (a voter a newer list
  added).
- **With `replace_voters_after_ms` set the leader replaces a voter by itself** (`Consensus::replace_voter`,
  after each confirmation; the VoterSwap model, `crates/models/src/voter_swap.rs`): one it has not
  heard from for that long (since it leads, if it never did), one that was rejoining first; else
  one that the operator's list leaves out, up or not, the leader itself too, once it has led for as
  long (its own list may be older than its peers' when it starts). It makes the operator's `--replace`: a learner of
  the list that answers and holds the log is promoted, then the voter demoted. The learner is
  one of the failure domain with the fewest of the voters that stay, the lowest id of those. A
  leader lost between the two leaves an even set, and the next one demotes the voter gone and
  promotes no other learner; so an operator who adds voters by hand (`--promote`, twice) while one
  is gone sees that one demoted in between. With no learner to promote, an odd set stays as it is (a
  cluster of three, or of five where all vote), and of an even one, as four nodes that all vote, the
  one gone is demoted. While a voter rejoins, no other is replaced if that would leave fewer than
  three that hold the log: it waits for the rejoin, or for that node's own silence. Fewer than three voters are left to the operator, as
  one lost of two leaves no majority to make a change. A voter cut off from the leader and not
  dead is replaced too, and is a learner when it is back: no stream moves for it. Unset (the
  default), only an operator changes the voters, whatever `replace_after_ms` says of the list: that
  one takes a dead node out of the list, this one takes its vote, and either is set without the other.
  It is turned on, changed or off by a rolling restart, and what counts is the setting of the node that
  leads: with some nodes on and some off voters are replaced or not as one or the other leads, and
  nothing worse. Turned off in the middle of a swap it may leave one voter too many
  (`leader0-node voters` shows it; `--demote` the one gone). Every node must know the voter set's
  learners (message version 5) first.
- **A cluster upgraded from a release where every node voted keeps every node a voter**: its
  log says so. The operator shrinks it with `--demote`, one voter at a time, when it suits;
  nothing changes the voters by itself during a rolling upgrade, but for one gone, with
  `replace_voters_after_ms` set (above). (The alternative, a shrink at
  the first start of the new release, would be a membership change made by whichever node
  leads in the middle of the rollout.)
- **Formats.** Control-plane messages are version 5 (`consensus::WIRE`: `Change`, and a
  probe's answer names the answerer's voters). The streams' data path serves nodes of two
  releases together during a rollout; the control plane does not: a node of version 5 refuses a
  message of version 4 and the other way round, as at every `WIRE` bump before, so the control
  plane commits nothing while a majority of its voters is not on one version, and goes on once
  the rollout is past half of them. Roll the voters last and in quick succession. A store whose log made a learner is format 4 (`consensus::FORMAT`), which a node of
  the release before refuses loudly rather than take every node of its config for a voter; a
  cluster where every node votes stays format 2, and can be rolled back. A rejoin's demotion
  makes a learner too: a node that has rejoined is format 4.
- `/metrics`: `leader0_control_voter` (1 on a voter), `leader0_control_voters`,
  `leader0_control_learners`, as the node's copy of the log has them.

**A node that lost its `control/` directory rejoins as a learner** (a disk replaced, a data
directory emptied; `WipedVoter` (`crates/models/src/control.rs`)). A node that opens an empty `control/` is
gated before it takes anything in: it neither votes nor stands, and asks every other node for
its vote and how far its log goes (`Consensus::settle`). If none of them ever heard from a
leader (no entry past its log's first, no committed vote), the cluster starts
for the first time and the node initializes the log; this needs every node up once. If one
did, and a majority of each voter set the answers name (itself not counted, a learner's answer
counting for none), or every other node, answered, its directory was lost: it takes entries only
from a leader no older than the newest vote among the answers (it forgot its own), logs "the
control plane's directory is empty and the cluster has a log: rejoining as a learner", and
asks the leader to rejoin it. The leader marks it, makes it a learner (`change_membership`,
`add_learner`), waits until it holds the log, promotes it, and answers (a node that was a
learner is answered once it holds the log, and stays one; the mark in the membership is what
a leader after a lost answer promotes by); the node votes again, and once its own log names
it, logs "rejoined the control plane as a voter" (or "as a learner", a learner's rejoin) and
counts itself rejoined (`leader0_control_rejoining` 0). A leader that changes on the way does
it all again, and so does a node stopped on the way (`meta["rejoin"]` in `state.redb`).
While it is a learner, the other voters must all be up to commit (two of a cluster of three).

Other limits. The state is at most 12 MiB as a snapshot (`control::MAX_STATE_BYTES`: at least
25,000 tenants of one key each, about twice that as ids and numbers come): a node far behind
is sent it in one message, a frame, so a command that would grow it further is refused ("the
state is full") until a tenant is deleted; sending it in parts is not built. Key digests are compared for every key of the tenant at each request (64 at most).
A tenant's class (`class`) is
applied by every node from its copy, as a class `<tenant>/*` of the config file would be (its
age limit and its other rules; `Node::class`); its rate is held by the gateways, one counter
for the cluster (Fair shares), and not by a node that a key reaches directly. A
gateway asks the nodes about every string shaped as a key that is presented to it, at most
once a second a string, with one question in flight for a key (its other requests wait for
that answer) and 256 over all keys (`gateway::Asked`: keys that share one of the 256 gates wait
for each other's questions, each as long as the nodes take to answer). A node
that has confirmed no copy since it started does not know the classes: until it has (a moment
with a leader in reach; for as long as there is none), it answers "ask again" to a client's
append or read of a stream that may be a tenant's (`<id>/...` with no class in the config
file) and trims nothing of it, where taking it for a stream with no class would store what a
class refuses and serve what an age limit has ended (`Node::class_unknown`). A peer's
repair is answered meanwhile (it trims by no class the node has not learnt), so the copies of
such a stream are completed with no leader in reach. Unlike a
key, a class does not lapse with the lease: a node cut off keeps the last class it learnt, as
it keeps a class of its config file. A class changed meanwhile (an age limit raised is the
one that matters: the node still trims by the shorter) takes effect there when the node is
back; refusing a tenant's appends on every node that lost the leader would be the outage. Clocks: a node counts its lease on its own monotonic
clock, from its own question, so a wall clock that is stepped and the difference between two
nodes' clocks do not move the bound; what does is that clock's drift over one lease, and a
machine suspended and thawed (the clock stands still: it takes keys for the rest of its lease).
A key's expiry (`expires_ms`) is a date, by each node's wall clock.

### The control plane's voters

A fixed set of nodes votes (`consensus::voter_set`; the Voters model,
`crates/models/src/voters.rs`); every other node of the list is a **learner**: it holds and
applies the committed log and answers reads from its copy as a voter does, and it never votes,
stands for election or counts toward a commit. A command waits on a majority of the voters
alone, so a cluster grows without every node joining every vote, and a learner down changes
nothing.

- **The first start names them**: `control_voters` in every node's config, 3 (the default)
  or 5; a cluster of fewer nodes has every node vote, and an even count above two is one
  less. One node of each failure domain in turn (the domains by name, their nodes by id), so
  a domain lost takes as few voters as it can; the same set whatever order a config lists the
  nodes in. The set is the log's first entry, which must be the same on every node: a node's
  probe answer names its voters, and a first start waits, logging "a peer's config names
  other voters", while two configs disagree. Any other count is refused at the start.
- **Then the log says who votes, not the config.** Changing `control_voters` later changes
  nothing. The leader adds every node of the list that the log lacks as a learner, and removes
  a learner the list leaves out (`Consensus::reconcile`, after each confirmation that succeeded, in a task of its own so that
  a change waiting on the voters holds up no confirmation); a voter
  the list leaves out stays a voter until an operator changes it, or, with `replace_voters_after_ms`,
  the leader does (below).
- **An operator changes the voters one at a time**, through any node (`leader0-node voters
  --cluster cluster.json [--promote ID | --demote ID | --replace DEAD --with ID]`,
  `Control::Voters`, the cluster's token; it prints the leader's voters, learners and leader once the log holds the
  change). A promoted learner must answer the leader and hold its log; a demotion that would
  leave fewer than three voters in a cluster of three nodes or more is refused (promote a
  learner first, or replace). `--replace` promotes, then demotes, each committed before the
  next, and the leader makes one change of the membership at a time (a rejoin, an operator's
  change, `reconcile`: `Consensus::changing`); the dead node is then a learner, and goes once the list leaves it out (`leader0-node
  place`, or `replace_after_ms`). A leader changes the voters only once it has committed an
  entry of its own term, and one change at a time (the library refuses another under way):
  each rule's absence is a failing config of the model. A refusal says "refused:". A change
  is what the log ends up holding: a step the log already holds is skipped, so a change asked
  again after an error, or the leader's own demotion (it steps down once the log holds it), is
  answered done; a leader deposed between two steps, or one with another change under way
  (the leader's own `reconcile`), leaves the rest to whoever leads next. A learner marked as a
  rejoining voter is not removed with the list: `voters` names it (`"rejoining"`), and a
  `--demote` gives the rejoin up. A replacement names a voter as `DEAD`, or is refused; the
  fewest voters a demotion may leave are counted of the membership's nodes. A wiped voter
  probes the voters the answers name as well as its config's nodes (a voter a newer list
  added).
- **With `replace_voters_after_ms` set the leader replaces a voter by itself** (`Consensus::replace_voter`,
  after each confirmation; the VoterSwap model, `crates/models/src/voter_swap.rs`): one it has not
  heard from for that long (since it leads, if it never did), one that was rejoining first; else
  one that the operator's list leaves out, up or not, the leader itself too, once it has led for as
  long (its own list may be older than its peers' when it starts). It makes the operator's `--replace`: a learner of
  the list that answers and holds the log is promoted, then the voter demoted. The learner is
  one of the failure domain with the fewest of the voters that stay, the lowest id of those. A
  leader lost between the two leaves an even set, and the next one demotes the voter gone and
  promotes no other learner; so an operator who adds voters by hand (`--promote`, twice) while one
  is gone sees that one demoted in between. With no learner to promote, an odd set stays as it is (a
  cluster of three, or of five where all vote), and of an even one, as four nodes that all vote, the
  one gone is demoted. While a voter rejoins, no other is replaced if that would leave fewer than
  three that hold the log: it waits for the rejoin, or for that node's own silence. Fewer than three voters are left to the operator, as
  one lost of two leaves no majority to make a change. A voter cut off from the leader and not
  dead is replaced too, and is a learner when it is back: no stream moves for it. Unset (the
  default), only an operator changes the voters, whatever `replace_after_ms` says of the list: that
  one takes a dead node out of the list, this one takes its vote, and either is set without the other.
  It is turned on, changed or off by a rolling restart, and what counts is the setting of the node that
  leads: with some nodes on and some off voters are replaced or not as one or the other leads, and
  nothing worse. Turned off in the middle of a swap it may leave one voter too many
  (`leader0-node voters` shows it; `--demote` the one gone). Every node must know the voter set's
  learners (message version 5) first.
- **A cluster upgraded from a release where every node voted keeps every node a voter**: its
  log says so. The operator shrinks it with `--demote`, one voter at a time, when it suits;
  nothing changes the voters by itself during a rolling upgrade, but for one gone, with
  `replace_voters_after_ms` set (above). (The alternative, a shrink at
  the first start of the new release, would be a membership change made by whichever node
  leads in the middle of the rollout.)
- **Formats.** Control-plane messages are version 5 (`consensus::WIRE`: `Change`, and a
  probe's answer names the answerer's voters). The streams' data path serves nodes of two
  releases together during a rollout; the control plane does not: a node of version 5 refuses a
  message of version 4 and the other way round, as at every `WIRE` bump before, so the control
  plane commits nothing while a majority of its voters is not on one version, and goes on once
  the rollout is past half of them. Roll the voters last and in quick succession. A store whose log made a learner is format 4 (`consensus::FORMAT`), which a node of
  the release before refuses loudly rather than take every node of its config for a voter; a
  cluster where every node votes stays format 2, and can be rolled back. A rejoin's demotion
  makes a learner too: a node that has rejoined is format 4.
- `/metrics`: `leader0_control_voter` (1 on a voter), `leader0_control_voters`,
  `leader0_control_learners`, as the node's copy of the log has them.

**A node that lost its `control/` directory rejoins as a learner** (a disk replaced, a data
directory emptied; `WipedVoter` (`crates/models/src/control.rs`)). A node that opens an empty `control/` is
gated before it takes anything in: it neither votes nor stands, and asks every other node for
its vote and how far its log goes (`Consensus::settle`). If none of them ever heard from a
leader (no entry past its log's first, no committed vote), the cluster starts
for the first time and the node initializes the log; this needs every node up once. If one
did, and a majority of each voter set the answers name (itself not counted, a learner's answer
counting for none), or every other node, answered, its directory was lost: it takes entries only
from a leader no older than the newest vote among the answers (it forgot its own), logs "the
control plane's directory is empty and the cluster has a log: rejoining as a learner", and
asks the leader to rejoin it. The leader marks it, makes it a learner (`change_membership`,
`add_learner`), waits until it holds the log, promotes it, and answers (a node that was a
learner is answered once it holds the log, and stays one; the mark in the membership is what
a leader after a lost answer promotes by); the node votes again, and once its own log names
it, logs "rejoined the control plane as a voter" (or "as a learner", a learner's rejoin) and
counts itself rejoined (`leader0_control_rejoining` 0). A leader that changes on the way does
it all again, and so does a node stopped on the way (`meta["rejoin"]` in `state.redb`).
While it is a learner, the other voters must all be up to commit (two of a cluster of three).

During a cluster's first start, a node whose probe round ends after the others have formed
(a slow start, a late network) is taken for a lost directory, as it must be (the two look the
same), and rejoins the same way. Until a leader clears and promotes it, a few tens of
milliseconds (median 15 ms from its decision, at most 221 ms of five nodes, measured in
process; spec/README.md), the cluster tolerates one failure fewer: lose the leader then, with a majority gated, and no leader is
elected until it comes back or an operator steps in.

Two directories lost at once, before the first is back: a node that is itself rejoining
answers with a vote it does not remember, so its answer gives no floor and counts for none
(`consensus::told`). Of five voters, each finds a majority of them in the three others and
rejoins. Of three voters, each has one such answer, the other's, and waits for good (learners'
answers count for none): safe, but the
control plane is down until an operator restores one of the two directories (or the third
node's, copied while it is stopped).

Other limits. The state is at most 12 MiB as a snapshot (`control::MAX_STATE_BYTES`: at least
25,000 tenants of one key each, about twice that as ids and numbers come): a node far behind
is sent it in one message, a frame, so a command that would grow it further is refused ("the
state is full") until a tenant is deleted; sending it in parts is not built. Key digests are compared for every key of the tenant at each request (64 at most).
A tenant's class (`class`) is
applied by every node from its copy, as a class `<tenant>/*` of the config file would be (its
age limit and its other rules; `Node::class`); its rate is held by the gateways, one counter
for the cluster (Fair shares), and not by a node that a key reaches directly. A
gateway asks the nodes about every string shaped as a key that is presented to it, at most
once a second a string, with one question in flight for a key (its other requests wait for
that answer) and 256 over all keys (`gateway::Asked`: keys that share one of the 256 gates wait
for each other's questions, each as long as the nodes take to answer). A node
that has confirmed no copy since it started does not know the classes: until it has (a moment
with a leader in reach; for as long as there is none), it answers "ask again" to a client's
append or read of a stream that may be a tenant's (`<id>/...` with no class in the config
file) and trims nothing of it, where taking it for a stream with no class would store what a
class refuses and serve what an age limit has ended (`Node::class_unknown`). A peer's
repair is answered meanwhile (it trims by no class the node has not learnt), so the copies of
such a stream are completed with no leader in reach. Unlike a
key, a class does not lapse with the lease: a node cut off keeps the last class it learnt, as
it keeps a class of its config file. A class changed meanwhile (an age limit raised is the
one that matters: the node still trims by the shorter) takes effect there when the node is
back; refusing a tenant's appends on every node that lost the leader would be the outage. Clocks: a node counts its lease on its own monotonic
clock, from its own question, so a wall clock that is stepped and the difference between two
nodes' clocks do not move the bound; what does is that clock's drift over one lease, and a
machine suspended and thawed (the clock stands still: it takes keys for the rest of its lease).
A key's expiry (`expires_ms`) is a date, by each node's wall clock.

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

## A stream's nodes: more nodes than copies

A cluster grows past three nodes for room, which it only gains if a stream is stored on some of
the nodes and not on all. A stream is on `target_copies` nodes (3), or as many as its config's
`copies` names (`streams: {"scratch/*": {"copies": 2}}`), whatever the cluster's size
(`placement::nodes_of`, `Node::holds`; Placement (crates/models/src/mesh_b.rs)).

- **Which nodes: a hash of the stream's name and each node's id** (rendezvous hashing: the
  heaviest nodes take the stream), one node per failure domain, as an ack counts copies. Every
  node computes it from its own config, so nothing is stored or agreed on per stream, and a
  node added to the list takes a share of the streams without moving any between the others.
  In a cluster of no more nodes than copies, each in its own failure domain, every node holds
  every stream, as before.
  A node keeps the answers for the streams it was last asked for, with the list (`node::placed`).
- **Only a stream's nodes store it.** One of them accepts an append, takes its own copy and
  hands the batch to the others; the ack's copies are among them. A node asked to replicate a
  batch of a stream it does not hold refuses, and repair fetches only the logs of the streams
  a node holds.
- **Any node still answers for any stream.** A node that does not hold the stream passes the
  request to one that does, the first in the stream's order that answers, and returns its
  answer: appends, reads by cursor or by time, the end of a stream, a compacted stream's
  values, a delete, and a live feed of the stream (carried over one link a client connection
  and node, `relay_link`, within the client connection's `CONN_OUT_BYTES`, and ended when the
  client goes: docs/MEMORY.md). A request that a peer passed on is never passed on again. An
  append through such a node costs one more hop; `leader0_forwarded_total` counts them.
- **The nodes' own streams are on every node** (`__positions`, `__floors`): a reader's
  position is committed on any node, durable on a majority of the copies it makes at once and
  taken to the rest by repair (a read of it on another node a moment later may be the one
  before); a delete's record reaches every node, so a node that takes a stream later (a
  changed list) already knows what was deleted.
- **A delete asks the stream's nodes** for its writers and its owner, and returns once each of
  them that answered has applied it, those the stream is leaving too. One that did not answer, or
  takes longer than a timeout to store it, has it a moment later, or from repair. A conflict under one identity is settled by a majority of the stream's
  nodes.

Limits.
- **Nodes that go by their configs need the same list of nodes, `target_copies` and `copies`
  of every class**, and nothing checks the configs against each other. Nodes that disagree
  store a stream in different places: a node refuses what its own list does not give it, so
  nothing is lost, and appends through the disagreeing nodes are not acknowledged. A request
  a peer passes to a node that, by its own list, does not hold the stream is answered with an
  error, not as if the stream were empty (except where the stream ends, which a delete asks
  of every node on its own account). A list given by `leader0-node place` says how many nodes
  a stream is on, so nodes that go by one list agree ("Changing the list of nodes", below);
  the command stops if the configs it would take that from differ.
- **The stream's first node that answers is the one a request passed on gets**, as a client
  that asked that node itself would: one that came back empty and is still repairing answers
  with what it has so far. An append whose outcome that node cannot say goes on to the
  stream's next node. A node that does not answer costs the requests passed to it one RPC
  timeout, then is left alone for a moment.
- **The gateway's frames door goes past a node that does not answer** (frozen: it takes the
  request and says nothing) within one RPC timeout, since a tenant's SDK waits that long for the
  gateway. Each node is sent an append once (`MeshClient::append_round`). Where no node names a
  leader it is hedged; where they name one it is not (each node passes it to that leader, which
  would log it twice), and it moves off a silent node to the leader the others name, as the
  SDK's own does. A read is asked of one more node for each third of the timeout
  it waits (`MeshClient::ask_in_turn`), so a read slower than that is served more than once. A
  feed's connection, and a delete's, is dialled the same way: a dial asks nothing of a node. A
  commit of a reader's position and a delete are on one node at a time: the first one after a
  node freezes with its connection open can time out at the tenant. A node asked for the list of
  streams, or given a delete, asks all its peers at once (`Node::ask_peers`): about one timeout
  for those that do not answer, and once their links are let go, the third of one a dial is given.
  Where the frozen node is the first the gateway asks, that comes on top of the gateway's own wait
  for it, and the list or delete can time out at the tenant (the delete's outcome is then
  unknown); the next ones do not, at a node whose link to the frozen one was let go.
- **Upgrading a cluster of more nodes than `target_copies`**: a node of the version before
  still stores what a client hands it and copies it to peers of its own choosing, and the
  upgraded nodes that are not the stream's refuse those copies. Until every node is upgraded,
  an append through an old node may not be acknowledged, and one acknowledged on two old
  nodes is read only once one of the stream's nodes has fetched it in repair. Upgrade every
  node before relying on reads through any node.
- **A class of one copy** (`copies: 1`) takes appends that ask for one copy. The SDK's
  producer asks for two; such a class is for writers that set their own.
- **The list changes only by `leader0-node place`** ("Changing the list of nodes", below), or
  by the control plane's leader with `replace_after_ms` ("Replacing a node that stays
  unreachable"). A
  node whose config alone names more nodes than its peers' do takes its share of new appends
  and nothing the streams' other nodes hold.
- **`target_copies` changed its meaning** for a cluster of more than `target_copies` nodes:
  it was the copies an append made at once while repair took every batch to every node, and
  is now the nodes that hold a stream. On an upgrade of such a cluster, the nodes that are no
  longer a stream's keep what they have of it until retention turns their logs over.
- **There is no feed of every stream.** A feed names its streams (`Kind::Subscribe`: one,
  from a cursor; `Kind::SubscribeMany`: a set, from now), and a request that names none is
  refused (`PEER_PROTOCOL` 6): of every stream it was every tenant's, with no position to
  resume from.
- **A client asks where a stream is** (`Control::Nodes`, to any token that reads or writes
  the stream; `MeshClient::nodes_of`), and sends to its nodes itself. The SDK's producer
  sends to the stream's first node, so the append is taken there and a stream's producers
  still meet one dedup index; it asks again when that node passes an append on, and, when
  another node takes one in its place, at most every 10 seconds. Its consumer
  reads from the stream's nodes only, and asks again every 10 seconds, after an error, and
  before it is caught up.
  `Client::end`, and a reader that starts at a time, ask the stream's nodes and count their
  answers (`Client::cursor_at`, crates/models/src/start_time.rs): two answers through nodes
  that pass the question on can be one node's end. A stream's first request costs one more
  round trip; a request to any other node is still passed on, as before. Nodes of a version
  that does not say where a stream is: producers and consumers work as before, and
  `Client::end` and a start at a time are errors. Upgrade nodes before clients. The Go client's consumer reads
  from the stream's nodes as the Rust one does (a node it was not given is not read from, and
  counts in how many must answer); its producer asks where the stream is too.
  Until a node says, a producer asks for as many copies as its client has addresses, two at
  most: give it two addresses or more, or a batch sent then may be on one node alone.
- **A node may say which leader it follows** (`follows` in the same answer: the leader's id, or
  null for none, and the node's term), where the nodes of a cluster elect one. A producer's appends
  that wait 50 ms, none of them stored, have the client ask their node and one other, and go to the
  leader the other names if their own node is silent, follows none or is behind
  (crates/wire/src/client/follow.rs; `Follow` in crates/models; clients/ARCHITECTURE.md, R21). No
  node here follows a leader, any node takes an append: they leave the field out, and their clients
  do as they did, but that they ask a second node where a stream is after 25 ms.
- One node of a failure domain holds a stream. A cluster whose nodes share domains has fewer
  holders per stream than `copies`, as it had fewer copies per ack.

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

## Changing the list of nodes: streams move

An operator adds nodes to a cluster that holds data, or takes one out, by giving every node a
new list of the cluster's nodes: `leader0-node place --cluster cluster.json --nodes nodes.json`
(`Control::Place`, `Node::adopt_list`; Placement (crates/models/src/mesh_b.rs)). Streams then move by themselves: to
the nodes the list adds, and off the nodes it leaves out.

- **A list has a version**, one above the newest any node goes by. A node goes by the newest
  list it has seen: the operator's command sends it to every node, and a node it did not reach
  takes it from a peer in its next repair pass. The ask names the list the asker goes by, by its
  version and a hash of all of it (of a config's list, all but the addresses), and a peer that
  goes by that one says so in place of sending it, with the list before for a node that has not
  settled and may have skipped it (`NodeOf::ask_list`; ListPull,
  crates/models/src/list_pull.rs). Of two lists given one version, every node ends on the same
  one. The list is in `<data_dir>/streams.redb` (`Db::placement`: format 9, the one a node
  reads; another release's is refused by name;
  `placement.json` before streams.redb 11, carried into it at the first start) before a node
  goes by it, and replaces the peers of its config from then on, across restarts.
- **The list given through the control plane's log**, if `place_through_log` is set (off by default;
  needs `control`; `Node::place_logged`; ListLog, `crates/models/src/list_log.rs`). Off, the command
  hands the list to each node, as above. On, a node sent a list looks
  whether it could go by it, commits it (`Command::Replace`, the command the leader replaces a
  node with), and only then goes by it. The log takes a list made from its last one or newer, so
  of two lists given one version, by two operators or by one and the leader, one is the
  cluster's and the other is refused everywhere. A list asked for again is answered as given.
  Every node goes by the list its copy of the log holds, looked at after each confirmation
  (2.5 s): a node that was down has it once it is back, whichever nodes are up. The log says which
  list each was made from, the leader's replacements too, so that node counts one it skipped as it would by
  a peer's answer (SkippedLists rule `log_says`); a state that holds one is snapshot format 11.
  A leader that stops meanwhile costs an election: the node asks again for up to 15 s. A node that knows
  of no list as new as the one before the list asked for declines, and learns that one first.
  - **It needs a majority of the voters.** Without one no node takes the list, forced or not, nor
    before the control plane's first start (it takes every node of the config). A cluster that lost its
    majority for good is given one with `control` off (a step of releases up to 0.10; a cell has none: docs/runbooks/replace-a-node.md).
  - **A voter that the list leaves out does not count towards that majority for long.** A node dials its
    list's nodes alone, so of three voters with one left out, the other two must be up: the third, back, is not
    asked for its vote. So the voters change before the list does (a step of releases up to 0.10; a cell has none: docs/runbooks/replace-a-node.md).
  - **It is on at every node or at none.** A node with it off takes a list
    handed to it that the log may have refused, so while the nodes that answer differ (the `logged` of a
    `Placement` answer) `place` names them and gives nothing, forced or not. It is turned on or off by a
    rolling restart, begun once every node goes by one list and has settled; no list is given
    until it is over. Turned off, the next list is made
    above the ones the nodes go by, which must be the log's last: a list that they refuse is left behind
    by giving another, with the setting still on, before it is turned off.
  - **A list some nodes cannot go by** (they hold plain writes of a class it makes owned) stays the log's
    last: they say so in their log and stay on their own. The next list is given above it (the
    `logged` of an answer is the version the log gave last), with `--force`, as no node settles while one
    answers with an older list, and the leader replaces no node till then.
  - **The log's last list counts before any node goes by it.** A node goes by it at its next confirmation,
    and says until then that it settled under the one before. So the `logged` of the answers counts as the
    newest list where `place` looks who has settled (`unsettled`, ListLog rule `gate`): a list that no node
    goes by yet stands in the way of the next.
  - A list is at most 16 KiB in the log for each 32 of its nodes (`control::list_bound`), and so is the one
    before it.
- **A list says how it places streams** (`proto::Rules`): `target_copies`, the `copies` of
  each class, and the number of its placement scheme (1: `placement::nodes_of`). They no
  longer come from each node's config once a list is given. `place` takes the nodes alone
  (a JSON array: streams are placed as the newest list says) or
  `{"nodes": [...], "target_copies": 3, "copies": {"scratch/*": 2}}`, with
  `"owned": {"sessions/*": true}` for the owned classes (below; a list naming any is of
  scheme 2, which a node of a release before refuses), and a `group` for each node of a
  larger cluster (scheme 3: "Placement groups", below), spread over zones if it says so
  (`"zones": true`, scheme 5). A node refuses a list of a scheme it
  does not know, of 0 copies, or whose groups cannot hold a stream's copies: it stays on its own list and takes nothing that list does not
  give it. A node's config still names its classes' retention.
- **The command says which nodes did not take the list**: one that did not answer (it takes
  the list from a peer, or the log), and one that goes by another list as new, for which the
  command fails: of two lists given one version the cluster ends on one.
- **Nodes disagree for a while**, each going by the list it has. A node takes a stream's
  batches only if the stream is its own by its own list or by one since it last settled
  (`Node::takes`), so an append through nodes that disagree may not be acknowledged until
  they agree; nothing is stored where no list puts it. During a move an append also goes to
  the stream's nodes by each list since (`Node::fan_also`), the nodes it leaves
  included, so appends are acknowledged throughout the move. One in flight as its node takes
  a list is acknowledged only with its copies on the stream's nodes by that list too
  (`Node::by_lists_now`); short of them it is answered unknown, and sent again by the client
  (each one in flight, where the lists share fewer nodes than the copies asked).
- **A node that is no longer one of a stream's nodes hands it off, then gives it up**
  (`Node::hand_off`, after every repair pass). It asks each of the stream's nodes, by its list,
  which of its batches the node lacks (`Control::Lacks`, by identity), and hands it those. A
  node answers only for a stream that is its own by its own list: one that is ahead may be
  leaving the stream itself, and two nodes must not each give a stream up because the other
  holds it. With every one of them holding all of it, the node gives the stream up
  (`Store::release`): only if it still holds exactly what it handed off, and no write of it
  is in flight.
  A peer's copy it stores after it took the list, whenever it was admitted, is handed off too
  before it settles; one it stores once it settled is confirmed to no one
  (`Node::still_takes`).
- **An owned stream's copy goes with its batches**: after them, the node tells each of
  the stream's nodes the log it took and how far it holds it (`LocalNode::handed_copy`, a
  `Control::Own` at that log's epoch), so a node that got the stream by hand-off alone says it
  holds what it took, and a takeover from such nodes numbers on from there.
- **A node new to an owned stream promises nothing until it has settled**: a takeover
  while the stream moves, with the one node the list kept down before the others hand off,
  would read the nodes the list put the stream on, which hold none of it yet, or repair's
  batches with no copy. Each node keeps the lists it went by since it last settled
  (`PlacementFile::since`, format 3); a node not one of a stream's nodes by one of them
  refuses a promise (`Node::owned_control`).
- **A node takes the owner's log as it settles, whether it is new to the stream or stays**: of
  each owned stream it promised, holds some of or hears a node know (`Control::Fences`: retention may
  have taken every event), and whose nodes the list changed, the copies of half or more
  of the stream's nodes by each list since it last settled (one new to the stream: by
  each list the nodes with an owner's log name too), the best as a hand-off's word
  (`Node::pull_copies`; a node the list leaves out answers a peer's look, `Control::Owned`). A
  stream whose copies go from 5 to 3 may have its last owner's log on the two that leave and one
  that stays. It does so once every node goes by the list (`Node::hand_off`), so no owner takes
  the stream over by the old one after. A copy handed off or pulled says so (`Control::Own`'s
  `handed`): a node a later claim fenced takes it over an older log, or for how far its own is
  held, and stays fenced; it brings the stream's checkpoint, and drops none (OwnedSettle,
  crates/models/src/owned_settle.rs). A majority of the
  earlier nodes unreachable for good keeps the node from settling, and one new to the stream
  refusing (a step of releases up to 0.10; a cell has none: docs/runbooks/replace-a-node.md).
- **A stream a node has promised to an owner takes no plain writer's batch**: a node whose
  owned copy has a live fence above the stream's delete floor refuses a plain writer's local
  admission and peer replication (`store_local` with `fenced`), and holds an admitted batch's local storage under a
  per-stream striped gate (`LocalNode::plain_write_gate`, `owned_fences`; OwnedWriter rules
  `owner_refuses_write`, `commit_check`). A `Promise` or an `Own` that raises a stream's fence
  from not live holds that stream's write guard, so an operation admitted before the promise
  becomes durable before the promise commits; an `Own` at an already live fence takes no gate
  and waits on no plain write. Once a fence is live, plain batches on the stream are refused
  before the gate. `owned_fences` holds `xxh3_64(stream)` and its fence (16 bytes a stream in
  RAM; a collision can only refuse a plain write on another stream). A promise granted for a
  claim that later fails still leaves the node's fence raised (a promise refused as a writer's
  stream, below, raises nothing), so plain writers are refused on that node for that stream
  until it is deleted and recreated above the floor; no clock lifts it (what an operator does:
  runbooks/owned-streams.md); they see a bare
  `Rejected` ack (the node logs the reason; no distinct wire reason). A stream deleted and
  recreated above the floor takes writers again. Repair and a hand-off's copies are not
  admission: they copy a batch a peer already holds, are never refused by a fence and never
  count toward an acknowledgement, so a batch acknowledged before a promise still reaches a
  fenced node that missed it (OwnedWriter `Repaired`).
- **A node that lost its disk takes no plain writer's batch before it took its peers' fences**:
  back on an empty data directory it has forgotten which owners it promised, till one
  writes to it again or it settles, which waits for every peer. It records that it
  started so (`unfenced` in `streams.redb`; a database rebuilt from the log too, which holds no
  promise), asks each peer for the fences it holds with its first
  look at their lists and again at each repair pass (`Control::Fences`, a page of 4,096 at a time;
  `NodeOf::take_fences`), and stores them as promises of its own: the owner's whose log a node
  took, else the lowest if every other node of the stream answered, since a claim no node took the
  log of owns the stream only once each promised it (`fences::fence_of`). Till one of a stream's
  other nodes answered (of the lists since it settled too, if the newest has it hold the stream
  alone), its plain batches, a client's or a peer's, are answered Unknown; no repair,
  owner's append or settling fails for it. A peer that has not settled under its list may be new to
  the stream: the fences it names are taken, but it counts as having answered only once every node
  of the lists since has; and one on another list than this node's (an older one, or its own
  config's that names other nodes or rules) not till it goes by this one. A node with no peers has
  none to ask, and waits for none till it is started again with some; **limitation:** so a wiped one
  whose config names no peer, handed the cluster's list as it runs, asks none. The record goes once every peer answered (OwnedWriter rule `empty_asks`). A node wiped between its promise and the claim's last
  one finds no fence to take yet, so a claim no node handed an owner's log asks each node for its
  promise again once it has them all, and before any takes its log (`Coordinator::stood`, rule
  `asks_twice`): a node that holds a plain writer's batch by then refuses (`decide::written_since`).
  **Limitation (availability):** a new cluster's nodes are empty too, and so is one added to it, so
  each takes plain batches of a stream only once it has heard one of the stream's other nodes since
  its first start; and a claim that failed may leave its fence on the empty node too, if a node that
  refused it has not answered. **Limitation (safety):** a fence is forgotten if two of the stream's
  nodes lost their disks at once with the others down, or if the one node heard missed both the
  stream's delete and the log of its next owner.
- **A writer's stream is no owner's to claim, and a claim of a stream no owner has held
  needs every node**: a node that holds a plain writer's log of a stream (`Store::ends`, which
  keeps a log retention took all of) and no owner's log refuses a promise
  (`Refused::Written`, answered to an SDK as `OwnerCode::Exists`), storing nothing and raising
  no fence (`decide::written`). It looks under the stream's plain-write gate, so no plain
  batch lands between the look and the promise (`Node::owned_control`; OwnedWriter rules
  `refuse_written`, `look_after`, `by_log`). A local refusal alone is not enough: a producer's
  batch may be acknowledged on `copies` = 1 node, and a claim of a majority need never ask
  it. A claim therefore needs `n - k + 1` promises (the fence-set rule, `decide::claim_need`,
  `n` the stream's nodes and those of each list named, `k` the fewest copies a plain batch is
  acknowledged on), so it meets every node set a writer's batch was acknowledged on. Nothing
  on the nodes records the `copies` a writer used, so `k` is taken as 1: a claim needs every
  node's promise, unless a promise hands over an owner's log. That log was adopted after a
  claim every node promised, and each of them refuses plain writes since, so a majority then
  suffices (rule `owned_log`; a fence alone is no such sign: a refused or partial claim leaves
  one). Only a log of the stream's current generation counts: each promise names the node's
  delete floor (`ControlResp::Copy`'s `floor`), and a log with a run below the highest floor
  named is the deleted stream's, handed over by a node that missed the delete (rule
  `live_log`; a claim's promises meet the delete's majority, `decide::owned_above`). The Kafka
  listener claims a topic's partitions when it creates the topic (docs/KAFKA-COMPATIBILITY.md). The alternatives were the stream's class config (a minimum writer copies, a config
  field every operator sets and a list format change) and the copies count recorded with the
  writer's log (a disk-format change, and it would be read only from the nodes that hold the
  batch, which already refuse). **Owned classes** close the gap for the streams an operator
  names: a class the list makes owned (`Rules::owned`, `StreamConfig::owned`) takes no plain
  writer's batch on any node going by the list (a client's or a peer's; repair as before,
  `plain_write_refused`), so no batch of it can be acknowledged anywhere, and a claim of it
  needs a majority, its first included, once the claim's node settled under that list and
  each node of the list last answered going by it or a newer one that owns the stream
  (`Node::classed`;
  OwnedWriter rule `class_settled`). Lists come to nodes at their own times, so a node refuses
  a list that makes a stream owned while it holds a plain writer's batch of it, looking with
  every plain-write gate held, repair's batches waiting too, at every log it holds or keeps a
  record of (`Node::owned_classes_clean`, `Store::held_logs`, rule `adopt_clean`: delete the
  stream first; a summary that does not read refuses the list), that drops an owned class, or
  that names one `false`. A config's own list (version 0) refuses plain writes of its owned
  classes but claims no stream by them, and owns nothing at adoption: a node restarted with
  another config could drop one, and the operator's list is checked against what the node
  holds all the same. A node on its own (leader0-node-single) goes by its config's classes; it opens on a config
  that makes owned a stream a plain writer wrote, whose writers it then refuses and whose
  claim the writer's batch refuses too, so delete such a stream before naming its class. A
  node replaced empty, or new, asks its peers' lists before its first acknowledgement (above,
  Recovery), so it goes by the cluster's classes before it takes a write. Kafka
  partitions are owned streams: give the list an owned class for the listener's prefix
  (`<tenant>/kafka/*`, docs/KAFKA-COMPATIBILITY.md). **Limitation (availability):** a stream
  of no owned class needs every one of its nodes up for its first claim, and the first after
  a delete; with one down it fails, saying so (`decide::unclaimed`), and the client claims
  again once the node is back. Later claims, and every claim of an owned class, need a
  majority. A stream claimed by a release before this one, by a majority,
  keeps a majority's claims; while a cluster rolls, a node of the release before promises a
  writer's stream and names no floor, and an owner of the release before reads `Written` as no
  answer (a claim it runs fails, its outcome not known). Not covered: a plain writer's batch of
  a recreated stream acknowledged before the delete reached a majority of its nodes (no
  promise then names the floor).
- **An owner's majority is of every list its nodes name**: each node's answer to an owner
  (`ControlResp::Copy`'s `lists`) names the stream's nodes by the list it goes by and by each
  list since it last settled (`Node::owner_lists`), and an owner's takeover (its promises and
  its sync) and each append are taken only by a majority of each of them, beside the majority
  of the count it read at its takeover (`Coordinator::enough`; OwnedCopies in
  crates/models/src/owned.rs). The count alone, read from one node, let the copies change
  under it: raised from three to five, two of five took an append and it was acknowledged. An
  append a node answers fenced is not acknowledged: the owner steps down.
- **A reader waits while a stream's copies are lowered.** A batch acknowledged on two of three
  nodes may be missing from the third, and a reader of a stream on two nodes is caught up at one
  "nothing more". So a node that has not settled since a list by which the stream was on more nodes
  says nothing more of none, and names the nodes of that list too (`Node::fewer`, `Node::named`;
  ListChange, crates/models/src/lists.rs): consumers get their events and are told they are caught
  up only once the nodes settle. A node down through the change holds the settle up, and with it the
  readers' end, the Rust SDK's `end` and a compacted stream's `latest`, which are an error until then (and the HTTP door's export, which goes to that end, a 502). An owner's majority is of the stream's nodes now (`ControlResp::nodes_now`) and of
  each list its nodes name (below). A producer asks for two copies of a stream named on two nodes
  or more: one opened before the nodes settle under a list that lowers its stream to one copy is
  refused by the nodes on that list, as is one opened before the list. Open it again once they have
  settled.
- **A reader is caught up only by the nodes it was told of in that read** (ListChange rule
  `asks_again`). It keeps them from one read with events to the next, at most 10 s; copies raised
  meanwhile, too few answers would be enough by them. An empty poll asks one node where the stream is,
  beside its reads. Nodes a client was not given count in how many must answer: the Rust SDK asks
  them too; the others, while too few of those they know answered, ask every node they were given
  (one may be the stream's under another name), and fail the poll if too few answer. A node that does
  not hold the stream gives neither its end nor its newest values: passed on, one node's would count
  twice. The gateway's frames door, one node to a tenant's SDK, counts the nodes' answers for it
  (`Gateway::poll`).
- **A node on no list asks one that is on it where a stream is** (`Node::named`), for a client that
  knows no other address: by its own list the stream may be on fewer nodes than it is now.
- **A node that has not heard more than half of its list since it started does not say where a stream
  is** (`Control::Nodes` is an error, and the client asks its next address): the list may have
  changed while it was down. While so many of the others are down, a new consumer therefore gets no event from a node that
  restarted, not only no end, and a client given that node's address alone reads a compacted
  stream's newest values from it alone: give clients several nodes' addresses, each node once: an answer
  names no node, so one given by two addresses counts as two.
- **A node that does not answer is taken out alone**: `leader0-node place` refuses a list that takes
  out a node that does not answer together with another. The other may have the only copy left of
  what both acknowledged, and if it stops before it handed that off, the nodes left settle without
  it and tell readers they are caught up (ListChange rule `one_out`). `--force` gives the list
  anyway, says so, and can lose acknowledged events.
- **One list at a time**: `leader0-node place` refuses a new list while more than one
  node has not settled under the one the cluster goes by, as the controller replaces a node
  only while every other has (`--force` gives it anyway, and says what it can lose). Lists
  given before the cluster settled would need a takeover to read a majority of every list not
  yet retired (OwnedLists `MC_owned_lists_ungated`; spec/README.md, Not verified). Before a
  node records that it settled, it follows every peer's log once more after every peer goes by
  the version (`Node::follow_peers` in `Node::hand_off`, OwnedSkew rule `fresh_follow`): a
  peer can accept a batch of an older list after the repair pass that first followed it, and
  settling on that stale follow would clear the old list's obligation before the batch was
  seen. A peer's reply to an owner names the lists it goes by after its durable step
  (`Node::owned_control`): a batch stored across adoption names the new list, so the old
  owner's acknowledgement needs its majority too; one whose reply names the old list was
  durable before adoption and the fresh follow sees it.
- **A node that takes a stream** also follows its peers' logs again from their start, for
  the batches no leaving node had. A node the list can have given nothing keeps its place in
  them (`gains_none`): one the list leaves out, and one of a list that only gained nodes and
  places streams the same way. What it fetches goes to its log a page at a time, in one
  group commit (`fetch_missing`).
- **Giving a stream up forgets it as if the node had never held it**: its batches, and its
  writer logs' frontiers with them, so the node takes the stream again whole if a later list
  gives it back. Its records below the log's end at that moment are never served again (the
  LSN is in the stream's summary, format version 4); the bytes go when their segments do. A
  delete of the stream still holds, and what the node keeps of the stream outside its log
  goes too (dedup ids, a compacted stream's values). A crash before the next checkpoint may
  bring back what the checkpoint held: the node finds it at its start and hands it off
  again, because the placement says it is done only after a checkpoint that has what was
  given up, and after a repair pass that followed every peer under the list with no error.
  Until then every start looks through the streams and follows the peers from their start.
- **The stream is given up under the list it was handed off under**: a newer list adopted
  meanwhile voids the hand-off, and it starts again in the next pass.
- **A node the list leaves out** hands off everything and holds no stream; it goes on passing
  requests on until it is stopped. A peer's connection is accepted by the peers' token from
  any node id but the node's own: a node that joins asks before the others list it, and one
  that leaves hands off after they no longer do.
- **A delete during a move** asks every node for the stream's writers, and is refused unless
  all but one of the stream's nodes answer (its one node, if it has one), by the new list and by
  each one before it that a node that answers has not settled past: a leaving node may hold
  writers the new nodes do not yet (`deletes/Counted`, rules EachList and Named).
- **Operators see** `leader0_placement_version`, `leader0_streams_leaving` (streams a node is
  handing off), `leader0_streams_released_total` and `leader0_settled_without{node}` (a node
  left out while it was down; a cell has no list: docs/runbooks/replace-a-node.md).

Limits.
- **Clients are not told, but find out.** A client that asks where a stream is learns the
  addresses of its nodes, those it was not given included; a node it was given that left the
  cluster is still in its configuration until someone takes it out.
- **Readers during a move.** A stream's new node answers before it holds all of the stream, as
  a node that restarted empty does: a reader is caught up only when no node has more
  (`Consumer::poll` asks the stream's nodes as the list has them when it asks),
  `Client::end` can be short, and a feed opened on it starts with what it has.
- **A hand-off sends one batch per request**, and asks about 4096 batches at a time. Moving a
  large stream takes as long as that takes. Limitation: batch the requests when it matters.
- **Every stream is looked at once per change** (a read of every dormant stream's summary), on
  every node; a node the list gave streams to follows its peers' logs again from their start,
  and before settling follows every peer's log once more after every peer goes by the list
  (`Node::follow_peers` in `Node::hand_off`, under `repair_lock`): another full follow pass per
  list change, which adds to a move's time at a million streams.
- **No copy is counted twice, and none is skipped, but the stream is not locked**: a delete or
  a retention pass during a hand-off makes the node hand the stream off again in its next pass.
  Two nodes of a list may not share an address (one node would vouch twice).
- **A node the list leaves out is not asked by a delete**: a writer only it holds survives a
  delete made while it hands the stream off, and arrives with the hand-off.
- **A copy can stay behind**: a batch a node reserved in the instant it gave the stream up,
  or a cleaner's copy written across that instant and replayed after a crash. It is on the
  stream's nodes as well, and the node hands it off after the next list or restart that makes
  it look.
- **A peer that stays unreachable** keeps a node from recording that it is done, so its
  restarts keep looking and following until the peer answers or a list leaves it out.
- **Three versions of the software.** A node of a version before lists ignores `place` (an
  error to the operator's command) and is never told; upgrade every node first. A summary of
  format 4 does not read on a version before it.
- A compacted stream's values that only a snapshot holds (their batches gone by retention) do
  not move: a compacted stream that moves keeps the values its retained batches hold.

Tests: `store::model_release` (a stream given up is gone by identity, feed, read and to the
cleaner, in RAM, absorbed and out of RAM, through crashes; taken again whole; only as it was
found), `props_move` in `crates/cluster/tests/cluster.rs` (three nodes grown to five, a node
taken out, the vouching rule, the list across a restart, and a model test: appends, lists
that reach some nodes, repairs and hand-offs in any order against `AckedDurable` and
`Settled`), and `features/moves.feature` (real node processes: nodes added, a node killed on
the way while clients write, a node taken out).

## Placement groups

In one large pool every node ends up sharing streams with every other, so any few nodes lost
together lose some stream, and a node added takes streams from all of them. An operator of a
larger cluster lays its nodes out in placement groups instead: a stream's name chooses a group,
then its nodes among the group's (`placement::group_of`, `placement::nodes_among`; GroupPlace
and GroupMove, `crates/models/src/groups.rs`). Off unless a list names groups; `leader0-node place --groups-of` gave one
in releases up to 0.10; a cell has no placement groups.

- **Groups are in the list** (`Member.group`, `Rules::groups`), so nodes agree on them as they
  do on the list, and a list that has them is of placement scheme 3. A list of none is of the
  scheme it was, and the same bytes on the wire and on disk.
- **A group's share of the streams is its weight's**, the number of nodes it was laid out with
  unless the operator gives another. The weight stays when a node comes or goes, so that moves
  streams of its own group alone. A stream changes groups only to one whose weight rose (or is
  new), or from one whose weight fell (or is gone).
- **Each group spans as many failure domains as a stream has copies**, the most any class has:
  a stream's copies are all in one group, each in a domain of its own. `place` and every node
  refuse a list with a group that does not, and `replace_after_ms` leaves a dead node in the
  list rather than cut its group below that.
- **The layout** (`place --groups-of N`, `placement::lay_out`): each failure domain's nodes are
  dealt over the groups evenly, so new groups differ by a node at most and each has its share of
  every domain. A group has N nodes or more, as none is left over: 23 nodes in groups of 12 are
  one group. Nodes that name a group keep it, and a file that leaves out the group of a node the
  cluster has in one is refused, not laid out anew.
- **12 nodes a group, unless told.** Twelve divide evenly over two, three, four or six domains.
  At three copies in three domains, `n * g^2 / 27` sets of three nodes hold every copy of some
  stream (`n` nodes in groups of `g`): a quarter as many at 12 as at 24. The price is that a dead node's
  streams go to fewer nodes: with three domains, to the three others of its own domain in the
  group, a third more each, where a group of 24 has seven. A cluster kept fuller than three
  quarters wants larger groups.
- **Zones** (`"zones": true` in the list, `Rules::zones`, scheme 5; LabelPlace,
  `crates/models/src/labels.rs`). Each node's domain is then `region/zone/rack`, all three. Each
  next copy of a stream goes to a zone of its group with the fewest of its copies so far, there to the
  node its name weighs most, and never to a rack that has one. So the copies are in as many zones
  as they can be, where racks alone can put them all in one. A node added or lost still moves no copy between
  the others. **A group is in one region**: `place` and every node refuse another, as a write
  would wait for the other region. A group of fewer zones than a stream has copies is taken, and
  `place` says so. `--groups-of` lays each region out by itself.
- **Zones of one size.** A small zone takes more of the copies than its share of the nodes, so its
  nodes hold more: with 8 racks in one zone and 4 in another at 3 copies, nodes hold
  0.87 to 1.25 of the average, against 0.99 to 1.02 by racks alone. Placing by the zones' sizes
  instead would move other streams when a node comes or goes (rule `no_sizes`).
- **Growing**: a node added to a group takes streams from that group; a group added takes its
  weight's share from every group. **Groups of uneven sizes** are allowed: a group that gained
  a node keeps its weight, so its nodes each hold less until the operator raises it.

## Replacing a node that stays unreachable

With `replace_after_ms` set on every node of a cluster that keeps the control plane
(`control: true`), a node of the list that has not answered for that long is taken out of the
list with no operator (`Node::replace`, `replacement`, `Command::Replace`;
Replace (crates/models/src/mesh_b.rs); service plan, O2). The hand-off and repair that any new list starts
then put each of its streams back on `target_copies` nodes. Off by default.

- **The control plane's leader decides**, in a loop of its own (`Node::probe`, then
  `Node::replace`, every `repair_interval_ms`): each probe asks every peer of the list for its
  list at once and notes who answered. A node is gone when it missed the last three probes in
  a row and its last answer is older than the grace (from the leader's own start if it has
  none). The probes are apart from the repair pass, so a long fetch from one peer, or another
  peer's timeouts, never make a peer that answers look gone. `replace_after_ms` below three
  times `repair_interval_ms` plus `rpc_timeout_ms` is refused at the start.
- **Its rules** (each a switch of the model, with a config that turns it off and fails):
  exactly one node of the list is gone (One); every other answered, goes by the leader's list
  and has settled under it, `handed_off` in its answer, or waits only for the node gone
  (`waits` in its answer: a node killed before its peers settled holds them unsettled until it
  is replaced), the leader too (Settle); the nodes
  left are in as many failure domains as a stream is on, `target_copies` or a class's
  `copies`, and so are those left of its placement group (Floor). A cluster of three is never cut to two: a node down there stays down
  until it is back or an operator acts.
- **The list goes through the control plane's log** (`Command::Replace { from, nodes, rules
  }`): committed, it is the list of version `from + 1`, and refused if one was committed from
  a newer list (Commit). Two leaders of overlapping terms never give two lists of one
  version, and a leader that looked at an old list gives none. Every node goes by the list the
  state holds (after each probe) as well as by what its peers pass on, so a leader that
  stops right after the commit loses nothing.
- **A node that comes back is not put back.** It is out of the list: it hands off what it
  holds (some of it may be the only copy of a batch acknowledged with it) and stores nothing.
  An operator adds it again with `place`. Adding it back by itself would move streams onto a
  node that just failed, and back off it at its next failure.
- **Operators see** `leader0_nodes_replaced_total` on the leader that did it, a warning in its
  log naming the node and the version, and `leader0_placement_version` move on every node.

Limits.
- **Only a list an operator gave** (`place`, version 1 or more) is ever replaced: the lists of
  the nodes' configs (version 0) are each node's own, and nothing checks they agree.
- **Its place among the control plane's voters is a change of its own**: a learner takes it if
  `replace_voters_after_ms` is set too ("The control plane's voters"), or by an operator's hand. Until
  then, or with no learner left, the dead node stays a voter, and once a majority of the voters is down there is no leader, and nothing more is
  replaced.
- **A false positive spends the margin.** A node cut off from the leader for longer than the
  grace, while up, is taken out like a dead one (it hands off when it is back). If another
  dies before an operator adds it back, the cluster may be at `target_copies` nodes with one
  of them dead, which no rule cuts: the grace is the knob (`MC_replace_heals` checks the
  return to calm after one death; a cut beyond the grace is a fault of its own).
- **One at a time, and only once settled**: a second node is replaced only after every node
  has settled under the list without the first. A batch acknowledged on two nodes is on one
  until repair copies it; a second death in that window loses it whatever decides.
- **Every node must know `Command::Replace`** before any sets `replace_after_ms`: a node of a
  version before it cannot read the control plane's log once one is committed. A snapshot
  with a list and nothing of the audit log is format 3 (with both, 4: "The audit log"); one
  with neither is written as format 2 was, byte for byte, so a cluster that never replaced a
  node rolls back and forward as before. A tenant that names an archive destination
  (`Command::SetArchive`) makes it format 5, with a list or audit records or not: a node of a
  version before 5 refuses it rather than read it without the destination. Each format holds
  what those below it hold, and a snapshot is written in the oldest one that holds it.
- **Do not run `place` while `replace_after_ms` is set, unless `place_through_log` is too.** Without it an
  operator's list is not in the control plane's log: one given at the moment the leader commits a
  replacement can make two different lists of one version, and the cluster ends on one of them by its
  rank (the operator's command says which nodes did not take it). Set `place_through_log`, or remove
  `replace_after_ms` (a rolling restart), then `place`, then set it again. With it, the list or the
  replacement is refused: look at the list the nodes go by, and give it again.

## Placement and membership: what was considered and left

Left as they are, each for a reason:

- **Rendezvous hashing.** Against a ring of 64 or 256 virtual nodes it spreads streams more
  evenly at every size measured (max/mean 1.02 against 1.16 and 1.09 at 32 nodes) and moves
  the ideal share when a node is added. It costs a hash per node per lookup: 0.8 µs at 32
  nodes, and grows with them. A ring's one advantage, that a node shares streams with few
  others, does not appear below about 300 nodes.
- **An operator's versioned list, spread by pull.** Every node asks every peer for its list
  each repair pass, so a list given to one node reaches all within a repair interval (with
  `place_through_log` every node has it from the control plane's log too). No
  failure detector evicts a node by default: with acks on 2 of 3, a false positive would
  start copying a node's data. `replace_after_ms` turns one on, with a grace (below).
- **The newest version wins.** Lists are not merged: a merged list is one no operator wrote,
  and adopting it moves data. The loser of two lists given one version is told (`place`).
- **Passing requests on.** Any node answering for any stream is the mesh's promise; a client
  that asks where a stream is rarely needs it.
- **The client does not send to all of a stream's nodes itself.** A prototype was 11% to 19%
  faster at the median. But the broker's dedup is decided once, by the node that accepts a
  batch; with every node deciding alone, two batches carrying one dedup id can be cut
  differently on two nodes. It would also triple a client's egress and open the replicate
  path to clients. Worth another look for classes with no dedup window.
- **No Merkle trees.** A writer log is append-only: its frontier already says what a node
  holds of it.
- **Delete records on every node.** Deletes are rare, and a delete that travelled with its
  stream could be handed back by a node that missed it.

Not built, in the order they are worth building:

0. **A controller that replaces a node**: built, off by default ("Replacing a node that
   stays unreachable", above).
1. **A stand-in when two of a stream's nodes are down**: the next node in the stream's order
   takes the batch and hands it back (`hand_off` already hands off what a node holds and is
   not a node of). Writes then survive any two nodes down in a cluster of five or more, with
   no failure detector. `Confined` and `Client::end` change; model it first.
2. **A vouch by range**: one digest of a writer log's identities per request when the nodes
   agree, `Control::Lacks` pages only on a mismatch.
3. **A removal tells the nodes that gain a stream which streams to fetch**, so they need not
   follow every peer from its start.
4. **Reader positions on the stream's nodes**. Today every commit ends up on every node.
5. **Weights and per-prefix pins**: new placement schemes, which is what the list's scheme
   number is for.
6. **More than 128 nodes** (`MAX_NODES`). An ack and an owner's answer name nodes by id, so no
   layout holds a cluster to a number; 128 is what a node takes and what the control plane keeps
   room for (`control::list_bound`). Real nodes are run at 40 (`large_cluster.feature`); 128 is
   checked for its configs, its list and that list's place in the state, not as a cluster that
   runs. Every node still talks to every other, so past it run a second cluster; what makes a
   node's work not grow with the cluster: [proposals/scale-out.md](proposals/scale-out.md). A
   stream's copies are in at most 64 failure domains (`MAX_DOMAINS`).
7. **The Go client's producer asking where a stream is**: built (`nodesAndDedup`).
8. **One question to the leader for every confirmation that waits there** (each node asks its own,
   every 2.5 s; the leader's round is with the voters alone, whatever the cluster's size): when a
   leader is seen to spend its time on them.
9. **A control-plane state past one message** (`control::MAX_STATE_BYTES`, a snapshot sent in parts):
   more tenants than it holds are for another cluster.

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
