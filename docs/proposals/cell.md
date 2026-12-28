# Proposal: one replicated log per cluster

Status: decided, December 2026, if the engine passes what the [switch](#the-switch) asks. None of it
is in this repository unless it says so. Main keeps shipping today's engine until then. What changes
for a user then is [below](#what-the-switch-release-says).

Words used here. The **mesh** is the engine of releases up to 0.10 (`crates/cluster`, deleted now,
and the store in `crates/node`):
any node takes a write, and nodes settle afterwards what each of them holds. A **cell** is a
cluster of one or three nodes that keeps one log, ordered by Raft. The **switch** is the pull
request that makes `leader0-node` run a cell.

## Summary

1. **A cell replaces the mesh.** Every append, delete, claim and commit of a position is an entry of
   one log, stored by a majority of the nodes before it is acknowledged. The log is also where the
   batches are kept; what a stream keeps past the log's cap goes to a file on each node.
2. **The engine arrives beside the mesh and is not shipped.** It is a crate that no released binary
   links, one piece a pull request, each with its tests, models and proofs.
3. **One pull request switches the binary**, and one release carries it. Then the mesh is deleted.
   Both are done in this repository.
4. **Three promises end for good**: more than three nodes in a cluster, writes that go on with no
   pause when a node dies, and a number of copies for each stream.
5. **No data is converted.** An old data directory is refused by name. `copy` into a cell is
   [not built yet](#not-built-yet): until it is, a 0.10 cluster is kept.

## Why

In the mesh, nodes agree on things in four ways: they settle which batches of a plain stream each
holds, an owned stream has a consensus of its own, the control plane has a Raft, and the archive's
owner is chosen by heartbeats in the bucket. Each has its own messages, crashes and retries to
model, and most of the rules in `crates/models` are about how they meet. A cell has one.

| | Mesh | Cell |
|---|---|---|
| Ways in which nodes agree | 4 | 1 |
| Databases beside the log | 2 | none |
| Who orders a stream's batches | whichever nodes take them, settled later | the log |
| Two nodes that hold different things | repaired in the background | not by design: each applies the same log, so one is behind or the same |

What it costs is under [what the release says](#what-the-switch-release-says).

## What stays

The SDKs, the wire protocol that clients speak, the gateway and its products, the agents' features,
the segment log (`crates/storage`), the exports and the archive's format. An SDK of the release
before the switch is to work with a cell, and every SDK's suite is run on one first. The requests
that only nodes send each other go, last.

What the [invariants](../../AGENTS.md#invariants-you-must-not-break) promise stays. Their text
changes where it names the mesh's database, its placement or its replicate requests. Ack means
durable: an entry counts for a node only after its `fdatasync`, and an fsync error is fatal.

## The order

Sizes are left out: they are only known piece by piece. "Moves" says what the pull requests of a
step take from where.

| Step | Pull requests | Moves |
|---|---|---|
| **0. Before the engine** | The acceptance suite: its runner, its scenarios and their steps | out of `crates/cluster/tests/acceptance`, into `crates/acceptance` |
| | PRs 1 to 10, 14 and 15 of [one-node-binary.md](one-node-binary.md) | the types that adapters share with the node, and the trace codec, into `leader0-wire`; the table's writer out of `crates/node` |
| | The SDKs' shared scenario C17, an owner whose node died, allows both answers: it claims again (mesh) or goes on (cell) | nothing |
| | `copy` asks its target nothing that only a mesh can answer (`Control::Placement`) | nothing |
| | A node of the mesh refuses a cell's node as a peer, by name. It has to be in the mesh's last release | nothing |
| **1. The engine, unshipped** | The model of the log, each rule with the case that fails without it | new, `crates/models` |
| | The log as Raft and the readers see it | new, `crates/cell`, on `crates/storage` |
| | Its operations and the table of streams that they make; the files a node makes of the log, and reads | new, `crates/cell` |
| | Agreement on the order: Raft, members, a peer's files copied to a node that is behind, and the simulator | new, `crates/cell` |
| | The node: its sockets, TLS, what it serves, its commands | new, `crates/cell` |
| | This repository's scenarios against it, in CI, with a list of those that do not pass yet. The list only gets shorter | nothing |
| | What is bound to the mesh's store, written for the cell: retention by class, suspension, metrics, the archive, dedup by key, backup, the receiving end of `copy` | written beside the old, which step 5 deletes |
| **2. The hooks** | What a build may add to the control plane (`control::Tenancy`) becomes operations of the one log, applied through a hook of the cell. This repository's build adds none | written in `crates/cell`; `control.rs` stays until step 5 |
| **3. The switch** | `leader0-node` is the cell: the binary, what it refuses, the scenarios whose promise changes, the README and [ARCHITECTURE.md](../ARCHITECTURE.md), in one | the binary's name |
| **4. One binary** | PRs 11 to 13 and 16 to 18 of one-node-binary.md, and the agents' features on a cell | `leader0-node-single` off the store of releases up to 0.10 |
| **5. The deletion** | `crates/cluster`, the clustered agents' build, the mesh's models, openraft. Done, before step 4. The cluster's hooks in `crates/node` (`node::ext`) and the peer requests they served went after. redb stays: the one-node binary's database | deletions only |

PRs 11 to 13 and 16 to 18 of one-node-binary.md (extents, forks and event reads in every build, the
traces reader, `serve --single`) are not done. `leader0-node-single` and its agents' build stay on
the store of releases up to 0.10, and [the agents' features run on one node](#not-built-yet).

A piece that other pieces depend on goes first, and one whose format is still changing waits until
it stops: a file or a message has a version from the pull request that brings it.

## How main stays green

- **No released binary links the engine before the switch.** `crates/cell` is unpublished, and a
  check in CI fails if `leader0-node`, `leader0-node-single` or the gateway reaches it. So step 1
  can be reverted, its last piece first, without touching what ships, and a release can be cut at
  any time.
- **Nothing is moved from under the mesh.** The cell uses `leader0-node` as a library for what is
  not bound to the store (the config, the write gate, the archive's formats). What is bound to it is
  written beside the old. That is twice the code for a while, and the shipped engine is not edited
  for a thing it does not need.
- **Every gate of [AGENTS.md](../../AGENTS.md) holds for each piece**: its unit and property tests,
  its model, its Kani proofs and fuzz targets come in the pull request that brings the code. The
  formal-coverage gate covers `crates/cell/src` from the first one.
- **Both engines run the same scenarios** from the time the cell's node exists.
- **No feature is built for both.** The mesh gets no new ones.
- **A test is deleted in step 5 only with the name of what holds its promise now**, or with the
  sentence that says the promise is gone.

If step 1 stops for a reason in the design, its pull requests are reverted, and the mesh stays.

## The switch

Before it, all of these pass on the commit that is to be released, and the pull request has the
results:

1. No acknowledged event is lost: the Jepsen suite with kills, pauses and partitions, power cuts on
   real disks, and a week's soak.
2. The pause of writes when a leader dies is measured, for a leader killed, frozen and cut off, on
   disks that flush, across three zones.
3. The perf gate's rows are run for both engines, and any that is worse on the cell is named with
   why.
4. Every SDK's suite passes, and the list of scenarios that do not is down to those whose promise
   changes, each named.

It is one pull request, so that it can be reverted as one until it is released. After a release,
a revert brings back the code and not what clients wrote to a cell. So the old cluster is kept,
suspended, until its operator is satisfied.

## What the switch release says

To go in its notes, in these words or plainer ones:

- **A cluster is one node or three.** A config that lists another number is refused by name. More
  capacity is more clusters, and which streams go to which is the user's choice. Releases before
  take more nodes in one cluster; this one does not.
- **Writes pause when the leader dies.** One node orders the writes. When it dies, the others elect
  another, and writes wait for it. The notes and the README print the measured pause, at the median
  and the 99th percentile, where they now say "leaderless". Reads of what is stored go on. A client
  sends its batch again, as before, and it is stored once.
- **Writes need two of three nodes**, whatever `copies` an append asks for. A node that is cut off
  from the other two is to serve reads for a few seconds at most, and then refuse them.
- **Every stream has one number of copies, the cluster's**: three, or one on one node. `copies` in
  the config of a stream or a class is refused by name, and an append that asks for more copies than
  there are nodes is rejected.
- **Every stream has an age limit.** A config that leaves a stream without one is refused by name.
- **Settings of the mesh are refused by name**, each with what to do instead.
- **An old data directory is refused by name**, and nothing in it is changed: the message says that
  it is of an earlier release and to keep the 0.10 cluster. An old node refuses a new directory by name too, and
  nodes of the two engines refuse each other.
- **The whole cluster is stopped to upgrade it**, for this release and each after it before 1.0.
- **What is not in it yet** is listed, and a config that asks for it is refused by name.

### Moving the data

Not built: nothing copies a 0.10 cluster's streams into a cell yet. Keep the 0.10 cluster, which
goes on serving its streams; a new cell beside it (on the same machines with other ports, if the
disks hold both) takes what is new. Releases up to 0.10 copy a prefix from one of their clusters to
another ([Copying a prefix into another cluster](../ARCHITECTURE.md#copying-a-prefix-into-another-cluster)),
with `suspend --reads`, `copy` and `resume`; `copy` into a cell is to follow those steps, and to be
measured. It leaves behind the dedup window, and the values of a compacted stream that only its
snapshot still holds. A cluster of more than three nodes will need several cells.

## Not built yet

The cell does not have these. A config that asks for one of the settings named is refused by name,
except `compacted_stream_bytes_max`, `copy_ratio`, `dormant_after_ms`, `hot_streams_bytes` and the two of the
object store's packs, which are read and do nothing. A restore from the archive is built.

- **Compacted streams, postponed (`compacted`, `compacted_stream_bytes_max`).** Until they are back a stream cannot keep the newest value of each key: it is kept by age and size alone. Scenarios removed: "A compacted stream at its cap refuses a new key and takes an overwrite of no more bytes"; "A stream past a cap lowered across a restart still serves its values, and only growth is refused"; "The newest values of a stream too large for one answer say to read it from a consumer"; "A consumer reads every put of a compacted stream's key, on a node with a dedup window"; "The archive holds every put of a compacted stream's key, and a restore gives back the newest"; "Dedup ids on many streams, a compacted stream of many keys, many reader groups"; "The newest values hold a put that node <node> missed"; "A value deleted while node <node> was down does not come back"; "A node that refuses a damaged compacted snapshot is recovered from its peers, as the runbook says". They come back with the feature.
- **Write caching (`flush_delay_ms`).** Until it is back every append waits for a disk sync: no lower latency is to be had by giving that up. Scenarios removed: "With write caching, a subscriber that stops reading while 900 batches are written gets each of them once and in order when it reads again"; "With write caching, what a node acknowledged and lost in a power cut is still on its peers"; "With write caching, two nodes that lose power at the same moment lose nothing the third still holds"; "With write caching, a node back from a power cut tells no reader that it has all of a stream until it followed its peers"; "With write caching and one copy, a power cut loses batches the node acknowledged"; "A node that lost power under write caching starts though its operator has turned write caching off"; "Damage followed by later data stops the node, though its operator has turned write caching on"; "Appends are answered within seconds while a capped log rolls and retention copies forward"; "A write-caching node whose config does not name the spare fill writes no spare of zeros and keeps acknowledging across rolls"; "A node whose fsync fails while a client holds its drain exits 70 at the deadline". They come back with the feature.
- **A cap on a stream's writer logs (`max_writer_logs_per_stream`).** Until it is back nothing stops one stream from gathering writer logs without end. Scenarios removed: "A stream at its cap refuses a new writer and takes its writers' retries, across a restart". They come back with the feature.
- **The agents' features on more than one node** (context extents, forks, the extents event read, the traces export: `leader0-node-single-agents` alone). `leader0-node` has none of them and refuses their settings and requests by name. Until they are back an operator who needs them runs one node, and loses what the other two give: writes and reads stop while it is down, and a lost disk takes what the object store's archive does not have yet. Scenarios removed: the agents' scenarios of several nodes; those of the Kafka listener and of the Claude Agent SDK and LangGraph stores run on one node.
- **`copy` into a cell.** Until it is back the streams of a running cluster cannot be moved into a cell: keep the 0.10 cluster. Scenarios removed: "Writers and readers go on in the other cluster where they were"; "A stream whose beginning retention took is read to its end in the other cluster". They come back with the feature.
- **A one-node file backup and its restore (`backup`).** Until it is back one node has no backup to a file: its copy off the node is the object store's archive. Scenarios removed: "The operator backs up a stopped Community node, wipes it, and restores it: every acknowledged event and the saved positions come back"; "A restore killed in the middle leaves a node that refuses to start until the restore is run again, which finishes it"; "A restore killed in the middle and run again with another backup file of the same length is refused, and finishes with its own file's streams alone"; "A backup file <how> is refused, and the node is left empty"; "The operator backs up a stopped node that has an object store: the file holds its disk, and says the store is not in it". They come back with the feature.
- **Fair group filling between prefixes.** Until it is back one busy prefix can make a small writer under another wait behind its backlog. Scenarios removed: "A small writer is acknowledged ahead of a neighbour's backlog of several groups". They come back with the feature.
- **A bound on when deleted bytes leave the disk and the store (`delete_within_ms`, and a store's retention).** Until it is back there is no promise when deleted or expired bytes are gone from the disk or the store, and the store is told of neither a delete nor retention. Near a full disk a delete frees no room soon: it waits for the log's oldest segments to go. Scenarios removed: "A delete's rewrite of old batches past a dedup key's hides it from no restart within the window"; "A delete reaches the store as a mark, and the packs are rid of the deleted stream's bytes"; "Retention reaches the store as a mark, and the packs are rid of what it dropped"; "Writes are refused near a full disk, taken again once a delete frees room, and nothing acknowledged is lost". They come back with the feature.
- **A key for each node (`node_key`, `require_node_keys`).** Until it is back nodes are told apart by the shared peer token alone: one node cannot be shut out without changing it on all. Scenarios removed: "A node whose key the operator takes out of the list is refused by the others, which go on". They come back with the feature.
- **Tiered streams (`tier`, `remote_retention_ms`).** Until they are back no stream can keep history in the object store that has left the disk, and be read from there. Scenarios removed: "A tiered stream read from the start after its age limit on the node is served whole from the store, and listed"; "A tiered stream's writer goes on past the age limit while what is past it leaves the disk, through kills, and a cursor reads it all back"; "A tiered stream reads whole across a compaction of its pack, the node killed, and the node replaced empty"; "With the store unreachable a tiered stream stays on the node, and a mirrored one goes by its age limit"; "Restarted with the store unreachable, a node reads a tiered stream it holds from its disk"; "With the store unreachable a tiered stream's delete is refused, to be tried again, and a mirrored one's goes through"; "A tiered stream kept in the store for a time loses its oldest batches there, and a read says where it begins". They come back with the feature.
- **A busy stream's own packs and a limit on uploads (`split_stream_bytes`, `upload_bytes_per_sec`).** Until they are back a busy stream shares its packs with the others, and uploads cannot be slowed to spare appends. Scenarios removed: "A busy stream's batches go to packs of its own, so its age limit leaves the other streams' packs as they were, and they read whole"; "With an upload limit, appends keep their latency while a backlog uploads, and the node says its uploads waited". They come back with the feature.
- **Moving a tenant from one cell to another.** The mover is built (`crates/cell/src/mover.rs`, the model `CellMove`), and no command runs it. Until it is, a cell's tenants stay in it: more capacity is a new cell for new tenants. Nor does a cell take a node out for good or a fourth node: it is of the nodes its configs name, one or three (`leader0-node voters` and `place` are refused by name; docs/runbooks/replace-a-node.md).
- **What a group's reader missed, in its position.** Until it is back a commit keeps the group's cursor and not the events its reader says it jumped past, so a group that goes on elsewhere does not learn of them. The Go suite no longer asserts it of a real node.
- **A panicking request failing alone.** Until it is back one bad request can take the node down. Scenarios removed: "A read that panics fails alone, and the node goes on serving"; "An append that panics leaves what is acknowledged after its frame readable"; "A node whose WAL thread panics aborts, and comes back whole on restart".
- **Idle streams leaving memory (`dormant_after_ms`, `hot_streams_bytes`).** Until it is back the node's memory grows with every stream that was ever written, idle or not. Scenarios removed: "Streams that come faster than their segment fills leave RAM all the same".
- **A bound on what retention copies forward (`copy_ratio`).** Until it is back an operator cannot bound those copies, and is not warned that streams retain most of the cap. Scenarios removed: "A node says at its start that its streams retain most of its cap"; "A node told to bound its copies copies forward no more than it takes in"; "A node whose class of streams retains more than its copies allow says so when it first cuts one"; "A node whose streams retain more than its copies allow cuts them, with no copy_ratio set".
- **Some metrics (appends per token prefix, index entries in memory, what appends waited for, peer links).** Until they are back an operator cannot see which tenant sends the traffic, what the index takes, what held up an append, or whether a peer's link is up. Scenarios removed: "A tenant's traffic is counted under its prefix, and no token is in the metrics"; "A node counts what its index holds in RAM"; "A node says what its appends waited for and who held it up"; "A node closes its idle connections to its peers, says they are up, and opens them again for an append".

## Known limits

- **An event sent again under its dedup key just after a new leader took over may be stored twice**; a consumer of the SDK still delivers it once.

## Not decided here

- Which features of today the first release of the cell may lack. The engine has no compacted
  streams, `delete_within_ms` or write caching yet.
- How long the mesh's last release gets fixes for lost data and security after the switch.
- Whether `serve --single` stays a flag of its own, once a cell of one node is the same engine.