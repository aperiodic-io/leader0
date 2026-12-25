# Proposal: one replicated log per cluster

Status: decided, December 2026, if the engine passes what the [switch](#the-switch) asks. None of it
is in this repository unless it says so. Main keeps shipping today's engine until then. What changes
for a user then is [below](#what-the-switch-release-says).

Words used here. The **mesh** is today's engine (`crates/cluster` and the store in `crates/node`):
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
4. **Three promises end for good**: more than three nodes in a cluster, writes that go on with no
   pause when a node dies, and a number of copies for each stream.
5. **No data is converted.** An old data directory is refused by name, and data moves with
   `leader0-node copy` from the old cluster to a new one beside it.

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
| **4. One binary** | PRs 11 to 13 and 16 to 18 of one-node-binary.md, on the cell | the agents' features and `leader0-node-single` off the mesh's store |
| **5. The deletion** | `crates/cluster`; the mesh's store, owners and serving in `crates/node`; their models; the requests that only mesh nodes send; openraft and redb | deletions only |

PRs 11 to 13 and 16 to 18 of one-node-binary.md (extents, forks and event reads in every build, the
traces reader, `serve --single`) **wait for the switch**, since they would be written once for the
mesh and again for the cell. Until they are done, `leader0-node-single` and the agents' builds stay
on the store of today, so the deletion comes after them. It also waits until the release of the
switch has run long enough to trust.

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
  it is of an earlier release and names `copy`. An old node refuses a new directory by name too, and
  nodes of the two engines refuse each other.
- **The whole cluster is stopped to upgrade it**, for this release and each after it before 1.0.
- **What is not in it yet** is listed, and a config that asks for it is refused by name.

### Moving the data

With both clusters running, the steps of
[Copying a prefix into another cluster](../ARCHITECTURE.md#copying-a-prefix-into-another-cluster):

1. Start a new cluster beside the old one: on the same machines with other ports, if the disks hold
   both.
2. `suspend --reads --token T` the prefix in the new cluster, so that nobody uses it half copied.
   Then `leader0-node copy --token T` it while its clients still write to the old one. Repeat the
   copy until little is left.
3. `suspend` the prefix's writes in the old cluster, `copy --token T` once more, and
   `resume --token T` it in the new one. Point the clients there.
4. Keep the old cluster suspended until satisfied. Going back is free until clients write to the new
   one; there is no copy back.

A cluster of more than three nodes needs several new ones: choose which prefixes go to which, and
copy each.

Writes stop for the last copy alone. How long that takes will be measured and printed with the
steps. A copy leaves behind the dedup window, and the values of a compacted stream that only its
snapshot still holds; the notes say so. The mesh's last release has to have `copy` and the check of
peers in step 0, and its notes say that it is the last.

## Not decided here

- Which features of today the first release of the cell may lack. The engine has no compacted
  streams, `delete_within_ms` or write caching yet.
- How long the mesh's last release gets fixes for lost data and security after the switch.
- Whether `serve --single` stays a flag of its own, once a cell of one node is the same engine.