# Proposal: a mesh whose cost per node does not grow with the cluster

Status: in progress. Each section says what is built. Nothing here has been measured on a large
cluster; the costs below are counted from the code. What is not built here will not be: the mesh is
to be replaced by clusters of one or three nodes ([cell.md](cell.md)).

What one node does with a large machine, and what it retains, is
[node-scale-up.md](node-scale-up.md).

## The problem

A cluster has at most 128 nodes, and below that some of a node's work grows with the number of
nodes `n`, or with its square, whatever the node stores:

| What | Cost today | After |
|---|---|---|
| Lists of nodes pulled in repair | each node is sent `n - 1` whole lists a pass: O(n²) bytes a node | one short answer a peer (1) |
| A repair pass | peers one after another: one that swallows requests stalls the pass for its timeout | a few peers at once (2) |
| Where a stream is | a hash per node, a sort, on each request | one lookup in a bounded cache (3) |
| Peer links | each open for good, with 64 MiB of queued answers allowed on each | idle ones close, answers in one bound for the node (4) |
| Who a peer is | one token for every node, and an id it claims | a credential a node, which can be revoked (5) |
| Nodes a node shares streams with | all of them | the ones of its group (7) |
| A change of the list settles | when every node has followed every other | when the nodes that share a stream with the changed one have (8) |

Repair's inventory already lists only the logs the asker holds (`InventoryPlacement`), and the
control plane already has a few voters and any number of learners ("The control plane's voters",
[ARCHITECTURE.md](../ARCHITECTURE.md)). Neither needs more here.

## 1. Lists pulled by version (built)

An ask for a peer's list names the list the asker goes by: its version and a hash of all of it,
addresses included (a config's own list, version 0, is named without addresses: each node's names
itself with none, and no node ever takes another's). A peer that goes by that very list answers `PlacementSame`, with whether it
has settled and what it waits for, and no list. An asker that has not settled also names the last
list it went by: if the list before the peer's is another, the answer brings that one. A peer of the release before does not know the
field, ignores it and sends its list. No protocol version is needed.

Rules (`ListPull`, `crates/models/src/list_pull.rs`; each has a config that turns it off and
fails): the key holds the version and not only the hash, or a newer list of the same nodes is
missed; it covers addresses, or a node that moved is not found; "the same" stands for the list
that was named in the ask, not for one adopted while the answer was on its way; it
brings the list before, or a node that skipped that one settles without its nodes; and a node says
the newest list before its own, not one that a peer which skipped it said.

## 2. Repair of several peers at once (built)

A pass follows up to 8 peers at a time. The pass, and so a settle, ends when each follow has, and a
peer's position moves only past what this node holds of that peer's log. A peer that does not
answer costs its own follow. Peers hold the same logs, so a log is fetched by one follow at a time,
and the other waits for it at the end of its page: passing it over would lose the batches if the
first follow's peer failed. It waits a while, not for good: that peer may hang (`ParallelRepair`,
`crates/models/src/parallel_repair.rs`).

## 3. A stream's nodes, remembered (built)

`nodes_of` of a stream is a function of the list, so its answer is kept with the list it was
computed by, in a cache of a fixed number of entries that goes with the list.

## 4. Peer links (built)

A link that no request has used for a minute, and none holds, is closed, and the next request dials
again (`PeerLink`). Until most of a node's peers share no stream with it (7, 8) few links are idle:
repair asks each peer each pass. The batches queued for peers get one bound for the node, beside
each connection's own (`PeerAnswers`): a request takes its peer's share of it first, then of the
budget, then its connection's room, or one frozen peer could hold it all, or hold up the acks of the
others. `leader0_peer_up` stays 1 for a peer whose link was closed for being idle.

## 5. A key for each node (built)

A peer showed the cluster's one token and said which node it is. A node may now have its own key
(`node_key`), with which it signs each hello, and the list of nodes has the public halves (`keys`,
scheme 4). A hello that says an id with a key is taken only if that key signed it, for the node
dialled: a token of its own would be known to every peer it was shown to. A key taken out of the
list is revoked at each node from the moment it goes by that list, on open connections too. The keys
are apart from the nodes, since a node that left still hands its streams off. The cluster's token is
taken for an id with no key until the operator sets `require_node_keys` (`NodeKeys`).

## 6. The operator's `place` through the control plane's log

With the control plane on, `place` becomes a command of its log. Two operators' lists, or an
operator's and a replacement by the leader, are then ordered by the log: one is committed and the
other refused. `place` can be used with `replace_after_ms` set. Without a control plane `place`
works as today.

## 7. Placement groups

With rendezvous hashing over all nodes, every node shares streams with every other. With groups, a
node shares streams with the nodes of its group alone.

**The list names each node's group.** `Member` gains an optional `group`, a number. It is written in
the list, not worked out from it, so that adding a node does not deal the others out again. A list
with groups is of **scheme 3**. (1 is rendezvous over all nodes and stays the default; 2 is
scheme 1 with owned classes and is taken. Owned classes are allowed in a list of scheme 3.)
A node that does not know scheme 3 refuses the list by its number, and stays on the list it has.

**A stream's nodes.** The stream takes the group with the greatest xxh3-64 of its name seeded with
the group's id (tagged, so that it is not the weight of the node of that id), then its nodes within
the group. A node lost or added in a group moves copies in that group only. A new group takes its
share of streams from the others and moves none between them. Groups take equal shares of the
streams whatever their sizes, so groups should be of like size.

**What a node checks of a list of scheme 3.** Every node has a group, and every group spans at
least as many failure domains as the most copies any class has. A list that fails either is
refused, by `place` and by every node.

**Size.** The default is 12 nodes. The smaller a group, the fewer peers a node works with, and
the fewer sources a lost node's data is copied from: 11 for a group of 12. Twelve nodes also divide
evenly over 3 and 4 zones. The size is an argument of `place`, from 12 to 24. `place` leaves
nodes in the groups they have, puts a new node in the smallest group, and opens a group only when
the nodes being added make a whole one. It says so when a group has passed twice the size; it does
not split it, since a split moves data an operator should choose to move.

**Domains with levels.** In a list of scheme 3 a failure domain may be a path, widest first:
`eu/eu-1/rack-7`. Copies are taken in passes, one a level: the heaviest nodes no two of which share a
region, then, if copies are missing, a zone, then a rack. So two copies are never in one
rack, and three copies in two zones use both. A domain with no `/` works as in scheme 1. An
acknowledgement goes on counting whole domains.

**The nodes' own streams** (`__floors`, `__positions`) stay on every node.

## 8. Settling and replacing by who shares a stream

Two nodes share a stream if a group holds both, by the old list or the new one. A node settles once
it has followed the nodes it shares streams with. The leader replaces a node when the nodes that
share with it have settled, and may replace one node in each group at a time; the "one gone, no
more" rule holds a group at a time, as does the rule that a stream's domains must be left. With
scheme 1 everyone shares with everyone, and nothing changes. A node that takes a stream has its
delete floor from the nodes it takes it from.

## 9. Moving data under a budget

A hand-off moves several streams at once, within a budget of bytes a second for the node, and
reports what is left. It stops while the write gate is shut. A stream is given up only when each of
its nodes has said it holds all of it, as now.

## 10. Rebuilding a replaced node

A `FetchLog` names several logs, and an empty node asks the peers of its group for disjoint
shares of its streams at once. A share whose peer fails goes to another peer. A peer's position moves
only when the shares it stood for are stored, from whichever peer they came.

## Past 32 nodes (built)

A cluster had at most 32 nodes, of ids 0 to 31, because sets of nodes were 32-bit masks. It has up
to 128 now, of any ids below 2^31 (`MAX_NODES`; [ARCHITECTURE.md](../ARCHITECTURE.md), "Not
built" item 6, says what is run at which size). An append's acknowledgement names its nodes by id
(peer protocol 12), an owner's lists do where one names an id past 31 (`ControlResp::Copy`'s
`lists`), and a node keeps ids where it kept masks. The bound on a list's bytes grows with its
nodes. A stream's copies are counted by at most 64 failure domains, so a list whose rules ask for
more copies than that, over more domains, is refused. The new fields above name nodes by id too.

## Not built

- **Gossip of lists.** With (1) an ask and its answer are a few hundred bytes a peer.
- **One read of a node's inventory for all who ask.** To be decided by a measurement.
- **Coalesced lease confirmations** and **a tenants' state in several parts.** Separate from the
  cost of the mesh.
- **A minimum level of spread for a class** ("three regions or refuse"). The list's check is on whole
  domains.
