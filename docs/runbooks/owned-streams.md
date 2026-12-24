# An owned stream refuses its writers

A claim of a stream (an owner's takeover) asks each of the stream's nodes for a promise, and a
node that promised takes no more plain writers' batches of it. docs/ARCHITECTURE.md has why.

## A claim failed, and plain writers are refused

What shows it: no owner holds the stream, yet a plain writer's appends are rejected, or not
acknowledged at two copies, and nodes log

```
stream "orders" has an owner's promise: a plain writer's batch is refused
```

The claim raised its fence on the nodes that promised, and failed for want of the others. The fence
stays: it is on disk, a restart keeps it, a later claim only raises it, and **it does not expire**. A
node cannot tell a claim that failed from one that is slow, so no clock may lift it.

1. **Bring every node of the stream up**, and claim the stream again if an owner is to have it. A
   first claim needs all of its nodes; once it succeeds, the owner writes. Stop here.
2. **If the claim is refused with "a writer's stream: the node holds a writer's batches"**, a node
   holds a plain writer's batch, and every claim will be refused. If plain writers are to have the
   stream, they are refused too, on each node that promised. Either way, delete the stream and make
   it again. This removes its data:
   1. Stop its writers.
   2. Read out what is to be kept, with every node of the stream up: a batch may be on one alone.
   3. Delete the stream (`leader0 rm <stream>`). This lifts the fences below the delete.
   4. Claim it, or start its writers, and write back what was kept.

There is no command that lifts a fence and keeps the stream's data.

To claim streams with a node down, name their class owned before they are made (`owned` in the list
of nodes, docs/ARCHITECTURE.md): no plain writer may write them, and a claim needs a majority.

## A node with an empty data directory answers "outcome unknown"

A node started on an empty data directory, new or after a lost disk, does not know which streams
owners have taken; nor does one whose `streams.redb` was lost and rebuilt from its log.
Until another of a stream's nodes told it, it acknowledges no plain batch of that stream, and logs
`a plain batch of "orders" waits for the peers' fences`.

Bring one of the stream's other nodes up. If they are up, the list of nodes changed and they have not
settled under it: bring up every node of the list before too, or let them settle (replace-a-node.md).
Or its log says "goes by another list of nodes": before the first `leader0-node place`, give every
node's config the same nodes and rules (a node that joins waits so till the list that has it).

Start a node on a new disk with its peers in its config. With none it takes itself for a cluster of
one, and acknowledges plain batches of streams that owners have.

## A node a list added to a stream answers "outcome unknown"

Till a node has settled under a new list, it acknowledges no plain batch of a stream the list gave
it, unless one of the nodes that had the stream before says that no owner has it, and goes by the new
list. It logs `a plain batch of "orders" waits for the stream's nodes by the list before`. Give every
node the list (`leader0-node place`), and bring one of the stream's earlier nodes up. Where an owner has
the stream, plain writers are refused once the node settled or the owner wrote to it, as on the
stream's other nodes.
