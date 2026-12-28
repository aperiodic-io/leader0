# An owned stream refuses its writers

In a cell a claim of a stream (an owner's takeover, `Client::own`) is one op of the cell's log,
decided as it is applied, alike on every node (`Table::claim`, crates/cell/src/table.rs). It is
committed or it is not: no claim leaves some nodes promised and others not, and no node needs to
hear its peers' fences before it takes a plain batch. docs/ARCHITECTURE.md ("Guarantees") has the
rules.

## Plain writers are refused

What shows it: a plain writer's appends to the stream are answered `Rejected`. The stream was
claimed: from its first claim on it takes no plain writer's batch, only its owner's, at the owner's
epoch and at the stream's next number. Nothing lifts that but a delete.

## A claim is refused: the stream is a plain writer's

The claim is answered `Exists`: a plain writer's batches are in the stream, and every claim of it
is refused. Nothing was stored.

## To give the stream to the others

Delete the stream and make it again. This removes its data:

1. Stop its writers, or its owner.
2. Read out what is to be kept.
3. Delete the stream (`leader0 rm <stream>`).
4. Claim it, or start its plain writers, and write back what was kept.

There is no command that turns a stream from owned to plain, or back, and keeps its data.
