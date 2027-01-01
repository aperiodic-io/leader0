# Replace a node

A node of a cell is dead for good (its machine gone, its disk lost or damaged). A cell is one node
or three, each a voter of its one log, and its nodes are the ones its configs name: there is no
list of nodes to change, and `leader0-node voters` and `leader0-node place` of releases up to 0.10
are refused ("no voters in a cell", "no place in a cell"). A node is replaced by starting another
on an empty disk in its place, under the same config. docs/ARCHITECTURE.md ("The engine: a cell,
one replicated log") has why.

## What a whole cell shows

On each node's metrics port (`listen_metrics`, `init --metrics-port P`):

- one node of the cell has `leader0_leads` 1, the others 0;
- `/ready` answers `200 OK` on every node (`503` and "no leader" on one that knows none);
- `leader0_peer_up{peer="N"}` is 1 for each other node;
- `leader0_under_replicated_batches` is 0, and `leader0_applied_entry` is the same on every node
  (it moves on while writes come: compare a few times).

With one node of three down the others go on, and show it as `leader0_peer_up{peer="N"}` 0. With
two down no write is acknowledged, and after a few seconds the one left answers no read.

## 1. One node's disk is lost: start an empty one in its place

1. Stop the node if it still runs, and keep it stopped.
2. Give the new machine, or the new disk, the node's config as it was (`node-N.json` of
   `leader0-node init`): the same `id`, the same `peers`, and the address that the other nodes'
   configs name for it (with `init --hosts`, the same host name). Its `data_dir` is empty.
3. Start it: `leader0-node serve --config node-N.json`. It has no vote yet, and logs that its
   data directory is new and that it waits for a leader to take it in. It copies a peer's files
   (snapshot, indexes, then the log's entries), and the leader takes it in as a voter; meanwhile
   `leader0_voters_changing` is 1 on the nodes that stand.
4. It is done when the cell is whole again (above).

While the new disk is taken in the cell counts on its two other nodes: stop neither of them. A
node sent a SIGTERM meanwhile goes on until the new disk is a member, and then stops.

If the two others are no majority without a third (one of them is down too), the one that is up
logs `node N's data directory was emptied: its new disk has no vote till a leader takes it in, and
no majority is there for one without nodes [...]`. Start the node it names, with its disk.

A node whose disk is damaged refuses to start, or stops with status 70: treat it as a lost disk,
and start it on an empty directory. `leader0-node check --config node-N.json` (the node stopped)
says whether this build reads its files, and serves nothing.

## 2. Two disks of three are lost

Two empty disks are no majority to take each other in: started, they wait for a leader. The disk
that is left is the cell:

1. Stop every node.
2. On the node whose disk is left: `leader0-node form --config node-N.json`. It refuses while
   another node of the cell answers, and says to which entry its log goes.
3. Start that node, then the other two on empty data directories, each with its own config, as in
   1.

What the lost disks alone held is gone: an entry committed on the two lost and not yet on the one
left. `form` is for disks that are lost, not for nodes that are down.

## 3. Every disk is lost

Restore the cell from its archive (`object_store` in the node configs), into a new empty cell:
`leader0-node init` and `serve` the new cell, then

```sh
leader0-node restore --config old/node-0.json --cluster new/cluster.json --no-moves
```

`--config` is a lost node's config (its `object_store` is the bucket read), `--cluster` the new
cell's `cluster.json`. Name with `--leave T` each tenant that has moved to another cell since, or
say `--no-moves`. What is restored is as of the last upload.

## A node taken out for good, or one more

Not in a cell: it is of one node or three, and the nodes its configs name. A cell of three with a
node gone and no machine for it goes on with two, and stops taking writes if another goes. More
capacity is another cell; a tenant's move from one cell to another has no command yet
([proposals/cell.md](../proposals/cell.md), Not built yet).
