# Replace a node

A node is dead for good (its machine gone, its disk lost), or is to be taken out. Its streams
move by a new list of the cluster's nodes; if it keeps the control plane (`control: true`) and
votes in it, the voters change first. docs/ARCHITECTURE.md has why each step is there.

## 1. Is it a voter of the control plane?

```sh
leader0-node voters --cluster cluster.json
# {"op":"voters","voters":[0,1,2],"learners":[3,4],"leader":0}
```

Ask a node that is up (`--node N`, its index in `cluster.json`). A learner, or a node of a
cluster without the control plane, needs nothing here: go to step 3. A learner down changes
nothing for the control plane meanwhile.

A node listed under `"rejoining"` is a voter that lost its directory and was demoted while it
catches up: it is a voter again once it holds the log. If it is gone for good, give its place
up: promote a learner (`--promote ID`), then `--demote` the rejoining node (it is then a plain
learner, and step 3 takes it out). A rejoining node is never taken out by a list alone.

## 2. Replace the voter with a learner

With three voters, one dead leaves the control plane one failure from stopping: replace it
before anything else.

```sh
leader0-node voters --cluster cluster.json --replace 2 --with 4
# {"op":"voters","voters":[0,1,4],"learners":[2,3],"leader":0}
```

- The learner must be up and hold the leader's log; else the command is refused ("does not
  hold the leader's log (is it up?)"): pick another, or wait for it.
- `DEAD` must be a voter (or a rejoining one): a learner named there is refused ("no voter"),
  not taken for a replacement done.
- It promotes the learner, then demotes the dead voter, one change at a time. An error on the
  way (no leader answered in time) may leave a step done: run the same command again. A step
  the log already holds is answered done, and changes nothing.
- No learner to take its place (a cluster of three nodes): the control plane goes on with two
  of three voters. Add a node (step 3), then replace.
- `--demote` alone is refused while it would leave fewer than three voters.

## 3. Give every node the list without it

```sh
leader0-node place --cluster cluster.json --nodes nodes.json
```

`nodes.json` lists the nodes that stay and any added. The streams the dead node held move to
the others, and the leader removes it from the control plane's learners. A new node in the
list joins the control plane as a learner by itself; promote it if it is to vote. With
`replace_after_ms` set the cluster gives this list itself, and the voter must still be
replaced (step 2).

A node taken out while it is down holds no other node's settle up: it may be gone for good. But
it may hold a writer's batch acknowledged on it alone (`copies` 1), which no other node has. So
until it is back and has handed its streams off, the nodes that settled without it promise no
first claim of a stream it held (an owner's `own` of a stream no owner has held is refused,
naming the node); plain writes, reads, and takeovers of streams an owner already holds go on.
`leader0_settle_passed_down{node="ID"} 1` on a node's `/metrics` says which node it waits for.
If the node never comes back, those streams cannot be claimed: what it alone held is lost, and
a claim that skipped it could meet that batch later.

## 4. A node whose directory was emptied comes back as it was

A node started on an empty data directory (a disk replaced) rejoins: a voter as a voter, a
learner as a learner, once a leader has seen it hold the log. It needs half of the voters up,
itself not counted. Nothing to do but start it.
