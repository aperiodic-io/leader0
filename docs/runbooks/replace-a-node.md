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

With `replace_voters_after_ms` set the leader does this step itself once the voter has not answered for
that long, or the list leaves it out: read `voters` again, and go on only if the dead node is
still a voter. It has no learner to promote if every node votes, or none of the others is up: of
four or six voters it then demotes the dead one alone, and of three or five it changes nothing.
To turn it on, set it (in ms, at least three times `repair_interval_ms` + `rpc_timeout_ms`) in every
node's config and restart them one at a time, each once the one before is back; to turn it off, take
it out the same way, and look at `voters` after: one more of them than before is a replacement half made,
ended with `--demote` of the dead one.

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

With `place_through_log` set the list is committed to the control plane's log, so this needs a majority of
the voters up (step 2 first); nodes that are down take it when they are back. If it says that no node took
the list, or that the control plane does not answer, nothing was given or it may be given yet: look at
what the nodes go by (`leader0_placement_version`), and run it again.

**Most of the voters are gone for good**, or the control plane never had its first start as a node died
before it, with `place_through_log` set: no list can be committed. Nor can one be while the voters that are
up include a node the list leaves out, if the others are no majority: the nodes of the list do not dial it. The streams need not wait. Restart each
node that is up with `control` off (and `place_through_log`, `replace_after_ms`,
`replace_voters_after_ms`, `audit` out of its config),
give the list, `--force` if more than one node is down, and it is handed to each node with no log.
Meanwhile no tenant's key is taken, and the control plane stays without a leader, `control` on again, until
a majority of its voters is back (or, for a first start, until every node of the config and the list is up).

**Turning `place_through_log` on, or off again:** every node up, on one list and settled, and
none saying in its log that it cannot go by a list (give another first, with `--force`: no node settles while
one answers with an older list). The version (`leader0_placement_version`) does not tell two lists of one
version apart: if `place` may have been run twice at once, give one list more and wait until the nodes settle.
Then set it (or take it out) in each node's config and restart them one at a time, each once the
one before is back. Until the last one is, `place` refuses and names the nodes that differ. A node added
later has it in its config from the start.

`nodes.json` lists the nodes that stay and any added. The streams the dead node held move to
the others, and the leader removes it from the control plane's learners. A new node in the
list joins the control plane as a learner by itself; promote it if it is to vote. With
`replace_after_ms` set the cluster gives this list itself, and the voter must still be
replaced (step 2) unless `replace_voters_after_ms` is set too.

The command refuses two lists that can lose acknowledged events:

- **"have not settled under the list the cluster goes by"**: more than one node has yet to finish
  the last change. Wait (`leader0_settle_waits_for{node}` says for which node), then run it again. A
  node that is gone counts too: keep it in `cluster.json` till every other has settled without it, or
  the command cannot tell that a second one has not.
- **"does not answer: a new list now can lose acknowledged events"**: the list takes out a node that
  is down together with another. A batch the two acknowledged is on the other alone, and is lost to
  readers if that one stops before it handed it off. Take the dead node out alone, wait until the
  cluster has settled, then give the list without the other. With both up, one at a time is still
  safer: if both stop before they hand off, what only they held is gone until one is back.

`--force` gives the list all the same. It can lose acknowledged events: consumers are told they are
caught up without them, and an owned stream's takeover may number over them. Use it only when the
nodes in the way are gone for good and what they alone held is given up.

While a list lowers a stream's copies, its consumers get their events but are not told they are
caught up until the cluster has settled.

If the node taken out is up, let it settle before you switch it off: on that node `leader0_fatal` is
0 (a node that stopped on a disk error hands nothing off, and shows no stream leaving),
`leader0_placement_version` is the new list's and `leader0_streams_leaving` stays 0 over a few more
repair passes (`leader0_repair_pass_seconds_count`), and no node has `leader0_settle_waits_for`.
Until then it may hold what its streams' new nodes lack, and if it and another node are silent at
once a list of streams may leave a stream out, with no error (docs/ARCHITECTURE.md, Listing
streams). No stream is lost by that: it is listed again once its nodes answer.

## 4. A node whose directory was emptied comes back as it was

A node started on an empty data directory (a disk replaced) rejoins: a voter as a voter, a
learner as a learner, once a leader has seen it hold the log. A voter waits for answers from a
majority of all the voters, its own not counted (3 of 4, 2 of 3; its log says for which nodes), and
takes no leader's word before.

Its config must name the cluster as it is now: if the list changed since the config was written
(`leader0-node place`), bring its `peers` up to date first, the nodes added in and the nodes gone for
good out. A node missing from it may be the leader the empty one voted for; one that is gone is waited
for. With four voters, one gone and another emptied, the control plane has no majority until the one
gone is back, with its data and in the list. Nor may its config name no peer, as one of a cluster grown
from one node does: it takes itself for a cluster of its own, and owners' requests with it.

Where streams have owners, the cluster must have been given its list once (`leader0-node place`; one
that names the nodes of the configs will do), and have settled under it, before a disk of it is
replaced. Replace one disk at a time: start the next node empty once `leader0_settle_waits_for` is gone
from every node and `leader0_streams_leaving` is 0 on each.

## 5. A claim is refused after a node was taken out

A plain writer's batch may be acknowledged on one node alone (1 copy). A node the list left out while
it was down may hold one no other node knows of, so the nodes that settled without it
(`leader0_settled_without{node}`, and a warning in their log) promise no claim of a stream that node
held, if no owner has held the stream and the earlier list did not have it in an owned class. The
claim fails as needing every node's promise. Plain appends and reads are not affected. Two limits:
an owned class counts only if a list given by `place` had it, not the nodes' config alone; and a
stream an owner has held is claimed only while a node that has that owner's log answers.

One case more, of any stream and class: at one change of the list, more than half of a stream's nodes
were down and left out, or had lost their disks beside one that was. They may hold an owner's events
that no node that stays was up for, so those promise no claim of it till half are back with their data,
or all are, empty nodes in the place of lost ones included: one empty node says nothing of what another,
still down, holds. A stream with 1 copy is such a case whenever its node is lost. Nodes lost
and replaced one after the other are not, except to a node started on an empty disk with a config that
still names them all: it asks the nodes its config names, so bring `peers` up to date first (4). Each
node learns of the lost ones from the others as it settles: so replace the next disk only once every
node has.
A new cluster that loses a node before any has settled under its first list is such a case too: start
an empty node in its place.

- The node still has its disk: start it again, on no list. It hands off what it holds, and within a few
  repair passes the gauge no longer names it, and the claim goes through, or is refused as the stream is
  a writer's, or as the node itself settled without another: the gauge then names that one.
- Its disk is lost: what was on it alone is gone. Say so by starting an empty node in its place, with
  its id, its address and a config that names the cluster's nodes; stop it once
  `leader0_settled_without` and `leader0_settle_waits_for` are gone from every node of the list. A node
  that was down or off the list then may still name it once it is back, and the others take it from that
  one: start the empty one again.

Replace a stream's nodes a few at a time, with one of its earlier nodes up at each list. If every
node that held it is down and left out at once, no node that stays can say whether an owner was
claiming it, and a plain append may be acknowledged beside that owner.

## 6. A node does not settle after the list changed a stream's nodes

A node of an owned stream whose nodes the list changed (its copies lowered or raised, or a node
replaced) settles once half of the stream's earlier nodes or more, itself counted if it was one, have answered,
a node started on an empty disk since not counted; or once every one of them has, empty ones included. With
fewer than that up it waits, and its log says "N of the stream's M earlier nodes answered". Till
then it acknowledges nothing the nodes of the earlier list lack. So lower a stream's copies with its
nodes up. If it waits:

- The nodes the list left out still have their disks: start them again, till every node has settled.
- Their disks are lost, and with them what they alone held: say so by starting empty nodes in their
  place, as in 5, till every node has settled. If fewer than half of the earlier nodes still have
  their data, that takes an empty node in the place of each lost one.
- It was down while a list came and went: it waits for that list's nodes too, one of which may hold
  what the stream's owner wrote meanwhile. Start them, or start empty nodes in their place, as above.
- It was down while the other nodes of its list were replaced for good, and a list took it back: stop
  it, and start it empty. What they acknowledged is on the nodes that replaced them; its own old copy
  is of no use, and till it is gone the stream's owner waits for the lost nodes too.
- It started empty on a config that still names nodes replaced since: it may wait for them over a stream
  a peer promised to a claim that failed. Stop it, bring its `peers` up to date (4), and start it empty.
