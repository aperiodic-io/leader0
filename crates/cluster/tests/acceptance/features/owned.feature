@owned
Feature: An owned stream has one owner, who numbers its events densely
  A writer takes its session's stream over as its owner (`Client::own`): from then on its
  events take the stream's next sequence numbers, 0, 1, 2 and on, each acknowledged once a
  majority of the stream's nodes hold it. An owner that takes the stream over later (the
  session resumed elsewhere) supersedes it: it holds every event acknowledged before, at its
  number, and the owner it superseded is refused at its next batch. A delete of the stream
  deletes it for every owner that took it over before.

  @cluster
  Scenario: A superseded owner stops at its next batch
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-1" over
    And owner "first" appends 10 events to stream "session-1"
    And owner "second" takes stream "session-1" over
    Then owner "first"'s next append to stream "session-1" is refused, as another owner took over
    When owner "second" appends 5 events to stream "session-1"
    Then owner "second" reads every acknowledged event of stream "session-1" at its number, 15 of them

  @cluster
  Scenario: A superseded owner is told so though a node of its stream left the cluster
    The operator takes a node out of the list while the owner holds the stream. The node that runs
    the owner has no such peer any more and sends it nothing, so the others' refusal is the whole
    answer: the owner is told another took over, not that its batch may be stored.
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-9" over through node 0
    And owner "first" appends 10 events to stream "session-9"
    And the operator gives every node the list of nodes 0 and 1
    And the cluster has settled
    And owner "second" takes stream "session-9" over through node 1
    Then owner "first"'s next append to stream "session-9" is refused, as another owner took over
    And owner "second" reads every acknowledged event of stream "session-9" at its number, 10 of them

  # An owner's epoch is its clock's, and a node refuses a claim below its fence. An owner whose
  # clock ran ahead fences the nodes past what the clock of the owner after it reads: that
  # owner's claim is refused `Fenced` (a node refuses a claim at or below its fence), and
  # `Client::own` claims again, once, past the fence
  # (the OwnedClockAhead model, crates/models/src/owned.rs). It supersedes the first as any
  # takeover does, and holds every event acknowledged before.
  @cluster
  Scenario: An owner whose clock is behind a superseded owner's takes the stream over past its fence
    Given a 3-node cluster with 1 MiB segments
    When owner "ahead" takes stream "session-ahead" over with a clock 1 hour ahead
    And owner "ahead" appends 3 events to stream "session-ahead"
    And owner "second" takes stream "session-ahead" over
    Then owner "second"'s epoch is above owner "ahead"'s
    And owner "ahead"'s next append to stream "session-ahead" is refused, as another owner took over
    When owner "second" appends 2 events to stream "session-ahead"
    Then owner "second" reads every acknowledged event of stream "session-ahead" at its number, 5 of them

  @cluster
  Scenario: No sequence number is lost or given twice across takeovers with a node killed
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-1" over
    And owner "first" appends 20 events to stream "session-1"
    And node 1 is stopped
    And owner "second" takes stream "session-1" over
    Then owner "second" reads every acknowledged event of stream "session-1" at its number, 20 of them
    When owner "second" appends 10 events to stream "session-1"
    And node 1 is started
    And node 2 is stopped
    And owner "third" takes stream "session-1" over
    And owner "third" appends 5 events to stream "session-1"
    And node 2 is started
    And node 0 is killed and restarted
    Then owner "third" reads every acknowledged event of stream "session-1" at its number, 35 of them
    And owner "second"'s next append to stream "session-1" is refused, as another owner took over

  @cluster
  Scenario: A delete during a takeover deletes the stream for its owners, and its name starts again at 0
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-1" over
    And owner "first" appends 10 events to stream "session-1"
    And node 2 is stopped
    And owner "second" takes stream "session-1" over
    And stream "session-1" is deleted through node 0
    Then owner "second"'s next append to stream "session-1" is refused, as the stream is deleted
    And owner "first"'s next append to stream "session-1" is refused, as the stream is deleted
    When node 2 is started
    And owner "third" takes stream "session-1" over
    Then owner "third" reads every acknowledged event of stream "session-1" at its number, 0 of them
    When owner "third" appends 3 events to stream "session-1"
    And node 1 is killed and restarted
    Then owner "third" reads every acknowledged event of stream "session-1" at its number, 3 of them

  @cluster
  Scenario: A delete of a stream its owner has written nothing to yet deletes it for that owner
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-2" over
    And stream "session-2" is deleted through node 1
    Then owner "first"'s next append to stream "session-2" is refused, as the stream is deleted
    When owner "second" takes stream "session-2" over
    And owner "second" appends 2 events to stream "session-2"
    Then owner "second" reads every acknowledged event of stream "session-2" at its number, 2 of them

  @cluster
  Scenario: Retention turns an owned stream's log over, and a takeover numbers on from where it was
    Given a 3-node cluster with 1 MiB segments, where stream "session-3" keeps 2 seconds
    When owner "first" takes stream "session-3" over
    And owner "first" appends 10 events to stream "session-3"
    Then within 30 seconds retention has taken the first 10 events of stream "session-3" from every node
    When node 2 is killed and restarted
    And owner "second" takes stream "session-3" over
    And owner "second" appends 3 events to stream "session-3"
    Then owner "first"'s next append to stream "session-3" is refused, as another owner took over

  @cluster
  Scenario: A takeover after the stream's nodes moved keeps every event, with the node the move kept down
    The operator moves the stream: two of its three nodes hand it to two others and give it up.
    The one node the list kept is down before any owner writes again, so the next owner takes
    over from the two that got the stream by hand-off alone. They say how much of the log
    they hold, and the owner numbers on from there, never over an acknowledged event.
    Given a 5-node cluster with 1 MiB segments
    When the operator gives every node the list of all 5 nodes
    And the cluster has settled
    And owner "first" takes stream "session-7" over
    And owner "first" appends 10 events to stream "session-7"
    And owner "first" is done with stream "session-7"
    And the operator gives every node a list that leaves out two of stream "session-7"'s nodes
    And the cluster has settled
    And the one node of the stream that the list kept is stopped
    And owner "second" takes stream "session-7" over
    Then owner "second" reads every acknowledged event of stream "session-7" at its number, 10 of them
    When owner "second" appends 3 events to stream "session-7"
    Then owner "second" reads every acknowledged event of stream "session-7" at its number, 13 of them

  @cluster
  Scenario: A takeover while the stream moves waits for its new nodes, and then keeps every event
    The operator moves the stream, and the one node the list kept goes down before the others
    hand it off. The two nodes the list put it on hold none of it yet: they promise nothing
    until they have settled under the list, and when they do they take the copies of the
    stream's earlier nodes. The next owner then numbers on from where the stream was.
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When the operator gives every node the list of all 5 nodes
    And the cluster has settled
    And owner "first" takes stream "session-8" over
    And owner "first" appends 10 events to stream "session-8"
    And owner "first" is done with stream "session-8"
    And the operator gives every node a list that leaves out two of stream "session-8"'s nodes
    And the one node of the stream that the list kept is stopped
    Then owner "second" taking stream "session-8" over is refused, as its new nodes have not settled
    When the one node of the stream that the list kept is started
    And the two nodes the list moved stream "session-8" to settle under it
    And the one node of the stream that the list kept is stopped
    And owner "second" takes stream "session-8" over
    Then owner "second" reads every acknowledged event of stream "session-8" at its number, 10 of them

  # (crates/models/src/owned_settle.rs, OwnedSettle rule emptied_waits)
  @cluster
  Scenario: A node started again on an empty disk is not counted for the events it held, as a list drops the last node that has them
    The owner's last events are on two of the stream's three nodes. One of those loses its disk, and the
    other goes down and is taken out of the list. The two nodes left cannot tell what the owner had
    acknowledged: they wait for the one taken out, and the stream has no new owner till it is back.
    Given a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And owner "first" takes stream "session-witness" over through node 1
    And owner "first" appends 5 events to stream "session-witness"
    And node 0 is stopped
    And owner "first" appends 5 events to stream "session-witness"
    And owner "first" is done with stream "session-witness"
    And nodes 1 and 2 are killed
    And node 0 is started
    And node 1 is replaced by an empty one
    And the operator forces the list of nodes 0 and 1
    Then node 0's log says "3 earlier nodes answered" within 30 seconds
    And owner "second" taking stream "session-witness" over is refused, as its new nodes have not settled
    When node 2 is started
    And no node waits for another to settle, within 60 seconds
    And owner "second" takes stream "session-witness" over through node 0
    Then owner "second" reads every acknowledged event of stream "session-witness" at its number, 10 of them

  # (crates/models/src/owned_config.rs, MC_owned_config_copies_unpulled)
  @cluster
  Scenario: A stream's copies go from 5 to 3, and no event acknowledged on the nodes that leave is lost
    Two of the three nodes that keep the stream were down as its second owner wrote, so its
    events are on the two nodes that leave and on one that stays. The others then go down too,
    before anything brings those two up, and all come back. The operator lists 3 copies.
    The nodes that stay settle before the two that leave hand anything off, and take the second
    owner's log as they do: the next owner, with the one that had it down, numbers on from there.
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When the operator gives every node the list of all 5 nodes, with 5 copies of the streams "wide/*"
    And the cluster has settled
    And owner "first" takes stream "wide/1" over
    And owner "first" appends 5 events to stream "wide/1"
    And owner "first" is done with stream "wide/1"
    And two of the three nodes that 3 copies of stream "wide/1" keep are stopped
    And owner "second" takes stream "wide/1" over
    And owner "second" appends 5 events to stream "wide/1"
    And owner "second" is done with stream "wide/1"
    And the nodes still up are killed, and every node is started
    And the operator gives every node the list of all 5 nodes, with 3 copies of the streams "wide/*"
    And the three nodes the list kept of stream "wide/1" settle under it
    And the third of them is stopped
    And owner "third" takes stream "wide/1" over
    Then owner "third" reads every acknowledged event of stream "wide/1" at its number, 10 of them

  # (crates/models/src/owned_config.rs, MC_owned_config_skip_unlearned)
  @cluster
  Scenario: A node that was down while a list came and went takes the log of the node that list named
    The stream goes from two nodes to another, where its second owner writes, and then to the
    first alone, down since before. The operator takes the two out one at a time, the silent one
    first, as the command asks. That node never went by the lists between, and the other node it
    knows of let the stream go. The operator's command says which list was before.
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When the operator gives every node the list of all 5 nodes, with 2 copies of the streams "wide/*"
    And the cluster has settled
    And owner "first" takes stream "wide/3" over
    And owner "first" appends 5 events to stream "wide/3"
    And owner "first" is done with stream "wide/3"
    And the first of the two nodes of stream "wide/3" is stopped
    And the operator gives the list of the nodes other than the one stopped, with 1 copy of the streams "wide/*"
    And the cluster has settled
    And the operator gives the list of the nodes other than those two, with 1 copy of the streams "wide/*"
    And the cluster has settled
    And owner "second" takes stream "wide/3" over
    And owner "second" appends 5 events to stream "wide/3"
    And owner "second" is done with stream "wide/3"
    And the operator gives the list of all the nodes, which moves stream "wide/3" to the one stopped, with 1 copy of the streams "wide/*"
    And the one stopped is started, and settles before stream "wide/3" is handed off
    And the node that had it meanwhile is stopped
    And owner "third" takes stream "wide/3" over
    Then owner "third" reads every acknowledged event of stream "wide/3" at its number, 10 of them

  # (crates/models/src/owned_settle.rs, MC_owned_settle_ckpt_dropped)
  @cluster
  Scenario: A checkpoint outlives a change of its stream's copies while no owner holds it
    Each node of the stream takes the others' copies as it settles under the new list. No owner
    is there to tell the checkpoint again, and the next one resumes from it all the same.
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When the operator gives every node the list of all 5 nodes, with 3 copies of the streams "wide/*"
    And the cluster has settled
    And owner "first" takes stream "wide/2" over
    And owner "first" appends 4 events to stream "wide/2"
    And owner "first" writes a checkpoint to stream "wide/2"
    And owner "first" appends 5 events to stream "wide/2"
    And owner "first" is done with stream "wide/2"
    And the operator gives every node the list of all 5 nodes, with 5 copies of the streams "wide/*"
    And the cluster has settled
    And owner "second" takes stream "wide/2" over
    Then owner "second" is handed stream "wide/2"'s checkpoint, and reads every acknowledged event from it on

  @cluster
  Scenario: A node down while retention turned the log over is brought up by the next takeover
    A node that missed events while the others' retention took them can be sent them by no
    node: the owner tells it where retention left the log, and it holds what lies below as
    gone, as the others do. Else, with another node down, no takeover could finish.
    Given a 3-node cluster with 1 MiB segments, where stream "session-6" keeps 2 seconds
    When owner "first" takes stream "session-6" over
    And node 2 is stopped
    And owner "first" appends 10 events to stream "session-6"
    Then within 30 seconds retention has taken the first 10 events of stream "session-6" from every node up
    When node 2 is started
    And node 0 is stopped
    And owner "second" takes stream "session-6" over
    And owner "second" appends 3 events to stream "session-6"
    Then owner "first"'s next append to stream "session-6" is refused, as another owner took over

  @cluster
  Scenario: A checkpoint survives retention, and the next owner resumes from it with a node down
    An owner writes a checkpoint of its state into its stream. Retention takes what lies
    before it and nothing from it on, on every node, across a restart, and the next owner to
    take the stream over is handed the checkpoint and reads every event after it.
    Given a 3-node cluster with 1 MiB segments, where stream "session-7" keeps 2 seconds
    When owner "first" takes stream "session-7" over
    And owner "first" appends 4 events to stream "session-7"
    And owner "first" writes a checkpoint to stream "session-7"
    And owner "first" appends 5 events to stream "session-7"
    Then within 30 seconds retention has taken the first 4 events of stream "session-7" from every node
    And after 4 more seconds every node up still holds stream "session-7" from its checkpoint on
    When node 2 is killed and restarted
    And node 0 is stopped
    And owner "second" takes stream "session-7" over
    Then owner "second" is handed stream "session-7"'s checkpoint, and reads every acknowledged event from it on
    And after 4 more seconds every node up still holds stream "session-7" from its checkpoint on

  @cluster
  Scenario: A handoff reaches every reader and the next owner, and fences no one
    An owner that hands its stream off writes a handoff naming who it hands to, with a note.
    Readers read it as the stream's last event, typed; whoever takes the stream over next is
    told it, whether or not it is the one named.
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-8" over
    And owner "first" appends 3 events to stream "session-8"
    And owner "first" hands stream "session-8" off to "reviewer", noting "tests pass, over to you"
    Then within 20 seconds a reader of every node reads owner "first"'s handoff to "reviewer" as stream "session-8"'s last event, typed as a handoff
    When node 1 is stopped
    And owner "next" takes stream "session-8" over
    Then owner "next" is told stream "session-8"'s last word is owner "first"'s handoff to "reviewer", noting "tests pass, over to you"
    And owner "first"'s next append to stream "session-8" is refused, as another owner took over

  @cluster
  Scenario: A reader of any node never reads a superseded owner's event, across a node killed and restarted
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-4" over
    And owner "first" appends 5 events to stream "session-4"
    And node 2 is stopped
    And owner "second" takes stream "session-4" over
    And node 2 is started
    Then owner "first"'s next append to stream "session-4" is refused, as another owner took over
    When owner "second" appends 3 events to stream "session-4"
    Then within 20 seconds a reader of every node reads exactly the acknowledged events of stream "session-4", 8 of them
    When node 2 is killed and restarted
    And owner "second" appends 1 events to stream "session-4"
    Then within 20 seconds a reader of every node reads exactly the acknowledged events of stream "session-4", 9 of them

  @cluster
  Scenario: A node down for an owner's append reads it once it is back, with no append after
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-idle" over
    And node 2 is stopped
    And owner "first" appends 5 events to stream "session-idle"
    And node 2 is started
    Then within 20 seconds a reader of every node reads exactly the acknowledged events of stream "session-idle", 5 of them

  @cluster
  Scenario: An operator reads who holds an owned stream's pen, with a node down
    `leader0-node owner <stream>` asks each node for its copy of the stream: the epoch it is
    fenced at (the owner that holds the pen), the runs of the log (each owner's epoch and
    first sequence number), how many events it holds, and whether it is deleted.
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-5" over
    And owner "first" appends 4 events to stream "session-5"
    And owner "second" takes stream "session-5" over
    And owner "second" appends 2 events to stream "session-5"
    Then the operator's owner command shows every node of stream "session-5" fenced at owner "second", holding 6 events in runs of owner "first" from 0 and owner "second" from 4
    When node 2 is stopped
    And stream "session-5" is deleted through node 0
    Then the operator's owner command shows stream "session-5" deleted on nodes 0 and 1, and that node 2 did not answer

  @cluster
  Scenario: The node running an owner is killed mid-append: the owner claims again elsewhere, and no event is lost or stored twice
    An owner's owner runs on one node of the cluster. That node killed while the owner
    appends, the owner does not know whether its append in flight was stored. It claims the
    stream again, through a node up: the claim holds every acknowledged event, and its next
    sequence number says whether that append was stored; if not, the owner sends it again
    there.
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-10" over through node 0
    And owner "first" appends 5 events to stream "session-10"
    And node 0 is killed while owner "first" appends 200 events to stream "session-10", and owner "first" claims it again and sends on
    Then owner "first" reads every acknowledged event of stream "session-10" at its number, 205 of them

  @cluster
  Scenario: The node running a takeover is killed while it brings a node up: the next claim holds every event, and fences the first
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-11" over through node 1
    And node 2 is stopped
    And owner "first" appends 300 events of 4 KiB to stream "session-11"
    And node 2 is started
    And node 0 is killed while owner "second" takes stream "session-11" over through it
    And owner "second" takes stream "session-11" over through node 1
    Then owner "second" reads every acknowledged event of stream "session-11" at its number, 300 of them
    And owner "first"'s next append to stream "session-11" is refused, as another owner took over

  @cluster
  Scenario: A plain writer's batch is refused on a stream an owner took over
    A node that has promised ownership refuses an incompatible plain writer's batch, so a
    writer cannot acknowledge copies beside the owner.
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-1" over
    And owner "first" appends 1 events to stream "session-1"
    Then a new writer of stream "session-1" is refused by node 0
    And owner "first" reads every acknowledged event of stream "session-1" at its number, 1 of them

  @cluster
  Scenario: A plain writer's batch acknowledged on one node keeps every claim out, through the other nodes too
    A writer may have its batch acknowledged on one node alone (1 copy), and nothing on the
    other nodes says so. A claim of a stream no owner has held therefore needs every node's
    promise: with the writer's node down it cannot complete, and says why; with it up, that
    node refuses, as the stream is a writer's.
    Given a 3-node cluster with 1 MiB segments
    And node 0 says it has heard its peers since it started, within 10 seconds
    When node 1 is stopped
    And node 2 is stopped
    And a writer appends a batch to stream "plain-1" through node 0 with 1 copies
    And node 1 is started
    And node 2 is started
    And node 0 is stopped
    Then owner "first" taking stream "plain-1" over through node 1 cannot complete, as it needs all 3 nodes' promises
    When node 0 is started
    Then owner "first" taking stream "plain-1" over through node 1 is refused, as a writer wrote it

  # (crates/models/src/owned_config.rs, MC_owned_config_down_forgotten)
  @cluster
  Scenario: A plain writer's batch on a node taken out of the cluster while it was down keeps every claim out
    A writer's batch is acknowledged on one node alone, which goes down, and the operator takes
    it out of the cluster. The others settle without it, and know they did: they promise no
    claim of a stream it may hold a batch of till it is back. Back, it hands its batch over,
    and the claim is refused as the stream is a writer's.
    Given a 4-node cluster with 1 MiB segments
    And node 3 says it has heard its peers since it started, within 10 seconds
    When node 0 is stopped
    And node 1 is stopped
    And node 2 is stopped
    And a writer appends a batch to stream "plain-6" through node 3 with 1 copies
    And node 0 is started
    And node 1 is started
    And node 2 is started
    And node 3 is stopped
    And the operator forces the list of the nodes other than node 3
    And the cluster has settled
    Then node 0's metrics say it settled without node 3, within 10 seconds
    And owner "first" taking stream "plain-6" over through node 0 cannot complete, as it needs all 3 nodes' promises
    When node 3 is started
    And the cluster has settled
    Then node 0's metrics say it settled without no node, within 10 seconds
    And owner "first" taking stream "plain-6" over through node 0 is refused, as a writer wrote it

  @cluster
  Scenario: A plain writer's batch acknowledged on a majority keeps a claim out, asked of the node that missed it
    Given a 3-node cluster with 1 MiB segments
    When node 2 is stopped
    And a writer appends a batch to stream "plain-2" through node 0 with 2 copies
    And node 2 is started
    Then owner "first" taking stream "plain-2" over through node 2 is refused, as a writer wrote it

  @cluster
  Scenario: With a node down a new owned stream cannot be claimed, and once claimed a majority takes it over
    A stream no owner has held needs every node's promise; once an owner's log is on its nodes,
    every one of them refuses a plain writer, and the next claim needs a majority.
    Given a 3-node cluster with 1 MiB segments
    When node 2 is stopped
    Then owner "first" taking stream "session-13" over through node 0 cannot complete, as it needs all 3 nodes' promises
    When node 2 is started
    And owner "first" takes stream "session-13" over
    And owner "first" appends 2 events to stream "session-13"
    And node 2 is stopped
    And owner "second" takes stream "session-13" over
    Then owner "second" reads every acknowledged event of stream "session-13" at its number, 2 of them

  @cluster
  Scenario: A stream of an owned class takes no plain writer, and is claimed by a majority with a node down
    An operator's list makes a class of streams owned: no node takes a plain writer's batch of
    one, so no batch can be acknowledged on one node alone, and a stream of it no owner has held
    is claimed by a majority, not every node.
    Given a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes, where the streams "session/*" are owned
    And node 2 is stopped
    Then a new writer of stream "session/1" is refused by node 0
    When owner "first" takes stream "session/1" over
    And owner "first" appends 2 events to stream "session/1"
    And node 2 is started
    Then owner "first" reads every acknowledged event of stream "session/1" at its number, 2 of them

  # (crates/models/src/owned_settle.rs, MC_owned_settle_away_forgot)
  @cluster
  Scenario: A node left alone by a list lets no owner claim a stream most of whose nodes it did not hear
    Two of three nodes gave a stream its owner while the third was down, and are down as the
    operator takes them out of the cluster. The third knows nothing of the stream. It knows it
    settled without most of its nodes: a claim is refused, till they are back and handed it over.
    Given a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes, where the streams "session/*" are owned
    And the cluster has settled
    And node 0 is stopped
    And owner "first" takes stream "session/3" over
    And owner "first" appends 2 events to stream "session/3"
    And owner "first" is done with stream "session/3"
    And node 1 is stopped
    And node 2 is stopped
    And node 0 is started
    And the operator forces the list of node 0 alone, where the streams "session/*" are owned
    Then node 0's metrics say it settled without nodes 1 and 2, within 20 seconds
    When node 0 is killed and restarted
    Then node 0's metrics say it settled without nodes 1 and 2, within 20 seconds
    And owner "second" taking stream "session/3" over through node 0 cannot complete, as node 0 promises no claim of it
    When node 1 is started
    And node 2 is started
    Then node 0's metrics say it settled without no node, within 20 seconds
    When owner "second" takes stream "session/3" over through node 0
    Then owner "second" reads every acknowledged event of stream "session/3" at its number, 2 of them

  # (crates/models/src/owned_settle.rs, MC_owned_settle_away_trimmed_unasked)
  @cluster
  Scenario: A node that settles knows of a stream whose every event retention took, and the next owner numbers on
    A node was down while a stream had its owner, and retention has taken every event since. The
    operator replaces another of its nodes. The first node and the new one read no event of the
    stream from the node that is left. It tells them of it, so with that node down too the next
    owner numbers on from the events acknowledged, and gives no number twice.
    Given a 4-node cluster with 1 MiB segments, where stream "session/9" keeps 2 seconds
    When the operator gives the list of nodes 0, 1 and 2, where the streams "session/*" are owned
    And the cluster has settled
    And node 0 is stopped
    And node 3 is stopped
    And owner "first" takes stream "session/9" over
    And owner "first" appends 10 events to stream "session/9"
    Then within 30 seconds retention has taken the first 10 events of stream "session/9" from every node up
    When node 2 is stopped
    And node 1 is killed and restarted
    And node 0 is started
    And node 3 is started
    And the operator forces the list of nodes 0, 1 and 3, where the streams "session/*" are owned
    And the cluster has settled
    And node 1 is stopped
    And owner "second" takes stream "session/9" over through node 0
    And owner "second" appends 3 events to stream "session/9"
    Then owner "first"'s next append to stream "session/9" is refused, as another owner took over

  # (crates/models/src/owned_settle.rs, MC_owned_settle_away_emptied_counts)
  @cluster
  Scenario: No owner claims a stream whose events only a node that is down still has, another having lost its disk
    Two of three nodes gave a stream its owner while the third was down. One of the two loses its disk,
    and the other is down as the operator puts a node that never had the stream in its place. No node that is up has
    heard of the stream, but they know that a node that lost its disk and one they did not hear are most of
    its nodes: a claim is refused till the one that is down is back.
    Given a 4-node cluster with 1 MiB segments
    When the operator forces the list of nodes 0, 1 and 2, where the streams "session/*" are owned
    And the cluster has settled
    And node 0 is stopped
    And owner "first" takes stream "session/4" over through node 1
    And owner "first" appends 2 events to stream "session/4"
    And owner "first" is done with stream "session/4"
    And nodes 1 and 2 are killed
    And node 0 is started
    And node 1 is replaced by an empty one
    And the operator forces the list of nodes 0, 1 and 3, where the streams "session/*" are owned
    Then node 0's metrics say it settled without node 2, within 30 seconds
    And owner "second" taking stream "session/4" over through node 0 cannot complete, as node 0 promises no claim of it
    When node 2 is started
    Then node 0's metrics say it settled without no node, within 30 seconds
    And node 1's metrics say it settled without no node, within 30 seconds
    When owner "second" takes stream "session/4" over through node 0
    Then owner "second" reads every acknowledged event of stream "session/4" at its number, 2 of them

  @cluster
  Scenario: A node wiped and started on a config that lacks an owned class refuses a plain writer of it, once it has heard a peer
    A node whose config names peers asks them for their list before it acknowledges anything,
    and goes by the newest: a node that lost its data takes no plain writer of a class its
    peers' list made owned, though its own config says nothing of the class.
    Given a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes, where the streams "session/*" are owned
    And node 2 is stopped
    And node 2's data directory is wiped
    And node 2 is started
    Then node 2 says it has heard its peers since it started, within 10 seconds
    And a new writer of stream "session/2" is refused by node 2

  @cluster
  Scenario: A node that lost its data refuses a plain writer of a stream an owner holds
    A stream's owner has every one of its nodes refuse plain writers from its takeover on. A node
    whose data directory was lost forgot that till the owner wrote to it again or it settled, which
    waits for every peer, and acknowledged a plain writer's batch, one copy. It asks its peers for
    what owners have taken before it takes one: here with the node the owner writes through down.
    Given a 3-node cluster with 1 MiB segments
    When owner "first" takes stream "session-14" over
    And owner "first" appends 2 events to stream "session-14"
    And node 2 is stopped
    And node 2's data directory is wiped
    And node 0 is stopped
    And node 2 is started
    Then node 2 says it has heard its peers since it started, within 10 seconds
    And a new writer of stream "session-14" is refused by node 2
    When node 0 is started
    And owner "second" takes stream "session-14" over
    And owner "second" appends 2 events to stream "session-14"
    Then owner "second" reads every acknowledged event of stream "session-14" at its number, 4 of them

  @cluster
  Scenario: A new cluster's first appends are acknowledged
    Each node of a new cluster asks its peers for their list before its first acknowledgement:
    the first appends through each node, straight after the nodes start, are acknowledged.
    Given a 3-node cluster with 1 MiB segments
    When a writer appends a batch to stream "first-0" through node 0 with 2 copies
    And a writer appends a batch to stream "first-1" through node 1 with 2 copies
    And a writer appends a batch to stream "first-2" through node 2 with 2 copies

  @cluster
  Scenario: An owner's event of 5 MiB, past what a batch in JSON held, is stored whole and read back
    Given a 3-node cluster with 8 MiB segments
    When owner "first" takes stream "session-12" over
    And owner "first" appends 1 events of 5120 KiB to stream "session-12"
    Then owner "first" reads every acknowledged event of stream "session-12" at its number, 1 of them

  @community
  Scenario: An owner's writes do not grow the node's database once another stream was used
    Each write of an owned stream's record takes new pages of the node's database, and those of
    the record before are used again, whatever was read from it meanwhile (before: from the first
    use of a stream not in RAM until the next checkpoint, up to 10 s, every such write grew the
    file).
    Given a 1-node cluster of nodes limited to 1024 MiB of memory each, with 8 MiB segments and:
      | retention_interval_ms | 3600000 |
    When owner "first" takes stream "session-9" over
    And owner "first" appends 100 events to stream "session-9"
    Then the size of node 0's streams database is noted
    When 10 streams named "m/" each get a batch of 100 bytes with 1 copy, 8 in flight
    And owner "first" appends 3000 events to stream "session-9"
    Then node 0's streams database is at most 16 MiB larger than noted
