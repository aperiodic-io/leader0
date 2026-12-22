# Owned streams: stage 0 transition system, host assumptions and counterexamples

This is the stage-0 record for owned streams at reference revision
`8eac680520b25d0fc5b28df75d503f4eb45ed940` (`crates/node/src/owner.rs`,
`crates/node/src/owned.rs`, `crates/node/src/node/ownership.rs`,
`crates/cluster/src/node.rs`, and the existing models in
`crates/models/src/owned.rs` and `crates/models/src/owner_rpc.rs`). It states the
transition system and its host assumptions, records reproducible counterexamples and
new writer, shrink and skew cases, and lists the rules that are currently sufficient and
those that require a protocol or policy change.

The Rust models are the executable checks; this document is their shared specification.
Production changes in this stage are limited to the confirmed settlement and plain-write
races below, with models, tests and documentation in the same change.

## 1. Transition system

The system is two deterministic state machines for one stream generation, with the host
routing events and serializing local transitions. A process may host a replica, a
coordinator, or both.

### 1.1 Recoverable replica state

Logical facts per stream generation; a node reconstructs or persists them atomically
before it serves again:

| Fact | Meaning | Across a crash/restart |
|---|---|---|
| `generation` / delete floor | The current stream generation and the highest deleted epoch | Durable; an older generation's writes and promises at or below the floor are refused |
| `fence` | Highest owner epoch promised or accepted at this node | Durable; a promise persists before its answer and a restart cannot lower it |
| Accepted owner runs | Sparse `(epoch, start)` runs and their held prefix evidence | Durable; incomplete suffixes are not ranked as held |
| Writer-log evidence | Whether the node holds an owner's log or a writer log (its `ends`, even after retention took batches) | Owner log and writer log presence survive retention; deletion removes them for the deleted generation |
| Ledger marks | Acknowledged prefix mark, checkpoint mark, durable trim/gone boundary, held checkpoint pin | Durable or safely recomputable from the log; a missing range is not treated as authorized trimming without evidence |
| Membership obligations | Current list and every list the node went by since settlement, plus carried intermediate list definitions | A list is durable before the node goes by it; settlement records durable evidence before retirement; a restart learns the same obligations |
| Writer evidence | Whether a plain writer's batch is admitted, durable, replicated, repaired, retained or deleted | Admission and durable storage are distinct; a deletion resets evidence only for a new generation |
| Ownership promise | Per-node granted promise epoch (not merely a raised fence after a refusal) | Durable with the fence; support for a partial promise is not ownership |

A replica does not choose an epoch, a quorum or a winner. It compares epochs, refuses
what its durable facts refuse, and reports the facts the coordinator asks for.

### 1.2 Disposable coordinator state

| Fact | Meaning |
|---|---|
| Epoch and candidate prefix | The claimant's epoch, plus the ranking of eligible returned copies |
| Responding nodes and named lists | Distinct promises/sync acceptances and the list masks in their replies |
| Adoption progress | Which nodes hold the candidate log and which promised; a partial promise is not a successful claim |
| Outstanding operation | The operation identity, whether its outcome is known or uncertain, and whether the coordinator stepped down |
| Per-peer held positions / ack watermark | What each peer is known to hold and the last acknowledged position |
| Membership view | The stream's nodes and rules by the coordinator's current list, and every obligation discovered in replies |

A coordinator may disappear at any time. A new coordinator must be built at a new epoch
from durable replica evidence; the same epoch is never reconstructed after loss.

### 1.3 Pending host work

Pending actions carry correlation IDs and dependencies. A reply is released only for the
matching completed persistence, and an uncertain write or cancellation invalidates the
outstanding operation rather than converting uncertainty into refusal. The models
represent admission (`pending`), durable delivery, replication/repair and crashes
separately; the host performs the physical write and routes the event.

### 1.4 Stream generation and exclusive mode

Within one stream generation a node's observable mode is:

- `Unclaimed`: no plain writer batch is acknowledged and no owner has a majority of
  promises.
- `Writer`: a plain writer batch is acknowledged and no owner has a majority of promises.
- `Owned(epoch)`: a claim at `epoch` has the promises the fence-set rule needs (§4.1: every
  node until an owner's log is handed over, then a majority) and, when established, an owner
  log adopted by a majority. A partial promise is not `Owned`.
- `mixed` is forbidden by the exclusive-mode invariant. The forbidden state is an
  acknowledged plain writer batch together with a successful ownership claim.

Evidence rules:

- **Retention:** retention takes a node's writer batch, but the writer log remains in the
  node's ends and still refuses an ownership promise until the stream generation is
  deleted. (`Store::ends`; model rule `trim_keeps_end`.)
- **Deletion:** a delete floor clears the stream's writer and owner evidence on a node and
  fences older epochs; a majority delete closes the generation. A node that missed the
  delete can retain old data until it learns the floor (a liveness delay, not authority
  to resurrect the generation).
- **Recreation:** a new generation starts unclaimed. The deleted generation's
  acknowledgement facts do not carry into it (`new_generation`). A node that still holds
  old writer evidence may refuse new claims until it applies the floor; that is liveness,
  not permission to report the new generation owned.

### 1.5 Transitions

**Replica transitions (modelled in `OwnedWriter` and `OwnedSkew`):**

- `Promise(epoch)` (`Copy::promise`, `Node::owned_control`): persist the raised fence
  before replying; return the held copy and list obligations. A node refuses if its
  delete floor or a newer fence refuses the epoch, if it is new to the stream and has not
  settled, or when the writer/owner exclusion rule refuses.
- `Look` after recording a promise (`Node::owned_control`): decide whether the node grants
  the promise from what it holds *after* the durable promise is recorded. A refusal still
  leaves the fence raised, but a raised fence is not a granted promise.
- `Accept`/`Adopt(epoch, log, batch)` (`Copy::accept`, `Node::owned_control`): truncate a
  losing suffix logically, preserve acknowledged prefixes, persist the new runs/mark/
  checkpoint/gone point, answer only after persistence, and refuse older epochs/deleted
  generations.
- `AdmitLocal`, `AdmitPeer`, `AdmitRepair`, `Deliver` and `Repaired` (plain writer batch):
  admission accepts a batch locally or for peer replication, repair copies a held one (never
  refused by a promise, never an acknowledgement); delivery persists it and
  may acknowledge it. A write already past admission is either serialized against the
  promise's durable effects or revalidated atomically when committing.
- `Trim`, `Delete`, `Recreate`: retention keeps writer-log end evidence; a majority delete
  closes the generation; recreation clears old-generation acknowledgement evidence.
- `AdoptList`, `Settle`, `Pull`, `HandOff`, `Release`: a node goes by a newer list at its
  own time, settles by pulling copies from a majority of every applicable earlier list,
  hands off entries before releasing a stream it leaves, and carries list obligations
  forward until safe retirement. A crash after copying bytes but before settlement keeps
  durable bytes and obligations and repeats settlement.

**Coordinator transitions (modelled in `OwnedWriter`, `WriterCopies`, `OwnedSkew` and
existing `OwnedStreams`/`OwnedCopies`):**

- `Takeover`: gather distinct promises and copies, rank only prefixes actually held,
  require the fence-set rule's promises of each list named by replies and of the count read
  (§4.1: all of them, or a majority once a promise handed over an owner's log), persist
  adoption on a majority, and only then treat the claim as successful (`Own`). A partial
  promise or failed adoption is not ownership.
- `Append`/`OldAck(S)`: reserve the next position before dispatch; a node's acceptance
  counts only if the node holds the stream by its list and does not fence the epoch.
  Acknowledgement requires the writer count/old majority and a majority of every list in
  the replies; a fenced answer stops the old owner, and ambiguity poisons the epoch.
- `StepDown`/`Uncertain`: a fenced answer or an uncertain outcome prevents a new
  acknowledgement; an old owner reaches only reachable nodes when no fenced answer
  reaches it.
- `HandOff`/`Release`: overlap with takeover is allowed; a leaving node transfers entries
  to the new stream's nodes before release.

## 2. Host assumptions and obligations

These are assumptions of the abstract transition system and obligations to test at the
adapter; the models check the logical order only where stated.

1. **Persistence before reply.** A promise, adoption, checkpoint, mark, gone point or
   writer batch is on stable storage before a reply that depends on it. A failed sync or
   database write fences the node across streams before any dependent reply.
2. **Serialization or atomic validation.** Admission of a plain writer batch and a promise
   affecting the same stream must be serialized through their durable effects, or the
   commit must validate the observed version atomically. A read followed by an unrelated
   write leaves the race open. (Model checks both arms via `owner_refuses_write` and
   `commit_check`.)
3. **Authenticated, bound messages.** Peers are authenticated; responses bind to request,
   generation and sender. Reordering, duplication, timeout and dropped futures preserve
   uncertainty and cannot manufacture a successful decision or a definitive refusal.
4. **Ack means durable.** Default durability requires stable storage before counting a
   copy; deferred flush is a separate configuration with its own replica threshold and
   fatal failure consequence. The host fences on any failed persistence.
5. **One durable decision order.** Storage observations and conflicting local admissions
   go through one transaction or one locked/validated path; cancellation and stale
   completions release no dependent reply and cannot leave an old coordinator live at the
   same epoch.
6. **Evidence of physical storage.** A node can tell whether bytes are present, whether a
   range was durably trimmed or deleted, and which checkpoint payload remains pinned.
   Missing data is not evidence of authorization to trim or forget.
7. **Membership list delivery and obligation carrying.** A list is persisted before it is
   used. A node keeps every list it went by until retirement, and list adoption carries
   all intermediate list definitions/obligations so a node that never saw an intermediate
   list cannot omit them. Replies include every obligation needed for safety.
8. **Retirement evidence.** Old list records may be forgotten only after durable evidence
   shows every quorum of the old list can no longer make a conflicting new decision
   (e.g. a majority of the old list is fenced/adopted under the new generation or its
   evidence has been transferred to the new set). This is a proof obligation of the
   protocol, not a local timeout.
9. **Determinism boundary.** The engine reads no clock, creates no task, chooses no random
   value and waits for no I/O. The host supplies the resulting actions.
10. **Network delivery model.** A node may be unreachable asymmetrically; a coordinator's
    request can reach only a subset of reachable nodes. The skew models use this to delay
    list delivery and acknowledgement independently per node.

## 3. Safety properties

| Property | Observation |
|---|---|
| Agreement / prefix consistency / no lost ack | No different bytes are acknowledged at one position; a later successful owner preserves every acknowledged position still required by retention and deletion (`NoLostAck`). |
| Durable promise / fencing | A restart cannot lower the effective fence; no older owner decides a conflicting suffix after a takeover (`fence`, `by_log`). |
| Ack after persistence | Every success has the required distinct replicas and storage evidence under the selected durability policy (`admitted`/`Deliver`). |
| Exclusive mode | An acknowledged plain writer and a successful ownership claim cannot coexist in a generation (`ExclusiveMode`; `WriterStreamUnclaimed`). |
| Read committed / checkpoint safety | Reads stay within acknowledged prefixes; transferred checkpoints belong to that prefix and remain recoverable (`OwnedStreams` rows). |
| Quorum intersection / safe retirement | A later takeover encounters the evidence needed to preserve every earlier decision even while configurations differ (`NoLostAck`, `AckKept`). |
| Delete and retention safety | A deleted generation stays fenced; a missing range is not treated as authorized trimming without evidence. |
| No false refusal | A definitively refused operation cannot later become acknowledged; a possibly chosen operation may return unknown (`OwnedStreams`, `OwnerRpc` rows). |

Liveness is separate: eventual delivery, stable membership and storage progress, an
available quorum for each outstanding obligation, an available prefix source and an
eventually uncontested claimant. The models do not prove liveness; a permanent partition
may require a new client request.

## 4. Writer and owner exclusion (Q3)

### 4.1 Fixed three-node list

For three nodes, a successful claim needs two promises. A writer's batch acknowledged on
two nodes therefore intersects every claim majority: with `refuse_written`, `look_after`
and `by_log`, a node holding the writer log and no owner log refuses the claim promise
after recording it. The original draft counterexamples remain:

- `MC_owned_writer_claimed` (`refuse_written` off): two holders promise, claim owns
  (`WriterStreamUnclaimed`).
- `MC_owned_writer_look_first` (`look_after` off): a batch stored between the look and the
  promise record is missed (`WriterStreamUnclaimed`).
- `MC_owned_writer_by_fence` (`by_log` off): a refused promise's raised fence lets a later
  claim in (`WriterStreamUnclaimed`).

**Sub-majority writer acknowledgements break the intersection argument.** A legal
producer/copies setting of one stores and acknowledges a writer batch on one node (A);
a claim's majority {B,C} never touches A, promises on both, and owns. Local refusal at A
does not help because A is outside the claim set. `MC_owned_writer_minority` keeps this
counterexample (`writer_majority` off). Therefore **the local refusal rule alone cannot
establish exclusion**. The required policy is: every permitted writer acknowledgement set
must intersect every successful ownership claim set — for a fixed list, at least a
majority of the stream's nodes. With that rule the models hold (`MC_owned_writer`,
23,082 states). Alternatives beside a majority writer acknowledgement, each with a
different availability or product cost:

- a claim needs `n - w + 1` promises, where `w` is the writer's acknowledgement count;
- claims are refused on streams whose writers may acknowledge below a majority;
- a stream records its mode (plain or owned) when it is created.

**The fence-set rule (built).** The policy chosen is the first alternative: a claim needs
`n - k + 1` promises, `k` the number of nodes a plain writer's batch may be acknowledged on,
never fewer than a majority (`OwnedWriter` rule `fence_set`; `decide::claim_need`). Every
claim set then meets every writer acknowledgement set at a node that holds the writer's data,
and with the fixed-list refusal rules (`refuse_written`, `look_after`, `by_log`, now in the
code) that node refuses. The rules are taken over from the draft fix of leader0#42, which this
change supersedes: its refusal (`Refused::Written`, answered `OwnerCode::Exists`) is kept, its
look moved under the plain-write gate and into the replica engine, and the claim's quorum
added, without which its refusal covered only majority writers.

*How a claim learns `k`.* Nothing on a stream's nodes records the `copies` a producer used
for a batch (it is the append request's, `encode_append`), so the code takes the fewest a
writer may use, `k = 1` (`decide::WRITER_COPIES`): a claim needs every node of the stream and
of each list its answers name. One exception keeps later claims available: a claim one of
whose promises handed over an owner's log needs a majority (rule `owned_log`). That log was
adopted after a claim that every node promised, and each node that promised refuses plain
writes from then on (`owner_refuses_write`), so no writer's batch can be acknowledged on the
stream any more; a raised fence is no such sign, since a partial or refused claim leaves one
(`MC_owned_writer_k1_fence_as_log` fails `ExclusiveMode`). The alternatives considered:

- *The stream's class or config*: a minimum writer `copies` per class, with plain appends
  below it refused. It needs a field every operator sets correctly and a placement-list
  format change, and a wrong setting breaks exclusion silently.
- *The copies count recorded with the writer's log on the nodes, reported in promise
  replies*: a segment or index format change, and the count would be read only from the
  nodes that hold the batch, which refuse the claim anyway; a claim that never reaches them
  learns nothing from it.
- *The worst case (`k = 1`)*: chosen, with the owner's-log exception. No disk or list format
  changes; the wire gains one `Refused` variant, which a node of the release before reads
  as no answer (its claim fails, outcome unknown).

*Owned classes (rules `class_refuses`, `adopt_clean`, `class_settled`; the owner's decision
after the first review).* The availability cost below is too high for streams made all the
time (sessions, forks, Kafka topics), so the class alternative is built beside the worst case:
an operator's list names owned classes (`Rules::owned`, scheme 2); every node going by it
refuses a plain writer's batch of them (a client's or a peer's; repair as before), so `k` is
irrelevant there, and a claim needs a majority. Lists reach nodes at their own times (the
config skew), which `OwnedWriter`'s class configs model, each node taking the class at its own
step: a node takes it only while it holds no plain writer's batch of the stream, none on its
way (`adopt_clean`; `Node::owned_classes_clean` refuses the list, and a list that drops an
owned class), and a claim takes the majority by the class only once every node of the list
goes by it (`class_settled`; `Node::classed`: the node settled under the operator's list, so
the stream's nodes by each list before go by it too, and each node of the list last answered
going by that list or a newer one that owns the stream, kept while it is down). A node wiped and back on a config
without the class takes no plain write before it goes by the newest list its peers do
(`restart_looks`, Placement's rule), a node that starts empty among them: a node whose
config names peers asks them for their lists before its first acknowledgement, and with no
peer answering acknowledges nothing yet (`fresh` in `Node::open` only for a node with no
peers). `MC_owned_writer_class_wiped` (333,827 states) holds; the counterexample stays,
`MC_owned_writer_class_wiped_fresh` (`restart_looks` off for a node that starts empty, as the
code was) fails `ExclusiveMode`: such a node, wiped and back on a config without the class,
takes a plain write of the class before its first repair pass adopts the list, beside an owner
a majority claimed. The wait costs a new cluster one list round trip on its first appends
(about 0.2 ms on one host: p50 1.05 ms from the nodes up to the first acknowledgement at 2
copies, 0.87 ms without it). `MC_owned_writer_class` holds
(182,119 states); `_class_takes_writes` (`class_refuses` off,
418,067), `_class_over_a_batch` (`adopt_clean` off, 421,058) and `_class_by_promisers` (a
majority once the claim's promisers go by it, 33,059) fail `ExclusiveMode`. Each node of the
list counts, not the stream's alone: one the list moved the stream from, that refused it over a
plain batch, may be down when the claim's node settles. The node's look at what it holds runs with every stream's
plain-write gate held, through the list going live (`LocalNode::hold_plain_writes`), so a
batch on its way is waited for and seen. A list names an owned class `true` or not at all. A
change of a stream's class while it holds data is so refused, not made: the stream is deleted
first (a new generation), or the class names streams yet to be made. A config's own list
(version 0) refuses plain writes of its owned classes but takes no claim by them, as a node
restarted with another config could drop one; an operator's list persists and is never
dropped. Found by the review of the class: a `false` value, a batch on its way, a claim before
the node settled, and a peer kept at the newest list ever heard (each now a test of
`node::tests::model_owned_class`). Found by its second review, each with a test that failed
first: a config's list (version 0) naming the class let the operator's list owning it skip the
look (a version-0 list's classes now count as none at adoption); a peer that last answered a
newer list counted as going by the class whether that list owned the stream or not (now only
if it does); the look listed what `Store::frontiers` could read and left out a log with no
batch durable yet, and repair's plain batches took no gate, so one could land between the look
and the list (now `Store::held_logs`, whose error refuses the list, and repair waits on the
gate in read mode, never refused); a node on its own (leader0-node-single) took a plain writer
of its config's owned class (it now goes by its config, its only list); and a claim adopted
from floor 0, though its promises named a higher floor, and checked the claim at its promises
only, so a delete that landed before its syncs left a majority claim standing on a deleted
generation's log (it now adopts above the highest floor named and checks the claim again at
the floor the log is adopted at, as `OwnedWriter` evaluates a claim's need at `Own`). Versioning: a list naming an owned class is of scheme 2
(`PLACEMENT_SCHEME_OWNED`), which a node of the release before refuses, so no node takes a
plain write of an owned class while the cluster goes by it; a list of the release before
(scheme 1, no `owned`) reads with none and is the bytes it was
(`a_list_s_owned_classes_read_back_and_a_list_before_reads_with_none`). Tests:
`node::tests::model_owned_class` (a plain write refused, repair taken, the claim by the class
once settled; a list over a plain batch or one on its way, one that drops a class or names one
`false`, and a scheme-1 list naming one refused), `model_coordinator::engine::a_stream_of_an_owned_class_is_claimed_by_a_majority_with_a_node_down`,
and the scenarios "A stream of an owned class takes no plain writer, and is claimed by a
majority with a node down" (`features/owned.feature`) and "With its topics' class owned, a
topic is created and produced to while a node is down" (`features/kafka.feature`), each of
which failed first without the class ("a claim needs all 3 of its nodes' promises").

*A log of the current generation (rule `live_log`, found by the review of this change).* A
node that missed a stream's delete still hands over the deleted generation's owner's log. Taken
for a sign the recreated stream was claimed, it let a majority claim a stream a plain writer
had written on one node (`MC_owned_writer_k1_stale_log` fails `ExclusiveMode`, 434,758
states). Each promise now names the node's delete floor (`ControlResp::Copy`'s `floor`, 0 from
a node of the release before), and the claim counts only logs whose runs are all at or above
the highest floor named (`decide::owned_above`): its promises meet the delete's majority, so a
node of them knows the floor before any adoption is sent. `MC_owned_writer_k1_recreate` (a
delete with a node that missed it, the old generation's claims at epochs 1 and 2 and the
floor at 3) holds at 505,585 states;
`owned::coordinator::model_coordinator::engine::an_owner_s_log_from_before_a_delete_does_not_let_a_majority_claim`
failed first (`Claimed`). Not covered: a writer's batch of the recreated stream acknowledged
before the delete reached a majority (no promise then names the floor).

*Availability cost.* A stream of no owned class needs every node of the stream up for its first
claim (and the first after a delete); with one down it fails and says why (`decide::unclaimed`: "no owner has held
the stream: a claim needs all 3 of its nodes' promises"). A refused promise stores nothing and
raises no fence (`decide::written`), so a failed claim does not shut the writer out of its own
stream at the node that refused.

Model results (each `pr`, pinned in `owned_writer::tests`): `MC_owned_writer_k1` (30,411
states), `_k2` (61,841) and `_k3` (59,640) hold with the shortcut on; `_k1_short` and
`_k2_short` (a claim at `n - k`, the "one too few" switch `claim_short`) fail `ExclusiveMode`,
as `MC_owned_writer_minority` (the same claim at a majority, rule off) fails
`WriterStreamUnclaimed`; the rule without one of the refusal rules fails
(`_k1_claimed`, `_k1_look_first`, `_k1_by_fence`). Every earlier config keeps its verdict and
state count.

At the code: `decide::written` and `decide::claim_need`/`claimed` (property test against a
reference written from the rule), the replica engine's `Event::Promise { written }` (the host
looks at `Store::ends` under `plain_fence_gate`, and raises the RAM fence only when the node
holds no writer's log), the coordinator's takeover (`Coordinator::promised`). The replica and
coordinator differentials (`model_replica`, `model_coordinator`) run their references through
the same steps, with written streams in their schedules;
`node::props_edition::a_claim_of_a_stream_a_writer_wrote_is_refused_and_the_writer_writes_on`
failed first (`left: "None"`, `right: "Some(Written)"`).

### 4.2 Reverse rule: a promised owner refuses an incompatible plain write

A node that has granted ownership must refuse an incompatible plain writer write: a
client's batch or a peer's replication of one. Repair is not admission and is never refused
by a promise: it copies a batch its source already holds (so the stream already has it) and
no acknowledgement counts it (`AdmitRepair`/`Repaired` set `stored` but not `admitted`). A
fenced node that refused repair would keep an acknowledged batch it missed one copy short
for good (`model_owned_gate::a_fenced_node_repairs_a_plain_batch_but_refuses_a_new_one`,
failed first). Without the rule a claim can own on {A,B} and a plain
writer can still store/acknowledge on nodes that promised ownership:
`MC_owned_writer_owner_write` (`owner_refuses_write` off) violates `ExclusiveMode`.

**Operations already past admission.** Admission alone is insufficient. A write admitted
at A and B before any promise can be delivered after a claim has recorded promises on both
and owns; only commit-time revalidation (or durable serialization) drops it.
`MC_owned_writer_admitted_before_promise` (`commit_check` off) violates `ExclusiveMode`.
The host must serialize admission with promises or validate atomically at commit.
At the code this is `LocalNode::plain_gates` (striped per stream, keyed by `xxh3_64(stream)`),
`plain_write_gate` and `plain_fence_gate`, with `owned_fences` keyed by the same 64-bit hash
(`crates/node/src/node.rs`, `append.rs`, `ownership.rs`). A plain writer batch holds its stream's
read guard through local admission and durable storage (`store_local_gated`/`store_unexpired`);
a `Promise` or an `Own` that raises a stream's fence from not live holds its write guard, while
an `Own` at an existing live fence takes none and a plain batch on a live-fenced stream is
refused before the gate. So an admitted write finishes before the promise commits and a later
write sees the fence, without a node-wide lock or a second read guard on any path.
`node::props_edition::a_plain_write_is_refused_once_an_owner_has_promised_the_stream`
(failed first), `a_write_admitted_before_a_promise_finishes_before_the_promise_commits`
(failed first), `a_promised_owner_refuses_a_plain_write_after_a_restart`,
`plain_write_paths_take_the_gate_once_while_a_promise_waits`,
`a_promise_on_one_stream_does_not_hold_plain_writes_on_another` and the cluster-path
`owned::model_owner_copies::a_plain_write_is_refused_once_an_owner_has_promised_the_stream`
hold the two rules at the node, and `features/owned.feature` refuses a plain writer's batch
on a stream an owner took over; the mismatch is also a model rule switch
(`owner_refuses_write`, `commit_check`).

**Edges of the gate.** A fence equal to the delete floor is live: a promise at the floor's
own epoch is the new stream's owner, and a delete's floor is above every fence it saw
(`an_owner_promised_at_the_delete_floor_refuses_a_plain_write`, failed first). A
byte-identical retry of a batch the node already holds passes the gate and answers as a
duplicate, so a producer whose ack was lost is never told "nothing stored" for a stored
batch (`a_retry_of_an_acknowledged_plain_batch_is_a_duplicate_after_a_promise`, failed
first). The fence is raised in RAM before the promise's or `Own`'s durable step, under the
write gate: a request dropped while its commit runs on the blocking pool cannot leave the
durable fence above the in-RAM one (a refused promise leaves it where it was). Not tested
by a failing case: the window is a task cancellation between the commit and the next
statement, which no deterministic test reaches.

**Partial promise versus established owner.** A stored `promised` bit is support, not an
owner. `Own` requires a majority of granted promises; a refused promise leaves the fence
raised but contributes no promise support. The model checks `owns` only after the promise
majority, and `by_log` distinguishes no owner's log from a raised fence.

### 4.3 Copy changes

New nodes follow every peer's log before they settle (`Node::repair_pass`), so a writer
batch already stored on A or B is learned by new nodes C, D and E during the follow; no new
`settle_learns_writer` step is needed. The gaps on main are different:

- The fixed-list refusal rules from the draft writer model are not on main. With them off,
  a claim through C, D and E succeeds even when it has the writer-log evidence:
  `MC_owned_writer_copies_main` (`refuse_written` off) violates `ExclusiveMode`.
- A writer batch stored on A and B after C, D and E followed them is missed by the stale
  `followed` flag: current `followed` stays true when a peer's log grows.
  `MC_owned_writer_copies_stale_follow` (`fresh_follow` off) violates `ExclusiveMode`. A
  fresh follow after every peer goes by the new list (`fresh_follow`, now done in
  `Node::hand_off` after `peers_go_by`) sees it; `MC_owned_writer_copies` holds. Once every
  peer is followed, even a one-copy writer acknowledgement is learned
  (`MC_owned_writer_copies_minority` holds).

With the fence-set rule (§4.1) on the new list (`WriterCopies`, `k = 1`): on a raise every
old node is on the new list, so a claim of all of it meets the writer's node even on the
stale follow (`MC_owned_writer_copies_k1_stale` holds, 23,286 states;
`MC_owned_writer_copies_k1` 6,522; one too few, `_copies_k1_short`, fails `ExclusiveMode`).
On a shrink the writer's node may leave the list, which the rule alone does not reach: the
fresh follow carries its evidence (`MC_owned_writer_copies_shrink_k1` holds, 24,880 states;
`_copies_shrink_stale` fails `ExclusiveMode`). The fence-set rule is therefore sufficient on
a fixed list and on a raise, and on a shrink together with the fresh follow the code already
has (§5.1). Not modelled: a plain writer acknowledged on a node added after a claim (owner
first, then writer); its rules are the joint acknowledgement (`Node::joint`, a batch accepted
by a node not yet settled needs copies on each list since) and `pull_copies` before settling.

### 4.4 Retention, deletion and recreation

- **Retention:** `Store::ends` keeps the writer log's presence after retention takes its
  batches, so the node still refuses a claim (`MC_owned_writer_retention`, 894 states).
  Forgetting the end with the batch lets a claim majority take the stream
  (`MC_owned_writer_trim_no_end`, `trim_keeps_end` off; `WriterStreamUnclaimed`).
- **Deletion / recreation:** a majority delete closes the generation and clears its
  evidence; recreation starts a fresh generation (`MC_owned_writer_recreate`, 2,459
  states). Carrying the deleted generation's acknowledgement flags into the new one makes
  a valid new-generation owner conflict (`MC_owned_writer_recreate_carries_ack`,
  `new_generation` off; `WriterStreamUnclaimed`).

The immediate refusal fix for a fixed membership is independent of these broader policy
and protocol changes, but the models show it must be paired with the writer quorum policy
and cross-list evidence transfer before exclusion is claimed for all legal settings.

## 5. Membership and retirement (Q2)

### 5.1 Per-node list delay, raise and shrink

Models `OwnedSkew` (five nodes) allow each node to adopt the new list at its own time,
follow every peer's log under it (`Follow`), and settle only when its own `followed` is set,
every peer and old-list node goes by the new list (`peers_go_by`, all adopted in this
two-list model), and a new member has pulled copies from a majority of the old list
(`Pull`, in every config). The old owner acknowledges on a reachable subset meeting its old
majority and every list in the replies it hears; the new owner gathers promises and list
obligations from the nodes it reaches.

Current behavior still lets disjoint quorums survive even with those conditions, because a
node that followed every peer before a peer's log grew keeps `followed` true:

- **Raise (ABC -> ABCDE):** C, D and E follow every peer; the old owner acknowledges on A
  and B under the old list; A and B adopt the new list; C, D and E settle on the stale
  follow and clear `since`; a new claim on C, D and E owns without the old entry.
  `MC_owned_skew_raise_no_lists` (`retain_lists` and `fresh_follow` off) violates
  `NoLostAck`. This trace is confirmed as a real bug by the cluster test
  `model_owner_copies::a_settle_after_a_peer_s_log_grew_keeps_the_old_owner_s_acknowledged_entry`
  (failed first: `the new owner lost the acknowledged event (len 0)`).
- **Shrink (ABCDE -> ABC or AB):** the same stale follow leaves a new claim's majority
  without the old obligation; `MC_owned_skew_shrink_no_lists` violates `NoLostAck`, and
  `MC_owned_skew_shrink_two` shows two surviving copies.

Two independent rules close it:

- `retain_lists` keeps naming the old list in replies after settlement until safe
  retirement (`MC_owned_skew_raise_retained`, 70,649 states; the remaining configs also
  carry the rule where stated).
- `fresh_follow` invalidates a node's follow when a peer log grows and settles only after
  a fresh follow (`MC_owned_skew_raise` 46,973 states, `MC_owned_skew_shrink` 77,591 states,
  `MC_owned_skew_shrink_two` 1,771,420 states). `Node::hand_off` now runs that fresh follow
  once every peer goes by the version, after `peers_go_by` and before
  `record_handed_off` (`Node::follow_peers`), and pushes its follow errors to `errors` so a
  failed follow says why the node has not settled instead of dropping them; the cluster test
  above passes.
- **Reply lists and in-flight writes:** `Node::owned_control` computes `owner_lists` after the
  local durable step (`LocalNode::owned_control`), not before it. A batch the old owner sent
  before a peer adopted the new list but which became durable after adoption therefore names
  the new list in its reply; the old owner's `Owner::enough` then needs a majority of the new
  list as well (and steps down if it does not have one), closing the window. If the reply
  still names the old list, the batch was durable before adoption, and the fresh follow after
  `peers_go_by` sees it. Thus the code needs no in-flight write step beyond replying with the
  list current after persistence.

**Retirement condition (proof obligation):** an old list record can be forgotten only
once durable evidence shows every old quorum is fenced or covered by the new
configuration and transferred evidence. The model keeps the obligations rather than
proving an optimization for forgetting them; the transition system above records the
required evidence. A majority of every list *mentioned in replies* is sufficient only
under this obligation, because a reply path that omits a currently outstanding list makes
the intersection claim false.

### 5.2 A node that never saw an intermediate list

`OwnedChain` uses L0 = ABC, L1 = ABCDE, L2 = ABC. The old owner acknowledged on C,D,E
under L1. A and B go from L0 straight to L2, never seeing L1; the new owner on L2
receives promises from A and B. Even with `retain_lists` on, A and B cannot name L1 if
they never saw it: `MC_owned_chain_skips` (`carry_chain` off) violates `NoLostAck`.
Adoption of L2 must carry the intermediate list definition/obligation (`carry_chain`), so
A and B's replies include L1 and a claim needs a majority of L1 as well. `MC_owned_chain`
(81,977 states) holds with the chain carried. The model fixes `retain_lists` on and omits
`OwnedSkew`'s `fresh_follow`/settlement gating: if `fresh_follow` were modelled here, any
old L1 majority of C,D,E contains a node of L2 (ABC), and A/B's follow of L2 peers after
`peers_go_by` reads that node's log before they settle, so the code's fresh-follow rule
closes this trace without `carry_chain`. `carry_chain` remains the rule for an
implementation that retires or omits old-list obligations instead.

### 5.3 Handoff overlap and crash before settlement

- **Handoff overlap:** `HandOff` transfers a leaving node's entry to the new stream's
  nodes, and `Release` may overlap a takeover. With `handoff_first`, release waits for the
  hand-off (`MC_owned_skew_shrink_two` holds); without it, releasing all old holders loses
  an acknowledged entry (`MC_owned_skew_release_early` violates `AckKept`).
- **Crash before settlement:** `Pull` copies bytes durably before `Settle`; `Crash` after
  copying loses only transient pull progress, keeps durable bytes and old obligations, and
  settlement repeats. `MC_owned_skew_crash` (64,978 states) holds. A node that is new to
  the stream promises only after it settles (`gained_refuses`), so a crash before
  settlement cannot be turned into a successful claim.

## 6. Executable checks and bounds

All cases are in `crates/models` and run under `leader0-models pr` unless marked nightly.

| Model | Cases and bounds |
|---|---|
| `OwnedWriter` (`owned_writer.rs`) | 3 nodes, one writer batch, up to 2 claims; `MC_owned_writer` 23,082 states; retention config 894 states; recreation config 2,459 states; each rule-off config above fails its named invariant. |
| `OwnedWriter`, fence-set rule | `k` = 1, 2, 3 of 3 nodes, two claims, the owner's-log shortcut; `MC_owned_writer_k1` 30,411, `_k2` 61,841, `_k3` 59,640 states; `_k1_short`, `_k2_short`, `_k1_claimed`, `_k1_look_first`, `_k1_by_fence`, `_k1_fence_as_log` fail `ExclusiveMode` (§4.1); across a delete with a node that missed it, `MC_owned_writer_k1_recreate` 505,585 states, `_k1_stale_log` fails `ExclusiveMode`. |
| `OwnedWriter`, owned class | each node takes the class at its own step (the list's skew), two claims; `MC_owned_writer_class` 182,119 states; `_class_takes_writes` (`class_refuses` off) 418,067, `_class_over_a_batch` (`adopt_clean` off) 421,058 and `_class_by_promisers` (`class_settled` off: a majority once the claim's promisers go by it) 33,059 fail `ExclusiveMode`; a node wiped and back on a config without the class, `MC_owned_writer_class_wiped` 333,827 states holds, `_class_wiped_fresh` (an empty node taken as looked, `restart_looks` off for it) 406,235 fails `ExclusiveMode` (§4.1). |
| `WriterCopies` (`owned_writer.rs`) | 5 nodes, lists ABC → ABCDE (and ABCDE → ABC), one claim, per-node adoption and follow; `MC_owned_writer_copies` and `MC_owned_writer_copies_minority` 6,627 states; `MC_owned_writer_copies_stale_follow` and `MC_owned_writer_copies_main` fail `ExclusiveMode`; with the fence-set rule `_copies_k1` 6,522, `_copies_k1_stale` 23,286, `_copies_shrink_k1` 24,880 states, `_copies_k1_short` and `_copies_shrink_stale` fail `ExclusiveMode` (§4.3). |
| `OwnedSkew` (`owned_skew.rs`) | 5 nodes, per-node list delivery, follow, pull, settlement conditions, handoff and crash; `MC_owned_skew_raise` 46,973 states; `MC_owned_skew_raise_retained` 70,649 states; `MC_owned_skew_shrink` 77,591 states; `MC_owned_skew_shrink_two` 1,771,420 states; `MC_owned_skew_crash` 64,978 states; stale-follow and release-early configs fail `NoLostAck`/`AckKept`. |
| `OwnedChain` (`owned_skew.rs`) | 5 nodes, L0=L2=ABC and L1=ABCDE, 3 states per node for list progress; `MC_owned_chain` 81,977 states; `MC_owned_chain_skips` fails `NoLostAck`. |
| `OwnedCoordinator` (`owned_coordinator.rs`) | 3 nodes, a log of 2, 3 events, 3 claims (the client's and a rival's), 5 messages in flight; `MC_owned_coordinator` 2,613,083 states; `MC_owned_coordinator_late_poison`, `MC_owned_coordinator_stale_answer` and `MC_owned_coordinator_early_refusal` fail `OneLogPerEpoch`, `AckHeld` and `RefusedHeldNowhere` (§10.3). |

Preserved configs and existing tests:

- `MC_owned_resume`, `MC_owned_split_unheld_rank`, `MC_owned_told_one_refusal`,
  `MC_owned_copies_fixed_need`, `MC_owned_copies_sync_alone` and
  `MC_owned_lists_ungated` remain present and unchanged in `crates/models/src/owned.rs`;
  their existing `owned` count and tests are preserved.
- The draft writer model's configs `MC_owned_writer`, `MC_owned_writer_claimed`,
  `MC_owned_writer_look_first` and `MC_owned_writer_by_fence` are preserved with their
  original counterexample invariants; the extended writer model absorbs the draft model,
  so the draft code pull keeps only its code fix.

## 7. Not verified and deliberate omissions

- No unbounded proof, TLAPS proof or TLA+ specification is included in stage 0; the
  models are bounded explicit-state checks. The TLA+ step remains optional/later as
  stated in the staged plan.
- The models abstract physical storage, wire framing and real scheduling. Host
  obligations in §2 are assumptions to be tested at adapters; the existing owned model
  tests (`owned::model_owned`, `owner_rpc`, acceptance tests) remain the connection to the
  implementation for previously built behavior.
- `OwnedWriter` models one batch, one writer, up to two claims and a simplified
  generation reset; multiple writers/batches and full physical log/checkpoint payloads are
  not modelled. `WriterCopies` models one claim, a single raise and its settlement pull;
  other list sequences are covered by `OwnedSkew`/`OwnedChain`.
- `OwnedSkew` abstracts the old owner's prior takeover obligations and treats the old
  owner's acknowledgement as a reachable subset; it does not model full old-owner log
  content or retention of entries. `OwnedChain` abstracts the old owner as already
  acknowledged under L1 and does not model copying from L0; its purpose is the reply
  omission obligation for an intermediate list.
- Production changes in this stage are the confirmed settlement race (`follow_peers` in
  `hand_off` before `record_handed_off`, with the cluster test above) and the reverse
  plain-write refusal plus serialization gate (`plain_gates`, `owned_fences`,
  `plain_write_gate`, `plain_fence_gate`; node and cluster tests above). The fence-set
  rule and the fixed-list refusal rules (`refuse_written`, `look_after`, `by_log`) are built
  since (§4.1). `retain_lists`
  and `carry_chain` are not separate gaps in the code: `MC_owned_skew_raise` (and the shrink
  configs) hold with `retain_lists` off once `fresh_follow` is on, and `OwnedChain` is a
  model under `retain_lists` on with `fresh_follow` and settlement gating omitted; with the
  code's fresh follow before `record_handed_off`, the old list's replies need not be kept
  after settlement and no intermediate list definition needs to be carried in adoption.
- The reverse plain-write gate uses the live owned fence and delete floor. The fixed-list
  refusal keeps its distinction from a granted promise by raising no fence at all: the model's
  `Record` raises the fence before `Look` refuses, and the code instead looks first under the
  plain-write gate (no plain batch is admitted between the look and the record, so the look
  sees what the model's later look sees) and stores nothing when it refuses. A fence the
  refusal does not raise lets an older claim record at that node; it is refused there all the
  same, by the writer's log.
- Readers of a stream read every writer log by cursor (`Store::read_logs_timed`,
  `Store::read_kept`, with owner logs capped by `LocalNode::owner_ends` rather than other
  logs filtered out), so a plain writer's batch stored after an owner promise would appear
  in the owned stream's history. The reverse-rule refusal is therefore also a live read-path
  fix, not only an exclusion invariant; the failed-first node and cluster tests cover it.
- Liveness, availability through permanent partitions/retained old nodes and performance
  are not established by these safety models.

## 8. Stage 1 decision boundary

Stage 1 extracts the ballot, prefix and quorum decisions behind the existing callers of
`crates/node/src/owned.rs` (`Copy`), `crates/node/src/owner.rs` (`Owner`) and
`crates/node/src/node/ownership.rs` (the adapter that feeds them) into
`crates/node/src/owned/decide.rs`. The functions there take values and slices only: no I/O,
no async, no locks, no clocks and no tasks. Callers keep the durability, network, scheduling
and retention operations in the same order and still release answers only after persistence.
Cluster-level list mask construction (`Node::owner_lists` / `own` masks) and hand-off
settlement remain host state for stage 3; `owner::enough` consumes those masks unchanged.

Model action and rule names in the right-hand column refer to `crates/models/src/owned.rs`
(`OwnedStreams`, `OwnedCopies`, `OwnedLists`), `owned_skew.rs` (`OwnedSkew`, `OwnedChain`),
`owned_writer.rs` (`OwnedWriter`, `WriterCopies`) and `owner_rpc.rs` (`OwnerRpc`).

### 8.1 Replica (`owned.rs`)

| Decision point | Pure function in `owned::decide` | Model action / rule |
|---|---|---|
| Whether a previous mark, checkpoint and gone point carry onto a new log | `carry` | `Adopt`, `Trim`, `HandOff`; `reads_committed`, `ckpt_held`, `gone_durable` |
| Epoch a copy ranks by (its last run's owner) | `rank` | `Promise`, `Read`; `stamp_epoch` |
| Runs a look or promise hands over (only runs starting at or below held) | `runs_held` | `Promise`, `Read`; `rank_held` |
| Owner epoch holding a sequence number | `epoch_at` | `Adopt`, `Fetch`, `Read` |
| Contiguous held prefix from observed batches | `held` | `Promise`, `Read`, `Trim`; `rank_held` and retention's held frontier |
| Contiguous held or trimmed prefix | `trimmed_to` | `Trim`, `CatchUp`; retention |
| Last sequence number a reader may see for an owner log | `visible_end` | `Read`, `Append`; `reads_committed` |
| Whether runs are a well-formed log | `is_log` | `Adopt`; malformed log refusal |
| Whether a log names a deleted owner | `names_deleted` | `Promise`, `Adopt`; `delete_refuses` |
| Copy handed over by a promise (blank if it names a deleted log) | `live` | `Promise`; `delete_refuses` |
| Fence and delete comparisons, fence raise and handed copy of a promise | `promise` | `Promise`, `Record`, `Look`; `fence`, `delete_refuses` |
| Log adoption: malformed, delete and fence checks, no-op on the same log, carried marks, fence raise | `accept`, `Accepted` | `Adopt`; `fence`, `delete_refuses`, `truncate_losers`, `reads_committed`, `ckpt_held`, `gone_durable` |
| Gone-point bound validation and growth | `go` | `CatchUp` (`skip_trimmed`), `gone_durable` |
| Whether a checkpoint is still held past the gone point | `checkpoint_still` | `Adopt`, `Append`; `ckpt_held` |
| Whether a told checkpoint needs the node's retention look | `keep_candidate` | `Append`, `Adopt`; `ckpt_acked`, `ckpt_held` |
| Mark and checkpoint merge (carry only below the mark and while held) | `mark` | `Append`, `Adopt`, `Promise`; `ckpt_acked`, `ckpt_held`, `reads_committed` |
| Copy kept on release (fence alone) | `forgotten` | `Release`; `release_forgets` |
| Whether an accept/mark/go request must be stored | `accept_writes`, `checkpoint_kept` | `Adopt`, `Append`, `CatchUp`; `ckpt_held`, `gone_durable` |

### 8.2 Coordinator (`owner.rs`)

| Decision point | Pure function in `owned::decide` | Model action / rule |
|---|---|---|
| Winning copy from promised copies: newest run held, then furthest held | `best` | `Promise`, `Own`; `stamp_epoch`, `rank_held` (`MC_owned_last_entry_rank`, `MC_owned_split_unheld_rank`) |
| Checkpoint a takeover takes from a copy (below length, same owner run) | `handed` | `Promise`; `ckpt_on_log` (`MC_owned_checkpoint_deleted_handed`) |
| Catch-up source in round `r` among nodes holding the log | `source` | `tell` catch-up; `catch_up_idle` |
| Whether returned runs start at zero | `from_zero` | `Promise`; malformed copy refusal |
| Owner log cut at the adopted prefix plus the new epoch | `runs` | `Own`, `Adopt`; `truncate_losers` |
| Run containing a sequence number and its end | `run_of` | `Append`, `Adopt`, `Read`, `Fill` |
| Fetch bound bounded by the owner's acknowledged length | `fetch_bound` | `Read`, `Fill`, `CatchUp`; `skip_trimmed` |
| Worst node refusal (deleted over fenced over malformed) | `refused` | `Refuse`, `Serve`; `delete_refuses`, `fence` |
| Append refusal versus unknown outcome (all refused/unsent means refused) | `not_taken` | `Append`, `Refuse`; `refuse_unheld`, `unknown_not_refused` |
| Quorum count: `need` nodes and a majority of every list named in replies | `enough` | `Own`, `Append`, `Read`, `OldAck`; `majority_tail`, `joint`, `OwnedSkew`/`OwnedChain` list majorities |
| Takeover failure: too few promises is refusal, short of a list majority is changed-list unknown | `not_promised` | `Promise`, `Own`; `majority_tail`, `joint` |
| Whether a named list includes a node the owner cannot ask | `with_unknown` | `Promise`, `Own`, `Append`; `joint`, reply list obligations |
| Classification of a promise reply (malformed runs, copy, refusal, silence) | `promise_answer` | `Promise`; malformed refusal, `delete_refuses`, `fence` |
| Copies eligible to adopt after a delete floor | `adoptable` | `Own` floor loop; `delete_refuses` |
| Copy, log, length and handed checkpoint a takeover adopts | `adopt` | `Own`; `delete_refuses`, `rank_held`, `stamp_epoch`, `ckpt_on_log`, `majority_tail` |
| Current-owner check: no fence or delete above the epoch | `current` | `Read`, `Own`; `fence`, `delete_refuses` |
| Majority's newest fence and delete floor | `newer_of_answers` | `Read`; `fence`, `delete_refuses`, `no_resume` |
| Answer to a request for an owner this node does not hold | `missing_owner`, `MissingOwner` | `Serve`; `no_resume`, `epoch_key`, `fence`, `delete_refuses` |
| Whether an append answer reaches the batch's end | `took` | `Append`, `Adopt`; acknowledgement at a majority |
| Whether an append answer fences the owner (step down) | `fenced` | `Append`, `Refuse`; `fence` |
| Whether an append must try to catch lagging nodes up first | `append_needs_catch_up` | `Append`; `catch_up_idle` |
| Behind-node catch-up source for an append | `source_index` | `Append` catch-up; `catch_up_idle` |
| First batch a catch-up source holds, or its run end | `sync_first` | `CatchUp`; `skip_trimmed` |
| Gone point a catch-up tells a node | `sync_gone` | `CatchUp`, `Adopt`; `skip_trimmed`, `gone_durable` |
| Whether a catch-up tells gone instead of batches | `sync_takes_gone` | `CatchUp`; `skip_trimmed` |
| Whether a request's expected sequence matches the owner's length | `expect_matches` | `Serve`, `Append`; `expect_seq` |
| Whether a batch is of the owner's log at its next sequence | `owner_batch_matches` | `Serve`, `Append`; `expect_seq`, `identity_conflict` |

### 8.3 Node adapter (`node/ownership.rs`)

| Decision point | Pure function in `owned::decide` | Model action / rule |
|---|---|---|
| Reply runs: whole log for an owner's request, held runs for a look | `reply_log` | `Promise`, `Read`, `Own`; `rank_held` |
| Newer acknowledged mark from RAM when it is of the same log, else the copy's | `acked_of` | `Promise`, `Read`; `reads_committed` |
| Carry a mark to a new log and whether it grew | `carried_mark` | `Adopt`, `Append`; `reads_committed` |
| Hand-off copy epoch, start and gone point (bounded by inherited start/acknowledged mark) | `handoff` | `HandOff`; `handoff_copy`, `handoff_gone` |
| Owner-log ranges to mark gone below a catch-up's gone point | `gone_ranges` | `CatchUp`, `Adopt`; `skip_trimmed`, `gone_durable` |
| Whether a stored batch belongs to the copy's current log and run | `batch_fits` | `Adopt`, `Own` batch; `identity_conflict`, `gone_durable` |
| Whether a gone point in an `Own` request is applied (only with no batch) | `told_gone` | `CatchUp`, `Adopt`; `skip_trimmed`, `gone_durable` |
| Whether a copy still holds a checkpoint past the requested gone point | `checkpoint_still` | `Append`, `Adopt`; `ckpt_held` |
| Whether a copy names a deleted owner log and therefore holds nothing | `names_deleted` | `Promise`, `Read`; `delete_refuses` |
| Quorum of the reads, appends and takeover decisions after adapter observations | `enough`, `best`, `adopt`, `missing_owner` | as §8.2 |

The stage 1 equivalence checks live in `owned::decide::model_decide`: randomized replication,
takeover, append, list-mask and adapter event traces run through both the extracted functions
and an independent copy of the previous inline logic (no shared quorum or ranking helper),
and assert equal decisions after every step. The existing protocol model cases remain the
executable check of the rules themselves (§6).

## 9. Stage 2 replica state machine

Stage 2 moves the replica side of one owned stream behind a deterministic state machine in
`crates/node/src/owned/replica.rs` (`Replica::step(Event) -> Vec<Action>`). The engine decides
from a `Copy` and supplied observations, calling only `owned::decide`; it reads no clock,
starts no task, takes no lock and does no I/O. `crates/node/src/node/ownership.rs`
(`LocalNode::owned_control`, `LocalNode::released`, `execute_replica`) and
`crates/node/src/owned.rs` (`Copies::drive`; its test-facing `promise`, `accept` and
`forget` wrappers drive the same engine) are its host adapter. No wire or durable format changes.

### 9.1 Engine boundary

The host recovers a stream's durable `Copy` from `streams.redb` and creates a `Replica` for the
node boot (`Copies::incarnation`, the store's boot incarnation). Each request carries a
correlation `Id { incarnation, seq }`; the host gives the engine storage observations and
persistence outcomes, and executes the returned actions in order.

**Events**

| Event | Meaning | Source in the host |
|---|---|---|
| `Promise { id, epoch }` | a claim asks the node for its copy and a promise at `epoch` | `Control::Promise`; `LocalNode::owned_control` |
| `Own { id, epoch, log, batch, gone, acked, ckpt }` | an owner offers its runs and an optional batch | `Control::Own`; `LocalNode::owned_control` |
| `Owned { id }` | a peer's look or operator's read of the copy, no promise | `Control::Owned`; `LocalNode::owned_control` |
| `Release { id }` | the stream is given up: the copy keeps its fence alone | `LocalNode::released` |
| `Floor { id, floor }` | the stream's delete floor read from the store | `Store::floor` |
| `Pin { id, kept }` | whether the store holds the told checkpoint and pinned retention from it | `Store::pin` |
| `Held { id, held, acked }` | the copy's held prefix and the node's RAM acknowledged mark | `LocalNode::held_copy`, `LocalNode::acked_of` |
| `Stored { id, refused, copy }` | the batch store's outcome (`None`: stored; `Some`: refused), returning the copy so the reply carries no second allocation | `LocalNode::own_batch` |
| `Persisted { id }` | the record was written and `Db::durable`d | `Copies::drive` after `Db::durable` |
| `PersistFailed { id }` | the write or fsync failed | `Copies::drive` on a redb error |

A completion whose id does not equal the pending request's id, including one whose
`incarnation` is another node boot, is ignored: it releases no reply. After `PersistFailed` the
engine emits `FenceNode` and ignores all later events.

**Actions**

| Action | Meaning | Host execution |
|---|---|---|
| `Persist { id, record }` | write the staged `Copy` and make it durable before answering | `Copies::drive`: one redb transaction, `Db::durable`, then `Event::Persisted` or `PersistFailed` |
| `Reply { id, answer }` | release the `ControlResp::Copy` fields or `Released`, only after the required persistence (or no persistence needed) | `execute_replica` builds `ControlResp::Copy` (the cluster node adds `lists` after the durable step as before) |
| `Observe(Floor)` | read the delete floor | `Store::floor` before the gate |
| `Observe(Pin { k, log })` | the told checkpoint's held/pin look | `pin(&store, stream, log, k)` under the copies write lock, in the same look as the write |
| `Observe(Held { id })` | read the reply copy's held prefix and RAM mark (`Replica::awaiting_copy`) | `held_copy` and `acked_of` after the durable step and batch/gone actions |
| `Keep(ckpt)` | set `Store::keep` to the stored or dropped checkpoint | under the copies write lock, in write order |
| `Acked { id }` | update the RAM acknowledged mark of the request's staged copy (`awaiting_copy`) and wake feeds if it grew | `LocalNode::acked` before `GoneBelow` |
| `GoneBelow { id, gone }` | apply a catch-up's gone point to each owner log of the request's staged copy | `LocalNode::gone_below` |
| `StoreBatch { id, copy, batch }` | store an owner's batch on this node | `LocalNode::own_batch`; its refusal becomes `Event::Stored`, a fatal store error returns the request's error |
| `FenceNode` | storage failed: fence the node, never retry and acknowledge | `Db::fence_now` and `Copies::fence_node` |

### 9.2 Host obligations kept from stages 0–1

- **Request and write order.** `plain_fence_gate` serializes a first promise or `Own` against
  admitted plain writer batches; `note_owned_fence` raises the RAM owned fence before the
  durable step and leaves it raised if the request future is dropped while its blocking write
  runs. The gate is dropped before the post-durable actions. `Copies::writes` holds the copies
  lock across the engine's decision look, `pin` and the record's insert into the open group's
  transaction, and again from the group's `Db::durable` through `Keep`; between them it lets
  other streams' requests into the same group (`Copies::drive`, `Group`). A stream's next
  request waits until its write is durable and carried on past its `Keep` (`Group::busy`), so
  for one stream the order is the one a lock held throughout gave.
- **Group commit across streams.** Requests of several streams that wait together share one
  redb transaction and one `Db::durable` (one fsync): a group commits once no request is on its
  way into it, after `GROUP_WAIT` (2 ms), or at `GROUP_MAX` (256) streams. No request of a
  group is answered before its commit; a failed commit fails every request of the group, and
  every later one, and fences the node (crates/models/src/owned_group.rs, `OwnedGroup`).
- **Inline no-write path.** An `Own` probes with `Copies::drive(wait = false)` under
  `try_lock`: if the engine needs no write, its actions run inline with no blocking-pool hop;
  a write carries the probe engine to the blocking pool, which rebuilds the request with
  `Replica::restart` over the copy read under the write lock (so the checkpoint pin and the
  decision are in the same look as the write) and persists.
- **Same look for pin, kept in write order.** The checkpoint pin is taken in the same locked
  look as the record decision and write; `Keep` is executed under the write lock after the
  durable write (or the no-write look), in the order the writes happen.
- **Persistence before reply.** `Persist` is written to `streams.redb` and passed through
  `Db::durable` before `Persisted` advances the engine to `Reply`. The engine answers a
  no-write request with the staged copy (including a mark that grew without a write when
  `write_mark` is false), identical to the answer the persisting path gives.
- **Failures fence the node.** Any redb error of the persist write's table open, insert or
  `Db::durable` fsync returns the error and calls `Db::fence_now` (`PersistFailed` produces
  `FenceNode`); the request is never retried and then acknowledged. Read errors before a
  write, and a non-storage error beginning the transaction before the persist step, return
  the error as before (no acknowledgement is given).
- **Delayed and cancelled work.** A dropped future releases no reply; a completion from
  another incarnation, or with another id, releases no reply; the engine's `Replica::restart`
  keeps a probe's request inputs across a changed copy.

### 9.3 Model, differential check and crash tests

`crates/models/src/owned_replica.rs` (`OwnedReplica`) models one replica and its host through
`Receive`, `Decide`, `PersistStart`, `PersistDone`, `PersistFail`, `Reply`, `Crash`, `Recover`,
`StaleCompletion` and `Cancel` (the engine action names in the host's table above). It checks:

- `ReplyAfterPersist`: no reply before its required persistence completes.
- `RecoveredFence`: after recovery the effective fence is never below any fence a reply
  stated, and an older append is refused after promise, crash and recovery.
- `OlderAppendRefused`: an `Own` below a replied promise epoch is refused after recovery.
- `StaleNoReply`: a completion of an earlier incarnation releases no reply.
- `FailedFences`: a failed persistence fences the node (no further requests or answers).
- `CancelledFence`: a cancelled request leaves the fence raised in RAM before the durable step.
- `CancelledNoReply`: a cancelled request releases no reply.
- `NoWriteAnswer`: an answer that stores nothing is identical to the persisting path's answer.

Each rule is a switch, and each off configuration fails its named invariant:
`MC_owned_replica` holds with every rule on (25,192 states); `MC_owned_replica_reply_first`
(`ReplyAfterPersist`), `MC_owned_replica_forgot_fence` (`RecoveredFence`),
`MC_owned_replica_old_append` (`OlderAppendRefused`),
`MC_owned_replica_stale_completion` (`StaleNoReply`),
`MC_owned_replica_failed_answers` (`FailedFences`),
`MC_owned_replica_late_fence` (`CancelledFence`),
`MC_owned_replica_cancelled_reply` (`CancelledNoReply`) and
`MC_owned_replica_no_write_stale` (`NoWriteAnswer`) each violate it. All run in `leader0-models
pr` in under a second, and a model test pins each config's verdict and state count (25,192
with every rule on; 90, 557, 2,617, 1,605, 178, 44, 94 and 1,201 for the rule-off configs).

At the code, `owned::replica::model_replica` differentially runs random traces through the new
engine/adapter action sequence and an independent reference of the previous inline path (its
own old `Copy` decisions, sharing no helper with the engine), injecting crash and cancellation
at every boundary and comparing replies, stored `Copy`, RAM fence, committed mark, keep/pin
effects and gone ranges after every step. `owned::replica::model_crash` opens the real `Copies`
database and crashes/reopens at each boundary: after receive, after decision before write,
after `Db::durable` before reply, after a reply, a delayed completion after restart, a
failed durable write fencing the node, and a resumed probe re-pinning under the write lock
(`a_resumed_probe_pins_again_in_the_write_look`). `node::model_owned_crash` reopens a node's `streams.redb`
and checks its fence and stale completion. The existing acceptance scenario "The node running a
takeover is killed while it brings a node up: the next claim holds every event, and fences the
first" (`features/owned.feature`) exercises a node killed mid-claim over the wire.

Not verified by `OwnedReplica`: the model abstracts the batch store outcome (`StoreBatch`'s
`own_batch` validation and physical log bytes are exercised by the existing node/cluster
tests), retention trimming interleavings (`Store::pin`/`Store::keep` are host obligations in
§2 and the existing retention tests), unbounded proofs, and network liveness. The host adapter
and engine keep the existing durable effects and RAM-effect order; the wall-clock perf gate's
owned scenario measures a healthy append through an owner and a cold takeover.

## 10. Stage 3 coordinator state machine

Stage 3 moves the coordinator of one owned stream (the owner a node runs for its clients,
`crates/node/src/owner.rs`) behind a deterministic state machine in
`crates/node/src/owned/coordinator.rs` (`Coordinator::step(Event) -> Vec<Action>`). The engine
decides from values (the owner's runs, length, each node's held prefix, the lists heard, the
poisoned flag, the acknowledged mark and checkpoint) and the answers it is fed, calling only
`owned::decide`; it reads no clock, starts no task, takes no lock and does no I/O.
`crates/node/src/owner.rs` is its host: `drive` performs the actions against the `Mesh`,
`start_tells` starts the background tells, `Owner` keeps a coordinator and its count of tells,
and `Owners` keeps the owners by claim. No wire or durable format changes; the healthy append
is still one round of `Control::Own` with its batch (a tell after it, in the background, as
before); no per-stream task, timer, heartbeat or resident coordinator is added: a tell runs only
while it brings nodes up, as before.

Cluster-level list masks (`Node::owner_lists`, the `lists` an answer names) and hand-off
settlement (`crates/cluster/src/node.rs`) stay host state: the engine consumes the lists the
answers carry, as `decide::enough` did, and needs nothing more to express a decision.

### 10.1 Engine boundary

Each operation starts with a call of the coordinator (below) that returns its first actions;
the host executes them in order and feeds every answer back. Each send carries a correlation
id `Call { epoch, op, slot }`: the owner's epoch, the operation (counted per coordinator; a new
operation drops the one in flight) and the send's place in it. An answer whose `Call` is not
one the operation in flight waits for (another owner's, a dropped operation's, a send already
answered) returns no action and changes nothing.

**Operations**

| Call | What it does (same per-node request order as the owner before) | Outcome |
|---|---|---|
| `Coordinator::takeover(stream, epoch, ids)` | `Control::Nodes` to each node in turn until one answers; a `Control::Promise` round; then each node `sync`ed in turn from the best copy, again above a delete floor a sync refused by | `Done::Claimed` (and a tell), or `Failed` |
| `append(batch, ckpt)` | poisons the owner, a `Control::Own` round with the batch; then each node behind `sync`ed from the first that holds it, if not enough took it | `Stored(seq)` (and a tell), or `Failed` (refused or unknown) |
| `tell()` (of a copy the host numbered with `set_tell`) | rounds of `sync` of each node left, from each holder in turn, waits doubling from 50 ms to 1 s between rounds, at most `TELL_TRIES` | `Ended` |
| `telling()` | a `Control::Own` round to each node, bounded by `TOLD_WAIT` (a coordinator of its own: it holds nothing of the owner) | `Ended` |
| `current()` | each node's `Control::Owned`, then its `Control::Floor` once it answered | `Current(bool)` or `Failed` |
| `read(from, max)`, `read_checkpoint()`, `last_handoff()` | `Control::FetchLog`s of the run that holds each number, cut at what one wire batch carries | `Events`, `Checkpoint`, `Handoff`, or `Failed` |
| `Coordinator::lookup(stream, ids)` | each node's `Control::Owned` then `Control::Floor` | `Newer(Option<(fence, floor)>)`, of a majority |
| `admit(expect, batch)`, `missing(epoch, newer)` | (no sends) an append refused before it is sent; the refusal of a request whose owner this node does not hold | a refusal, or none |

**Events**

| Event | Meaning | Source in the host |
|---|---|---|
| `Answered { call, reply }` | a node's answer: `Reply::Resp` (a `ControlResp`, or the call's error, `NotSent` among them) or `Reply::Batches` | `Mesh::exec` (`Mesh::control`, `Mesh::call` and `batches`), in `drive` as each completes |
| `Superseded { op, yes }` | whether this tell's copy is superseded (a newer tell started, or the owner was dropped) | `drive`: the owner's count of tells against the copy's number |
| `Woke { op }` | a tell's wait between rounds passed | `drive`'s sleep |
| `TimedOut { op }` | a telling's bound passed | `drive`'s deadline |

**Actions**

| Action | Meaning | Host execution |
|---|---|---|
| `Send { call, node, req }` | send `req` to node `node` (`Request::Control` or `Request::Fetch`) | `drive` pushes the call's future; each pass polls every send in flight (as the old joins did, so a send answered at once holds no other back) and feeds what it finds ready in the order made |
| `Superseded { op }` | ask whether this tell is superseded (only a tell's copy asks, before each node's catch-up and each batch) | `drive` compares the count |
| `Sleep { op, wait }` | wait, then feed `Woke` | `tokio::time::sleep` in `drive` |
| `Deadline { op, wait }` | feed `TimedOut` unless the operation ended | `tokio::time::sleep` in `drive` |
| `Tell` | start a background tell from a copy of the coordinator as it is now | `drive` takes the copy (`tell_copy`; the action carries none, so actions stay small); `start_tells`: numbered by the owner's count, counted in `Owners::catch_ups` until it ends, spawned |
| `Done(outcome)` | the operation's outcome; nothing more is sent for it | `drive` returns it; `Done`'s accessors (`stored`, `claimed`, ...) give it or its error |

### 10.2 Host obligations

- **A round is decided once all of it answered.** The engine waits for every answer of a
  `Promise` or `Own` round before it decides (model rule `join_round`), as the joined futures
  did; the host feeds answers as they come, in any order.
- **Poisoned as the sends go.** An append marks the owner poisoned before its round is
  returned (model rule `poison_first`): a request future dropped mid-append (its client gone)
  leaves the owner held and poisoned, so it takes no other append, which `serve` answers as an
  outcome not known and the client claims again. A failed append's owner is forgotten
  (`Owners::failed`).
- **Answers by their call.** The host feeds a coordinator only the answers of its own sends; the
  engine still takes an answer only for the operation and send of its `Call` (model rule
  `match_call`), so one dropped mid-flight, doubled, or of another owner changes nothing.
- **A telling holds nothing of the owner.** `Owner::telling` is a coordinator of its own; after
  an append `serve` lets go of the owner's lock before it waits on it. `Current { told: true }`
  waits on it holding the lock (up to `TOLD_WAIT`), as the owner before the engine did. Its bound
  drops the sends still in flight.
- **Looks take the owner shared.** `Owner::current`, `read`, `read_checkpoint` and
  `last_handoff` run on a copy of the coordinator (`Coordinator::scratch`) and take `&self`, as
  before; only a takeover, an append and a tell change the owner.
- **Every send in flight is polled each pass.** `drive`'s in-flight set polls each send once a
  pass, as the old joins did, so an answer ready at once (this node's own) holds no other send
  back; it holds only the sends unanswered (a catch-up of N batches holds one).
- **Tells stop when superseded.** A tell's copy asks before each catch-up and each batch;
  the owner's drop counts as a newer tell (`Owner`'s `Drop`).
- **Ack only after a majority.** `Stored` is returned only once a majority of the stream's
  nodes, and of each list their answers named, hold the log through the batch, with no node
  fenced (`decide::enough`, `decide::fenced`), as before.

### 10.3 Model, differential check and tests

`crates/models/src/owned_coordinator.rs` (`OwnedCoordinator`) checks three rules of the
coordinator's appends, not the engine and host whole: the takeover is one step, and sync and
catch-up, reads, `current`, the lookup, tells and tellings, and the host's routing (`drive`,
`start_tells`) are not modelled; the differential below and the owned protocol's models
(`OwnedStreams` for the takeover and catch-up) are their checks. It models three nodes: `Claim(M)` and a rival's `Rival(M)` (the takeover in one step: the
promises, the best copy of a majority, its sync), `Send` (an append's round), `Deliver(m)` (a
node takes the request: fenced, short of the batch, or written over the prefix that agrees with
the owner's runs), `Answer(m)`, `Lose(m)` (a request or answer lost; a request may still land),
`Decide` and `Cancel` (the request's future dropped). It checks:

- `OneLogPerEpoch`: no two nodes hold different entries at one number of one owner's epoch.
- `AckHeld`: an acknowledged entry is held at its number by a majority.
- `RefusedHeldNowhere`: an entry told refused is held by no node.

`MC_owned_coordinator` holds with every rule on (2,613,083 states, about 10 s in `pr`); each
rule-off config fails its named invariant: `MC_owned_coordinator_late_poison` (`poison_first`
off: a dropped append leaves the owner serving the next event at the same number;
`OneLogPerEpoch`, 6,687 states), `MC_owned_coordinator_stale_answer` (`match_call` off: a new
owner's append counts an answer of the previous owner's dropped one; `AckHeld`, 496,386
states) and `MC_owned_coordinator_early_refusal` (`join_round` off: refused once a majority
refused, and the third node takes it; `RefusedHeldNowhere`, 12,668 states). The model test
pins each verdict.

At the code, `owned::coordinator::model_coordinator` replays random schedules of client
requests (claims, appends with checkpoints and handoffs, stale epochs and wrong expected
numbers, reads, current, control) and of faults (each call not sent, lost before or after the
node took it, taken twice, taken late, never answered: the request cancelled; a refusal of the
request itself; an answer of the wrong kind; a newer owner's promise landing right after the
node answered; a node that answers without taking the request; nodes down and up, a newer
fence, a delete floor, lists that change, a node's retention taking what it holds, a node
taking the stream afresh with no runs, the coordinator's node restarting, time passing)
against the owner before this stage
(`model_coordinator/reference.rs`, whose decisions are `owned::decide::model_decide`'s
independent copies of the old inline logic) and the new host and engine, each on simulated
nodes of its own and a paused clock. After every step it compares the client's answer and every
node's fence, runs, held prefix, acknowledged mark, checkpoint, gone point and floor; at the end,
every request each node was sent, in order (400 schedules of up to 40 steps per run, a planted
change to the fenced step-down caught in 8 steps). `the_schedules_reach_every_answer` checks the
schedules reach each kind of answer, a cancellation among them. `model_coordinator::engine`
runs the engine alone under a host that feeds a round's answers in a random order, feeds each
answer twice, feeds stale answers of the operations before (and events of no operation in
flight) before every event, and supersedes a tell's copy at a chosen ask: the outcomes and the
nodes' states are those of answers fed in order, and every doubled or stale answer returns no
action. The simulated nodes store a batch past a gap when it fits its run, as
`decide::batch_fits` does, so a catch-up skips what a node already holds. Hand-fed engine
tests reach the answers no node of the simulation gives: a source with nothing from where a
node holds and its call failing, a refused catch-up batch, a fetch answered with a copy, a
tell superseded between a catch-up's fetch and its batch, a node that takes nothing it is
sent, a log that starts past the number read (`below_the_log_s_start_is_an_error`: no node
takes such runs, so only the engine sees them), and outcomes of another operation. The
existing owner tests (`owner::props_serve`, `props_need`, `props`) run against the new host, and
the `@owned` acceptance scenarios run the real node binaries.

The differential's nodes answer as the replica's decisions do where the coordinator can tell:
a promise of a copy whose log names a deleted owner hands the blank copy (`decide::live`), a
gone point past the log's last run and its mark is refused malformed (`decide::go`), a batch
past a gap is stored when it fits its run (`decide::batch_fits`), and a node taking the stream
afresh keeps its source's checkpoint below its mark; answers may complete a few polls late, so
a round's answers come back in any order. Its appends include a tail that is no batch at all.

Not verified: the model abstracts the takeover's internals (`OwnedStreams` checks them) and
catch-up; the differential's nodes are a simplified replica, not the real one (whose decisions
are stage 2's, §9: its store, retention and the redb record are not simulated), and its
schedules are bounded and random, not exhaustive. When a background tell lands among the next
request's calls is the runtime's: the differential lets each step's tells run to their next
wait before the next step (else the two hosts, yielding at different points, draw a request's
faults in another order, and both outcomes are the protocol's), so a tell's interleaving with a
request is checked only where a request hangs or waits on the clock. Tells running beside
an append are interleaved by the paused clock only (no Shuttle run: the engine holds no shared
state, and the host's shared state, the counts of tells and catch-ups, is the atomics it was).
No unbounded proof or liveness.

## 11. Membership by per-epoch configurations (modelled; the build waits on a format change)

### 11.1 Sources

- **Matchmaker Paxos**: M. Whittaker, N. Giridharan, A. Szekeres, J. M. Hellerstein, H. Howard,
  F. Nawab, I. Stoica, "Matchmaker Paxos: A Reconfigurable Consensus Protocol", Journal of
  Systems Research 1(1), 2021 (arXiv:2007.09468).
  - §3.2: the proposer of round `i` registers its configuration `C_i` with the matchmakers
    (MatchA/MatchB) and learns every earlier one not retired, `H_i`. It runs phase 1 against a
    phase-1 quorum of every configuration in `H_i`, then phase 2 in `C_i` alone.
  - §3.3: the proof, by `P(i)`: no value other than the one proposed in round `i` is chosen
    below `i`.
  - §3.4–3.5 and appendix A: the configurations below `i` may be retired (GarbageA, the
    matchmakers' `w`) once a value is chosen in round `i`, or round `i`'s phase 1 found none,
    or the chosen value is stored on `f + 1` machines and a phase-2 quorum of `C_i` is told so.
  - §4.5: MultiPaxos.
  - §5: reconfiguring the matchmakers themselves.
- **Delos**: M. Balakrishnan et al., "Virtual Consensus in Delos", OSDI 2020.
  - §3.2: a reconfiguration seals the active loglet, reads its tail (`checkTail`), and installs
    the next chain in the MetaStore by a conditional write. An append on a sealed loglet fails.
  - §3.4: originally stated that `checkTail` and its seal check may run in parallel.
- **Erratum** to "Virtual Consensus in Delos", D. Geraghty, M. Balakrishnan, S. Mapara and
  D. Devecsery, 11 July 2025 (maheshba.bitbucket.io/papers/delos-erratum.pdf).
  - A tail check must be linearized before its seal check, and an append before its seal check.
  - The failure they correct: a tail read after a seal returns a position below one an earlier
    read had seen, and an acknowledged append falls outside the new chain.
  - Some zombie appends (those the reconfiguration's tail check saw) do join the log.

### 11.2 The design checked

The design maps those sources onto owned streams:
- **Round and configuration.** Claim `c` is a round at epoch `c + 1`. Its configuration `C_c` is
  the stream's nodes by the list its node goes by, chosen alongside the claim.
- **Matchmakers.** These are the stream's own nodes, not the control plane. A promise records
  `C_c` in the node's chain, durably (`register_at_promise`), and hands over the configurations
  it holds that are not retired.
- **The seal.** It is the promise's fence: a node fenced at a claim's epoch refuses an older
  owner's appends, and a plain writer's batch (`plain_write_refused`).
- **Phase 1.** It needs a majority of every configuration the claim hears of
  (`phase1_all`), and of every list its promisers go by or went by since they last settled
  (`lists_in_replies`, `Node::owner_lists`). While no owner's log is handed over, it needs every
  node of each (§4.1).
- **Serving.** A node serves a configuration (answers its claims' promises and takes its owner's
  appends) while its list holds the stream, and while the configuration is not retired there,
  its list having left it out or not (`serve_until_retired`; Matchmaker Paxos: a
  configuration's acceptors serve till it is retired).
- **List changes.** A node adopts a list in one step and settles under it in another; a crash
  between them loses nothing, both being durable. It settles only once every node of each list
  it went by since goes by its list or a newer one (`settle_waits`, `Node::peers_go_by`), and
  then takes what every node of those lists holds: their fences (an owned copy comes with its
  fence), entries and writer evidence (`settle_pulls`) and chains (`pull_chain`).
- **Plain writes across a list change.** A node not settled acknowledges a plain batch only
  once it is also on `copies` nodes of each list it went by since (`joint_ack`, `Node::joint`).
- **Retirement.** A claim retires the configurations below its own only once its log is
  adopted by a majority of `C_c` (`retire_after_adopt`; Matchmaker Paxos's first scenario). The
  command reaches each node at its own time, and carries `C_c`, as GarbageA's `(i, C_i)` does
  (§11.3 says what the model shows of that).
- **Release.** A node the list leaves out releases the stream only once every configuration
  naming it is retired there (`release_after_retire`): till then it serves them.
- **The erratum's orderings.** An append's store and fence check are one step at each node
  (`append_before_seal_check`), and a promise looks at what it holds after its fence is
  recorded (`tail_after_seal`).

### 11.3 Model and results

`OwnedConfig` (crates/models/src/owned_config.rs) has up to five nodes. Three starts: claim 0
established after an owner before it; an owner before it and claim 0's promise round to run,
lists changing meanwhile; and an unclaimed stream with a plain writer acknowledged on one copy.
Claim 1 starts once claim 0 is established (rival rounds are `OwnedStreams`'s). Adopting and
settling a list, each node's retirement, the old owner's append at each node, each plain write
(refused by a node's own fence), each release, a dropped node's own hand-off, and (where a config
says) a node going down and coming back are steps of their own. A settle takes a plain batch
from the nodes of its own list, and one of a node its list drops only by that node's hand-off,
as the code does (§11.6). It checks `NoLostAck`, `Agreement`, `AckKept` (an acknowledged X stays
on a majority of `C_0`, or of `C_1` once claim 1 took it: a claim that must meet the
configuration finds it among the nodes that serve it) and `ExclusiveMode`, and one reachability
check for progress (`ClaimEstablished`: claim 1 established on a shrink below a majority of the
old list after the leaving nodes went by the new one first).

What no action or invariant reads any more is cleared (`OwnedConfig::forget_dead`): a claim's
promise round once it owns the stream, the append's progress once acknowledged, a released
node's list, fence and retirement, and the chains and owner's logs once the last claim owns the
stream (read then only by a settle that copies them into each other). It merges states and takes
no step away.

| Config | Scenario | Rule off | Verdict |
|---|---|---|---|
| `MC_owned_config_grow` | A → ABC | none | holds, 48,072 states |
| `MC_owned_config_three_raise` | AB → ABC | none | holds, 61,776 |
| `MC_owned_config_three_writer_shrink` | ABC → AB, a plain writer, claims from AB | none | holds, 44,585 |
| `MC_owned_config_raise_one` | ABC → ABCD | none | holds, 1,354,276 |
| `MC_owned_config_shrink_one` | ABCD → ABC | none | holds, 2,215,368 |
| `MC_owned_config_shrink_half` | ABCD → AB | none | holds, 3,132,625 |
| `MC_owned_config_shrink_half_unclaimed` | ABCD → AB, claim 0's round to run | none | holds, 3,133,529 |
| `MC_owned_config_skip_one` | ABC → ABCD → ABC, A and B skipping | none | holds, 14,216,822 |
| `MC_owned_config_raise_five` | ABC → ABCDE | none | holds, 5,675,276 |
| `MC_owned_config_writer` | ABC, a plain writer | none | holds, 5,262 |
| `MC_owned_config_writer_raise` | ABC → ABCD, a plain writer | none | holds, 1,245,377 |
| `MC_owned_config_writer_shrink` | ABCD → ABC, a plain writer, claims from ABC | none | holds, 744,792 |
| `MC_owned_config_writer_shrink_down` | the writer's shrink, D down and back | none | holds, 3,587,820 |
| `MC_owned_config_writer_shrink_down_waits` | the writer's shrink, D down and back | `forget_dropped` and `heeds_forgotten` (the other fix, §11.6) | holds, 1,235,416 |
| `MC_owned_config_shrink_one_down` (nightly) | ABCD → ABC, D down and back | none | holds, 11,643,840 (50 s) |
| `MC_owned_config_shrink_five` (nightly) | ABCDE → ABC | none | holds, 60,095,090 (472 s) |
| `MC_owned_config_shrink_minority` (nightly) | ABCDE → AB | none | holds, 207,514,874 (1,935 s) |
| `MC_owned_config_raise_back` (nightly) | ABC → ABCDE, claim 0's round to run by a node on ABCDE, claim 1 by one on ABC | none | holds, 116,094,125 (870 s) |
| `MC_owned_config_shrink_half_live` | ABCD → AB, the leaving nodes gone by AB first | none | claim 1 established (reached) |
| `MC_owned_config_shrink_half_stuck` | the same | `serve_until_retired` | claim 1 never established, 2,729,979 states |
| `MC_owned_config_phase1_view` | A → ABC | `phase1_all` | `NoLostAck` |
| `MC_owned_config_chain_unpulled` | A → ABC | `pull_chain` | `NoLostAck` |
| `MC_owned_config_unregistered` | the raise of `raise_back` | `register_at_promise` | `NoLostAck` |
| `MC_owned_config_seal_first` | ABC → ABCD | `append_before_seal_check` (the erratum) | `NoLostAck` |
| `MC_owned_config_tail_first` | ABC → ABCD | `tail_after_seal` (the erratum) | `NoLostAck` |
| `MC_owned_config_settle_early` | the writer's shrink | `settle_waits` | `ExclusiveMode` |
| `MC_owned_config_settle_early_owned` (nightly) | ABCDE → ABC, claim 0's round to run | `settle_waits` | `NoLostAck` (1,450 s) |
| `MC_owned_config_single_ack` | the writer's raise | `joint_ack` | `ExclusiveMode` |
| `MC_owned_config_settle_before_hand_off` | the writer's shrink | `wait_hand_off` | `ExclusiveMode` |
| `MC_owned_config_forgot_dropped` | the writer's shrink, D down and back | `heeds_forgotten` | `ExclusiveMode` |
| `MC_owned_config_no_pull` | the writer's shrink | `settle_pulls` | `ExclusiveMode` |
| `MC_owned_config_lists_unnamed` | the writer's shrink | `lists_in_replies` | `ExclusiveMode` |
| `MC_owned_config_retire_early` | ABCD → AB | `retire_after_adopt` | `AckKept` |
| `MC_owned_config_release_unretired` | ABCD → AB | `release_after_retire` | `AckKept` |

What the model found, each with its config:

1. **A node must settle only after the old list's nodes have moved on** (`settle_waits`). A,
   B and C settled under ABC while D, still on ABCD, took a plain write on one copy: an
   every-node claim of ABC never met it (`MC_owned_config_settle_early`). On an owned stream,
   the same early settle is the counterexample the review of the first draft found (A and B
   settled under ABC before claim 0 registered on C, D and E, then claimed from ABC alone):
   `MC_owned_config_settle_early_owned`.
2. **A node not settled must acknowledge a plain write on the old list's nodes too**
   (`joint_ack`). D, new on ABCD, acknowledged a plain write on its own copy; a claim by nodes
   still on ABC never named ABCD (`MC_owned_config_single_ack`).
3. **A node whose list leaves it out must serve until its configurations are retired**
   (`serve_until_retired`). Without it, once C and D of ABCD went by AB, no claim could gather a
   majority of ABCD again: the stream could never be claimed after a shrink below a majority of
   its old list (`MC_owned_config_shrink_half_stuck` never reaches a claim;
   `MC_owned_config_shrink_half_live`, with the rule, does). The second review of the model
   found this.
4. **And release only after**: released early, a leaving node takes its copies of X away from
   the configuration its claims must still meet (`AckKept`, `MC_owned_config_release_unretired`).
   `retire_after_adopt`'s off config (`MC_owned_config_retire_early`) fails the same way: at
   these bounds claim 1 waits for claim 0, so retiring early shows only as a release too early.
   The rule's purpose in Matchmaker Paxos, a later round's phase 1 missing a configuration of a
   round not yet chosen, needs rival rounds, which `OwnedStreams` checks and this model does not.
5. **The settle must take the chains as well** (`pull_chain`): growing A to ABC, B and C
   settled without A's configurations and claimed from themselves (`MC_owned_config_chain_unpulled`),
   and a node new to the stream must take its sources' fences, or it takes a plain write beside
   an owner.
6. **What the model does not show.** A retirement carrying `C_c`: with two claims, the only
   retirement a phase 1 can meet is of configuration 0, and with the settle rules above the
   model holds without the carrying. That shows no more than that; with chains of three
   configurations and more it is not checked, so the design keeps GarbageA's `(i, C_i)`. A
   released node's silence is no rule: released, it has retired every configuration naming it,
   so it serves none.
7. **Four nodes do not show every rule.** Any majority of ABCD meets any majority of ABC, so
   registration at promise (`MC_owned_config_unregistered`, claim 0 by a node already on ABCDE
   and claim 1 by one still on ABC) and the review's counterexample need five. The writer-side
   rules (`settle_pulls`, `lists_in_replies`) are shown on ABCD → ABC with every claim from a
   node of ABC (`MC_owned_config_no_pull`, `MC_owned_config_lists_unnamed`).

**Not verified.** The skip at five nodes, ABC → ABCDE → ABC: past 268M states it needs more than
13.5 GB (with `serve_until_retired` the leaving nodes stay in play; it was 133M states without
it), so the skip is checked at four nodes (`MC_owned_config_skip_one`). Rival claims racing each
other (`OwnedStreams`'s subject), more than two claims
(and with them whether a retirement must carry its configuration), more than five nodes. A
node that does not answer: the model's settle waits for every node of the lists it went by, and
the code's does not (§11.4). The code itself: the design is not built.

The existing `OwnedSkew` and `OwnedChain` configs are unchanged and keep their verdicts.

### 11.4 What the code has, and what it lacks

| Rule | In the code today |
|---|---|
| `append_before_seal_check` | Yes: an `Own`'s fence check and its write are one look under the copies lock (`Copies::drive`) |
| `tail_after_seal` | Yes: a promise answers what it holds after its fence is durable (`Observe(Held)` after `Persisted`) |
| `lists_in_replies` | Yes: `Node::owner_lists` |
| `settle_waits` | Yes: `Node::peers_go_by` waits for every node of the node's list to go by it, and for a node only an earlier list names as below |
| `wait_hand_off` | Yes: `Node::peers_go_by` needs a dropped node that answers to say it settled (§11.6) |
| `forget_dropped` | Yes: `Node::peers_go_by` passes a dropped node that does not answer |
| `heeds_forgotten` | Yes: `Node::forgot_of`, refused in `Node::owned_control`; kept in the placement (format 5) till `Node::recheck_forgotten` hears the node settled (§11.6) |
| `joint_ack` | Yes: `Node::joint`, `joint_met` |
| `settle_pulls` | For plain batches from every peer of the node's own list (`follow_peers`), and a dropped node's by its own hand-off (`hand_off_stream`); owned copies, fence included, only by a node new to the stream (`Node::pull_copies`, `gained`) |
| `pull_chain` | No chain to pull yet (§11.5) |
| `phase1_all` | For lists, not for per-epoch configurations: `decide::enough` needs a majority of each list named |
| `register_at_promise` | No: a promise records only the fence; nothing names the configuration a claim used |
| `serve_until_retired` | No: a node its list leaves out refuses an owner's request (`Node::owned_control`) |
| `retire_after_adopt` | No: `since` is cleared when the node settles (`record_handed_off`), not when a claim is established under the new list |
| `release_after_retire` | No: `hand_off` releases a stream once its new nodes hold it whole |

**A gap in today's code, closed** (§11.6): a plain writer's batch acknowledged on one copy, on
a node the operator then removes from the list while it is down. The new list's nodes settled
without waiting for it (`forget_dropped`) and without its batch (`follow_peers`), so a claim of
the stream by them completed without meeting it. They now record it, and promise no first claim
of such a stream till it is back and has handed off (`heeds_forgotten`); a dropped node that
answers holds the settle up till it has (`wait_hand_off`).

### 11.5 Stopped: the durable evidence the current format lacks

`register_at_promise` and `retire_after_adopt` need each stream's configuration chain stored
durably on its own nodes. A promise must record `(epoch, configuration)` before it answers, and
retirement must record the epoch below which configurations are forgotten.

The copy's record in `streams.redb` (`owned::Copy::encode`, version 4) holds only the fence,
mark, checkpoint, gone point and runs. As the plan requires, the build stops here with a
versioned migration proposed:

- **Record version 5.** Version 4's fields, then the chain: a count, and per entry
  - the epoch,
  - the placement list's version,
  - the configuration's node mask (64-bit, so a node id up to 63);

  then `retired_below` (the epoch below which entries were retired). A chain entry costs
  24 bytes. Retirement keeps a stream's chain at a few entries, since a settled stream holds
  its last claim's alone.
- **Reading.** Version 4 records read with an empty chain and `retired_below = 0`. A claim on
  such a copy hears its configuration only from the lists replies name, which is today's rule,
  until the next promise registers one. `OLDEST` stays 3 (N-1).
- **Rolling back.** A node of the release before refuses a version-5 record loudly, naming
  the stream (`decode_named`: "damaged or of an unknown version"), as it refuses any newer
  version. A rollback after a claim of the new
  release therefore needs the copy rewritten at version 4. The proposal is that the new release
  writes version 5 only once every node of the cluster runs it (the cluster's lowest peer
  protocol), so a rollback inside a rolling upgrade loses nothing.
- **N-1 upgrade test.** A node of the release before writes version-4 copies. They are read by
  the new release, claimed, and written as version 5 once the cluster's lowest protocol allows
  it. A version-5 record offered to a release-before node is refused by name.
- **Wire.** `ControlResp::Copy` gains the chain (`chain: Vec<(u64, u32, u64)>`, a defaulted
  JSON field), and `Control::Promise` the claim's configuration. An owner of the release before
  sends no configuration, and nodes register none for it.
- **Ad-hoc settlement it supersedes, once built.** `record_handed_off`'s clearing of `since`
  is replaced by retirement on a claim's establishment, and `hand_off`'s release of a stream
  waits for the retirement of every configuration naming the node (`release_after_retire`),
  till which it keeps serving them (`serve_until_retired`).
  The new-member-only `pull_copies` is replaced by a pull for every node whose list changed.
  `since` lists in replies, the settle's wait and the joint acknowledgement stay
  (`lists_in_replies`, `settle_waits`, `joint_ack`).

The control plane's state is unchanged: the chain is per stream, on that stream's nodes, and
an owner's failover still takes no Raft step.

### 11.6 A node the list dropped, down at the settle

**The gap.** The model before this section pulled at a settle from every node of each list it
went by since, and had no node down. The code differs on both:

- `Node::peers_go_by` waited for every node of the node's own list to go by its list, and for a
  node only a list since names (one the new list dropped) only when it answered `Some(false)`:
  one that does not answer passes (Placement rule `forget_dropped`, so a node removed for good
  holds no settle up), and one that answers going by the new list passes at once.
- `Node::follow_peers` follows the peers of the node's own list alone. A dropped node's batches
  reach the new nodes only by that node's own hand-off (`Node::hand_off`, `hand_off_stream`).

The failure: a plain writer appends with `copies = 1`, acknowledged on D alone under ABCD. The
operator gives the list ABC while D is down. A, B and C settle without D's batch; a claim of the
stream (every node of ABC, and no promiser names ABCD after settling) completes without meeting
it. Back, D hands the batch to a stream an owner now holds: `ExclusiveMode` (OwnedWriter's) is
broken, and a plain reader of the new list misses an acknowledged batch till then. With D up
the same happens in a race: D answers going by ABC before its hand-off has run.

**The model.** `OwnedConfig` now has `HandOff(n)` (a dropped node gives the nodes of its list
its plain batches, then says it settled), a settle that takes plain batches from its own list
alone, and `downs`, the nodes that may go down and come back (`Crash`, `Restart`). Down, a node takes
no step and serves nothing (`serves`), whatever `serve_until_retired` would let it serve. With the
code's rules the shrink fails `ExclusiveMode` both ways: `MC_owned_config_settle_before_hand_off`
(D up) and `MC_owned_config_forgot_dropped` (D down).

The configs that hold with D down are minutes long (`BIG`, `nightly`), so
`a_node_down_takes_no_step_and_a_settle_records_the_dropped_nodes_it_passed` (a unit test of
the model, in the time cargo-mutants gives a mutant) walks the first 60,000 states of the
writer's, and of the writer's and an owned stream's with C, a node the shrink keeps, down
(no config takes one down): at every step a node that stays down keeps all it
holds, a settle waits for a node of its own list that is down and records each dropped node it
passes down, and no promise is given past a node recorded that has not handed off.

**The rules that close it.**

- `wait_hand_off`: a dropped node that answers holds the settle up till it says it settled
  (the Placement answer's `settled`, which it says once its hand-off is done). A node the list
  dropped itself waits for no other dropped node: two the same list dropped would each wait for
  the other.
- `heeds_forgotten`: a dropped node that does not answer still passes (`forget_dropped`), but
  the node records it, with the list it was passed from, durably in its placement
  (`PlacementFile::forgotten`, format 5). It promises no claim of a stream that list placed on
  that node while it holds no owner's log of it (`Node::forgot_of`, refused in
  `Node::owned_control`), and forgets the node once it answers that it settled under a newer
  list (`Node::recheck_forgotten`, each hand-off pass). A stream of an owned class took no plain
  writer's batch, and one whose owner's log the node holds was claimed while that node was on
  its list (every node's promise, and each refuses a plain writer since): both are claimed as
  before. `leader0_settle_passed_down{node}` says which nodes it waits for.

**The trade-off, and the other fix.** The settle could instead wait for a dropped node down
(`forget_dropped` off): `MC_owned_config_writer_shrink_down_waits` holds too. But a node removed
for good would then hold every settle up for ever, and with it the next list (`leader0-node
place` refuses a list while two nodes have not settled) and the joint acknowledgement's fan-out
to the old list. The rule built instead keeps settles live and scopes the cost to first claims:
plain writes, reads and claims of streams already owned go on; a first claim of a stream the
dropped node held waits for it to come back and hand off. If it never comes back, such a
stream can be claimed by no one: what a writer had acknowledged on that node alone is lost with
it, and a claim that skipped it would hand an owner a stream a plain writer's batch may still
come back to. The placement is written in format 5 only while it names such a node, so a node
of the release before reads it otherwise, and refuses it loudly by its format meanwhile.

**Not verified.** The model's dropped node goes down and comes back but is never wiped; two
dropped nodes waiting on each other is checked by a unit test, not the model (a dropped node has
no `since` there). The model's promise is one step; the code's looks at what its settles passed
down both before its durable step and after it reads the lists its reply names
(`Node::no_node_forgotten`): a settle records the node before it clears the lists since, so a
reply naming the new list alone sees it. No test stages that interleaving. `OwnedConfig` bounds: the shrink ABCD → ABC with D down, for a plain writer
(`pr`) and an owned stream (`nightly`).

## 12. One node's owner

A node with no cluster (the one-node binary, `leader0-node-single`) runs each owned stream's
owner on its own copy, with no coordinator: `owner::Local` (`crates/node/src/owner/local.rs`).
A node of a cluster serves its owners the way its cluster's layer supplies (`Ext::owner`, which
the cluster's `NodeOf` answers with the coordinator of §10, `owner::serve`); the default, None,
is `owner::Local`. A claim is the copy's promise (`Control::Promise`, `Copy::promise`, durable
before it answers) and the copy taking the claim's log (`Control::Own`: its runs cut where it
holds them, `decide::adopt`, then the claim's); an append is a `Control::Own` with the batch
at the claim's length, answered once the copy holds it, then one telling the copy it is
acknowledged (before the answer if the request is `told`, else in the background, as the
coordinator tells its nodes; what it comes to is not the append's: the batch is durable, and on
the log of any claim that came between).
The claims are in RAM alone, as `Owners`' are: a restart answers a claim it held `reclaim`, or
`fenced`/`deleted` by the copy's fence and floor (`decide::missing_owner`). A fork, and a claim
a fork made, are still the coordinator's.

Modelled first (`crates/models/src/owned_local.rs`, `OwnedLocal`): 3 epochs with 2 claims each,
a log of 3, two crashes and a delete; 513,441 states with every rule on, and each rule off
fails: `fence_durable` (`MC_owned_local_answer_first`, `OneOwnerPerEpoch`: a claim answered
before its fence is on disk, a restart, and a claim at that epoch answered again),
`refuse_at_fence` (`MC_owned_local_equal_fence`, `OneOwnerPerEpoch`), `dense`
(`MC_owned_local_gaps`, `Dense`) and `delete_floor` (`MC_owned_local_no_floor`,
`DeletedStays`). At the code (`owner::local::model_local`): random walks of claims (some cut by
a restart between the promise and the answer), appends at the claim's length or one past it,
restarts, deletes, reads and looks, on a real node, answered as a reference that takes the same
steps answers; acceptance: `owned-one-node.feature` against the one-node binary. Not verified:
retention, checkpoints and handoffs on one node are the code's §8–9 decisions (`decide`), run
by `owner::Local` as by the coordinator, and checked by the acceptance scenarios and the
replica's tests, not by `OwnedLocal`, whose log has neither.
