# Owned streams on a node

What a node decides of an owned stream: its copy (the replica), and the owner it runs for its
clients when it is alone. A cluster's layer gives a node an owner over the stream's nodes
(`Ext::owner`), and is specified with it. The checks are the property and model tests named below and
`crates/models/src/owned_local.rs`. (The section numbers are the ones the code cites.)

## 1. The copy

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
what its durable facts refuse, and reports the facts an owner asks for.

## 2. Host assumptions and obligations

1. **Persistence before reply.** A promise, adoption, checkpoint, mark, gone point or
   writer batch is on stable storage before a reply that depends on it. A failed sync or
   database write fences the node across streams before any dependent reply.
2. **Serialization or atomic validation.** Admission of a plain writer batch and a promise
   affecting the same stream must be serialized through their durable effects, or the
   commit must validate the observed version atomically. A read followed by an unrelated
   write leaves the race open.
3. **One durable decision order.** Storage observations and conflicting local admissions
   go through one transaction or one locked/validated path; cancellation and stale
   completions release no dependent reply.
4. **Evidence of physical storage.** A node can tell whether bytes are present, whether a
   range was durably trimmed or deleted, and which checkpoint payload remains pinned.
   Missing data is not evidence of authorization to trim or forget.
5. **Determinism boundary.** The engine reads no clock, creates no task, chooses no random
   value and waits for no I/O. The host supplies the resulting actions.

## 4. Plain writers and owners

A stream is a plain writer's or an owner's, never both in one generation.

- **A promised owner refuses a plain write**, a client's or a peer's. Repair is not admission: it
  copies a batch its source already holds, and is never refused by a promise. An admitted write
  finishes before a promise commits, and a later one sees the fence: `LocalNode::plain_gates`
  (striped, by the stream's hash), `plain_write_gate`, `plain_fence_gate` and `owned_fences`. A plain
  batch holds its stream's read guard through admission and durable storage; a `Promise`, or an
  `Own` that raises the fence from not live, holds the write guard; an `Own` at a live fence takes none.
- **A writer's stream refuses a claim** (`decide::written`, `Refused::Written`, `OwnerCode::Exists` to a
  client): a node that holds a writer's log and no owner's log promises nothing, stores nothing and
  raises no fence. It looks under the plain-write gate, so no plain batch lands in between.
- **Retention** keeps that evidence: `Store::ends` names a writer log whose batches it took.
- **A delete** clears it: a stream of the name starts again unclaimed above the floor.
- **Edges.** A fence equal to the delete floor is live: a promise at the floor's own epoch is the
  new stream's owner. A byte-identical retry of a batch the node holds passes the gate and is
  answered as a duplicate. The fence is raised in RAM before the durable step, so a request dropped
  while its commit runs cannot leave the durable fence above it.

The tests are `node::props_edition`'s (`a_plain_write_is_refused_once_an_owner_has_promised_the_stream`,
`a_write_admitted_before_a_promise_finishes_before_the_promise_commits`,
`a_claim_of_a_stream_a_writer_wrote_is_refused_and_the_writer_writes_on`,
`an_owner_promised_at_the_delete_floor_refuses_a_plain_write`,
`a_retry_of_an_acknowledged_plain_batch_is_a_duplicate_after_a_promise`) and
`owned-one-node.feature`.

## 8. The decisions

`crates/node/src/owned/decide.rs` holds the ballot and prefix decisions as functions of values and
slices: no I/O, no async, no locks, no clocks and no tasks. Their callers (`owned.rs`'s `Copy`,
`owner::Local`, `node/ownership.rs`) keep the durability, network, scheduling and retention
operations, and release answers only after persistence.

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
| Whether a writer's log and no owner's refuses a promise | `written` | `Look`; `refuse_written`, `by_log` |
| Copy kept on release (fence alone) | `forgotten` | `Release`; `release_forgets` |
| Whether an accept/mark/go request must be stored | `accept_writes`, `checkpoint_kept` | `Adopt`, `Append`, `CatchUp`; `ckpt_held`, `gone_durable` |

### 8.2 One owner's log (`owner/local.rs`, a cluster's owner)

| Decision point | Pure function in `owned::decide` | Model action / rule |
|---|---|---|
| Winning copy from promised copies: newest run held, then furthest held | `best` | `Promise`, `Own`; `stamp_epoch`, `rank_held` (`MC_owned_last_entry_rank`, `MC_owned_split_unheld_rank`) |
| Checkpoint a takeover takes from a copy (below length, same owner run) | `handed` | `Promise`; `ckpt_on_log` (`MC_owned_checkpoint_deleted_handed`) |
| Whether returned runs start at zero | `from_zero` | `Promise`; malformed copy refusal |
| Owner log cut at the adopted prefix plus the new epoch | `runs` | `Own`, `Adopt`; `truncate_losers` |
| Run containing a sequence number and its end | `run_of` | `Append`, `Adopt`, `Read`, `Fill` |
| Fetch bound bounded by the owner's acknowledged length | `fetch_bound` | `Read`, `Fill`, `CatchUp`; `skip_trimmed` |
| Copies eligible to adopt after a delete floor | `adoptable` | `Own` floor loop; `delete_refuses` |
| Copy, log, length and handed checkpoint a takeover adopts | `adopt` | `Own`; `delete_refuses`, `rank_held`, `stamp_epoch`, `ckpt_on_log` |
| Current-owner check: no fence or delete above the epoch | `current` | `Read`, `Own`; `fence`, `delete_refuses` |
| Answer to a request for an owner this node does not hold | `missing_owner`, `MissingOwner` | `Serve`; `no_resume`, `epoch_key`, `fence`, `delete_refuses` |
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

The equivalence checks live in `owned::decide::model_decide`: randomized replication, takeover and
adapter event traces run through the functions and an independent copy of the inline logic before
them (no shared ranking helper), and assert equal decisions after every step.

## 9. The replica state machine

The replica side of one owned stream is behind a deterministic state machine in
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

### 9.2 Host obligations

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
  every later one, and fences the node.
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

A model (`OwnedReplica`) has one replica and its host through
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
`MC_owned_replica_no_write_stale` (`NoWriteAnswer`) each violate it.

At the code, `owned::replica::model_replica` differentially runs random traces through the new
engine/adapter action sequence and an independent reference of the previous inline path (its
own old `Copy` decisions, sharing no helper with the engine), injecting crash and cancellation
at every boundary and comparing replies, stored `Copy`, RAM fence, committed mark, keep/pin
effects and gone ranges after every step. `owned::replica::model_crash` opens the real `Copies`
database and crashes/reopens at each boundary: after receive, after decision before write,
after `Db::durable` before reply, after a reply, a delayed completion after restart, a
failed durable write fencing the node, and a resumed probe re-pinning under the write lock
(`a_resumed_probe_pins_again_in_the_write_look`). `node::model_owned_crash` reopens a node's `streams.redb`
and checks its fence and stale completion. `owned-one-node.feature` kills a node between a claim's
promise and its answer.

Not verified by `OwnedReplica`: the model abstracts the batch store outcome (`StoreBatch`'s
`own_batch` validation and physical log bytes are exercised by the existing node/cluster
tests), retention trimming interleavings (`Store::pin`/`Store::keep` are host obligations in
§2 and the existing retention tests), unbounded proofs, and network liveness. The host adapter
and engine keep the existing durable effects and RAM-effect order; the wall-clock perf gate's
owned scenario measures a healthy append through an owner and a cold takeover.

## 11. One node's owner

A node with no cluster (the one-node binary, `leader0-node`) runs each owned stream's
owner on its own copy, with no coordinator: `owner::Local` (`crates/node/src/owner/local.rs`).
A node of a cluster serves its owners the way its cluster's layer supplies (`Ext::owner`); the
default, None, is `owner::Local`. A claim is the copy's promise (`Control::Promise`, `Copy::promise`, durable
before it answers) and the copy taking the claim's log (`Control::Own`: its runs cut where it
holds them, `decide::adopt`, then the claim's); an append is a `Control::Own` with the batch
at the claim's length, answered once the copy holds it, then one telling the copy it is
acknowledged (before the answer if the request is `told`, else in the background; what it comes to is not the append's: the batch is durable, and on
the log of any claim that came between).
The claims are in RAM alone: a restart answers a claim it held `reclaim`, or
`fenced`/`deleted` by the copy's fence and floor (`decide::missing_owner`). A fork is an
addon's (`Addon::fork`) over this owner as its host (`ForkHost`, `owner::Alone`), and the claim it
made is held here as any claim is.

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
by `owner::Local`, and checked by the acceptance scenarios and the
replica's tests, not by `OwnedLocal`, whose log has neither.
