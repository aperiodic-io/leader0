//! Owned streams (SESSION-LOG phase 2, B1/B2): one owner per stream assigns dense sequence
//! numbers, and a takeover from a majority fences the superseded owner. Modelled before it is
//! built (AGENTS.md, Formal verification 5): the code is in `leader0-node` (`owned`, a node's
//! copy; `owner`, the owner a node runs for an SDK: `owner_rpc.rs`), and each action below
//! names the function it is there; `owned::model_owned` takes these steps beside it.
//!
//! Three nodes hold copies of one stream's log: an entry per sequence number, the owner epoch
//! that wrote it, and the epoch of the owner whose log the copy last took (`log_epoch`).
//! - `Promise(o, n)` (`Owner::takeover`; one node's answer is `leader0_node::owned::Copy::
//!   promise`): node `n` raises its fence to
//!   `o`'s epoch and hands over its copy; the owner keeps the best copy it is handed.
//! - `Own(o)`: `o` has the promises it needs and takes the best copy as its log.
//! - `Append(o)` (`Owner::append`): the owner gives the next sequence number its epoch.
//! - `Adopt(o, n)` (`leader0_node::owned::Copy::accept`): node `n` takes `o`'s log; a sequence number is
//!   acknowledged once a majority took a log that holds it.
//! - `Delete(n)` (the stream's delete floor, `Store::floor`, which `Copy::promise` and `Copy::accept`
//!   take): a delete of the stream reaches node `n`; it is
//!   acknowledged at a majority.
//!
//! Invariants: `NoLostAck` (an owner newer than an acknowledgement holds what was acknowledged,
//! at its sequence number: no number is lost or reused, and a zombie's late batch is never
//! acknowledged), `DeletedStaysDeleted` (nothing is acknowledged after a delete is).
//!
//! Its rules, a switch each, each off fails:
//! - `fence`: a promise raises the node's fence, and a node refuses the log of an owner older
//!   than its fence (off: a zombie owner keeps writing).
//! - `majority_tail`: an owner takes over from a majority's copies (off: from one).
//! - `stamp_epoch`: a copy is ranked by the epoch of the owner whose log it took, not by its
//!   last entry's (off: an older owner's entries acknowledged by a newer one lose to a copy a
//!   middle owner left on a minority, as Raft's figure 8).
//! - `truncate_losers`: a node taking a log drops what it holds past and against it (off: a
//!   minority loser's entries are kept and spread).
//! - `delete_refuses`: a deleted copy promises nothing and takes no log.
//!
//! Same-epoch resume (the design notes, decision 3 and open item O2): a gateway that
//! misses its cached `Owner` rebuilds it at the same epoch from the nodes' copies, with no
//! promise. With `resume`, owner slot `owners` is that second owner of epoch 1 (owner 0's):
//! - `Read(r, n)` (`Control::Owned`, `Copy` unchanged): node `n` hands its copy over, its
//!   fence untouched; `Own(r)` once a majority did, and then it appends and adopts as an
//!   owner of epoch 1 does, its entries its own (an entry is its writer's id, its rank its
//!   writer's epoch).
//!
//! Its rules, a switch each:
//! - `identity_conflict`: a node holding an entry of the owner's epoch that is not the owner's
//!   at that sequence number refuses its log (batch identity is `(stream, writer, epoch,
//!   first_seq)`: other bytes there are a conflict; `Local::Conflict` in `own_batch`).
//! - `expect_seq` (`Leader0-Expect-Seq`): the client of epoch 1 appends only at the sequence
//!   number it expects, the length it knows acknowledged (the model's client knows every
//!   acknowledgement, more than a real one: a counterexample with it holds without it).
//!
//! `MC_owned_resume` keeps the counterexample to resume with both rules (O2): owner 0 writes
//! seq 0 at A alone; the resumer reads B and C (len 0) and acknowledges its own seq 0 at B and
//! C; the owner of epoch 2 takes over from A and B, whose copies rank alike (epoch 1's log,
//! length 1), and keeps A's: the acknowledged entry is lost. The epoch no longer names one
//! log, which is what `stamp_epoch` ranks by.
//!
//! What an owner's client is told (`told`, found by the Jepsen suite: jepsen/README.md, `owned`):
//! - `Refuse(o)` (`Owner::append`'s end when fewer than a majority took the batch, `not_taken` in
//!   crates/cluster/src/owner/decide.rs): the client of `o`'s last entry is told it was refused, which
//!   says nothing of it is read; `o` then appends nothing more (its caller takes over again).
//!   `RefusedNotAcked`: no entry a client was told refused is ever acknowledged. Its rule:
//! - `refuse_unheld`: an append is told refused only when none holds the entry: each node refused
//!   it or was sent nothing (down: it could not be dialled, or it left
//!   the list: `NotSent`); one node's refusal with
//!   another holding it, or sent it and not answering, is an outcome unknown (off, as the SDKs were: one node refusing and fewer than a majority taking it was a
//!   refusal, and a newer owner's takeover that took the holder's copy as the best acknowledged
//!   the entry: `MC_owned_told_one_refusal`).
//!
//! Reads (F1-1, `reads`): a reader of any node reads what that node serves. `ReadsOnlyLog`:
//! only acknowledged entries, each at its number, never a superseded owner's. Its rule:
//! - `reads_committed`: a node serves its log (the runs' view, `Copy::log`) only as far as an
//!   owner told it was acknowledged: an owner sends with its log what it knows acknowledged
//!   of it (`commit`), and tells a node again when that grows (off, the design as first
//!   written, reads follow the runs log alone: an entry on a minority is served, and may lose).
//!   A node's mark carries over to a new owner's log that holds what it covered (a takeover
//!   not yet held by a majority hides nothing acknowledged).
//!
//! The decision (O2, 2026-12-01): a miss never resumes. The gateway answers 409 `reclaim` and
//! the client claims again at a new epoch (`reclaim`: the second gateway is an owner of a new
//! epoch that promises); `MC_owned_reclaim` holds at the counterexample's bound.
//!
//! The gateway (F1-5, `gateway`): a client claims through the gateway, which takes over as an
//! owner on its behalf (`Http::claim`) and holds that owner; the client's appends carry its
//! claim's epoch (`Leader0-Owner-Epoch`) and the gateway appends them by the owner it holds for
//! it. `Serve(c, o)` is `Append(o)` for client `c` (owner slot `c` is its claim).
//! `FencedStaysFenced`: nothing is acknowledged to a client after a newer claim owns the
//! stream. Its rule:
//! - `epoch_key`: the gateway's owners are keyed by (stream, epoch), and a client is served
//!   only by the owner of its own claim's epoch (`Owners::get`); the nodes then fence it as
//!   any superseded owner (off: keyed by the stream alone, the newest claim's owner serves a
//!   client its claim superseded, and acknowledges it).
//!
//! Retention (F1-2, `retention`): `Trim(n)` (`Store::trim_stream`) takes node `n`'s oldest
//! entry; what it took is held (`Copy::trimmed_to`: an owner numbers on past it). An owner
//! hands a node behind only what some node still holds (`Owner::sync` fetches each batch
//! from a node), or its own entries. `CatchUp`: an owner no newer owner fenced can bring
//! every node to its length (off: a node down while the others' retention took what it
//! lacks can never be brought up, and a takeover that needs it never finishes). Its rule:
//! - `skip_trimmed`: the owner tells a node behind where the source's retention left the log
//!   (`Control::Own`'s `gone`, `Owner::sync`), and the node takes what it lacks below as
//!   held, as the source does (`Store::gone_below`).
//!
//! The model's owner holds its own entries to hand on, which the SDK's does not (it keeps no
//! batch once appended, and fetches them as any other): `CatchUp` is checked of the entries it
//! inherits, and the walk at the code (`model_owner`'s `Trim`) takes its own too.
//!
//! With `restarts`, `Restart(n)` (a node killed and started again) keeps what the node holds and
//! its copy, but a gap its catch-up took as gone (`skip_trimmed`) is kept only with its rule:
//! - `gone_durable`: what the node took as gone is on disk before anything sees it, in the
//!   same write as the log it took (`owned::Copy::gone`). Off, it is seen at once (`MarkGone`,
//!   the node's answer to that request and to any other meanwhile, a takeover's promise
//!   included) and goes to disk in a step of its own (`Persist(n)`), if ever: a restart between
//!   forgets the gap, the node's copy of the newest owner's log holds less than older ones, and
//!   a takeover that ranks it first loses an acknowledged entry. `MC_owned_retention_gone_forgotten`
//!   (no `Persist`: F1-2 as built, where it lasted in the stream's summary until the next
//!   checkpoint, CI's case of `model_owner`) and `MC_owned_retention_gone_unpersisted` (with
//!   `Persist`: a checkpoint awaited after the mark was seen, the review of an earlier change) keep the
//!   counterexamples.
//!
//! Control events (F1-4, `ckpts`, `handoffs`): an owner's event may be a checkpoint or a
//! handoff, an entry of the log like any other (an entry is its writer's id and its kind).
//! - `Append(o)` with a checkpoint (`Owner::checkpoint`): the owner's next entry is one; once
//!   it knows it acknowledged it tells the nodes its sequence number with its log
//!   (`Control::Own`'s `ckpt`), as it tells its mark.
//! - `Promise(o, n)` hands over the node's checkpoint too (`ControlResp::Copy`'s `ckpt`), and
//!   the owner keeps the latest one it is handed (`Owner::takeover`).
//! - `Adopt(o, n)`: the node keeps its checkpoint where the new log holds it, and takes the
//!   owner's if later (`owned::Copy::accept`, `Copy::mark`).
//! - `Trim(n)` (`Store::trim_stream`, bound by `Store::keep`).
//!
//! Invariants: `CheckpointOnLog` (a node's checkpoint, and an owner's, is a checkpoint the
//! stream acknowledged, at its number: a claim never returns a loser's) and `CheckpointKept`
//! (retention never took a node's checkpoint: a claim reads its body). Their rules:
//! - `ckpt_acked`: a node takes a checkpoint's number only from an owner that knows it
//!   acknowledged (off: a node that stores a checkpoint takes it, and a minority's checkpoint,
//!   which a later owner supersedes, is the stream's).
//! - `keep_checkpoint`: a node's retention stops at its checkpoint (off: it takes it).
//! - `ckpt_on_log`: a takeover takes a copy's checkpoint only where that copy's log agrees with
//!   the one it takes over at the checkpoint's number (`Owner::takeover`, `on_log`; off, the
//!   takeover as it was: the latest checkpoint any copy hands over, `MC_owned_checkpoint_deleted_handed`).
//!
//! The stream created again after a delete (`recreate`): owners above the delete's floor
//! (`Control::Delete`'s `Deleted { epoch }`) claim it once the delete is acknowledged, a deleted
//! node empty and promising them (`Copy::promise` refuses only owners at or below the floor),
//! and a node that missed the delete still hands over the deleted log, its checkpoint
//! included. Their acknowledgements are the new stream's (`NoLostAck`, `CheckpointOnLog` of
//! it). A takeover whose best copy is a deleted log is refused by a deleted node and takes over
//! from the others (`Owner::takeover`'s `floor` loop): `Own` then starts from none.
//! - `ckpt_held`: a node takes a checkpoint, and keeps one, only while its retention left it
//!   (off, the design as first written: the owner tells the checkpoint once it knows it
//!   acknowledged, a request after the one that stored it, and a node's retention may take it
//!   in between: the node's checkpoint is one it no longer holds, and a claim reads nothing
//!   there; `MC_owned_checkpoint_trimmed_first` keeps the counterexample).
//!
//! An idle owner's acknowledged entries reach every node (`idle`): `Quiet` stops every step but
//! the newest owner's catch-up (`Adopt`, `Fill`): no append, takeover, trim, restart or delete
//! comes again. A node's `Adopt` not taken before it (an append request that failed at the
//! node, the node down, a tell lost) is the fault. Invariant `IdleReadsEverywhere`: once no
//! step is left, every node the owner may write to reads what it knows acknowledged (the walk
//! of `model_fork` in CI, run 47320982289: a node that missed an append never read it). Its
//! rule:
//! - `catch_up_idle`: an owner brings a node behind it up, and tells it the mark, in the
//!   background until the node holds them (`Owner::tell`; off, the owner as it was: a node is
//!   brought up only by an append that finds no majority without it, and the mark is told
//!   once, `MC_owned_idle_no_catch_up`).
//!
//! A node looks at its fence, stores the batch and answers in steps of their own
//! (`split_store`, with `split_adopt`): `Fill(o, n)` is then `Take(o, n)` (`Copies::drive`: the
//! request passes the fence), `Store(o, n)` (`LocalNode::own_batch`, off the copies' lock) and
//! `Answer(o, n)` (the end of `LocalNode::execute_replica`), with any other step between. Its rule:
//! - `answer_fenced`: a node promised to a newer owner since `Take` says nothing of the batch
//!   it stored: the owner that sent it gets an error, an outcome unknown (off: it says the batch
//!   is held, `MC_owned_split_store_unfenced`).
//!
//! A handoff is advisory (the design notes, decision 6): `Claimable`, a majority of
//! the nodes promises a new owner whoever was named. Its rule, a design guard:
//! - `handoff_advisory`: a handoff fences no one (off: a node holding a handoff promises only
//!   its successor, and one that never comes leaves the stream with no owner for good).

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness, check_safety};

const NODES: usize = 3;
const MAJORITY: u32 = 2;
/// Sequence numbers at most (`Owned::len` of them are used).
const LEN: usize = 2;
/// Owners at most, of epochs 1.. (`Owned::owners` of them take over).
const OWNERS: usize = 4;
/// An entry's kind, beside its writer's id: a checkpoint, or a handoff (F1-4).
const CKPT: u8 = 0x80;
const HANDOFF: u8 = 0x40;

/// The writer's id of entry `id`.
fn writer(id: u8) -> u8 {
    id & !(CKPT | HANDOFF)
}

/// One past the latest checkpoint among `log` (0: none).
fn latest_ckpt(log: &[u8]) -> u8 {
    (log.iter().rposition(|&e| e & CKPT != 0)).map_or(0, |k| k as u8 + 1)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Replica {
    /// The epoch of the owner that wrote each entry.
    log: [u8; LEN],
    len: u8,
    log_epoch: u8,
    /// Where `log_epoch`'s own run starts on the log (the owner's inherited length): rule
    /// `rank_held` ranks a copy holding less by the run it holds to.
    run_start: u8,
    fence: u8,
    deleted: bool,
    /// With `retention`: the entries below this went with its retention (held, not read).
    trimmed: u8,
    /// With `restarts`: one past where a gap its catch-up took as gone starts (0: none).
    gap: u8,
    /// With `reads`: how much of its log the node knows acknowledged (an owner tells it with
    /// its log: what it knows acknowledged of it).
    commit: u8,
    /// With `ckpts`: one past its checkpoint's sequence number (0: none), `Copy::ckpt`.
    ckpt: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Owner {
    /// 0: not started, 1: taking over, 2: owning.
    phase: u8,
    promised: u8,
    /// While taking over, the best copy it was handed, ranked by `rank`; then its log.
    log: [u8; LEN],
    len: u8,
    rank: u8,
    /// How much of its log each node took.
    adopted: [u8; NODES],
    /// The sequence numbers it gave out after the stream's delete was acknowledged.
    late: u8,
    /// With `gateway`: the sequence numbers it gave out for a client a newer claim had
    /// superseded.
    stale: u8,
    /// With `ckpts`: one past the latest checkpoint it was handed at its takeover.
    ckpt: u8,
    /// With `split_store`: each node's batch of it under way, a digit of `IN_FLIGHT` a node (0:
    /// none; `k + 1`: entry `k` taken; `LEN + k + 1`: stored, not answered).
    in_flight: u8,
}

/// The values of a node's digit in `Owner::in_flight`.
const IN_FLIGHT: u8 = 2 * LEN as u8 + 1;

impl Owner {
    fn at(&self, n: usize) -> u8 {
        self.in_flight / IN_FLIGHT.pow(n as u32) % IN_FLIGHT
    }

    fn set_at(&mut self, n: usize, to: u8) {
        let unit = IN_FLIGHT.pow(n as u32);
        self.in_flight = self.in_flight - self.at(n) * unit + to * unit;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    copies: [Replica; NODES],
    owners: [Owner; OWNERS],
    /// The entry acknowledged at each sequence number (its epoch; 0: none), and the epoch of
    /// the owner that acknowledged it first; with `recreate`, `acked2` the stream's after it.
    acked: [u8; LEN],
    acked_by: [u8; LEN],
    acked2: [u8; LEN],
    acked2_by: [u8; LEN],
    reused: bool,
    /// An entry given out after the delete was acknowledged was acknowledged.
    undeleted: bool,
    deleted: u8,
    delete_acked: bool,
    /// An entry given out for a superseded client was acknowledged.
    fenced_acked: bool,
    /// With `told`: the entry each sequence number's client was told was refused (0: none).
    refused: [u8; LEN],
    /// With `idle`: nothing but the newest owner's catch-up comes again (`Quiet`).
    quiet: bool,
}

struct Owned {
    fence: bool,
    majority_tail: bool,
    stamp_epoch: bool,
    truncate_losers: bool,
    delete_refuses: bool,
    delete: bool,
    owners: usize,
    len: usize,
    resume: bool,
    /// The decision (O2, `reclaim`): the gateway that missed claims again instead, a real
    /// takeover at a new epoch.
    reclaim: bool,
    identity_conflict: bool,
    expect_seq: bool,
    /// The gateway serves each claim's client (F1-5): `FencedStaysFenced`.
    gateway: bool,
    epoch_key: bool,
    /// Nodes' retention takes their oldest entries (F1-2): `CatchUp`.
    retention: bool,
    skip_trimmed: bool,
    /// Nodes restart (`Restart(n)`).
    restarts: bool,
    gone_durable: bool,
    /// Without `gone_durable`: a gap goes to disk in a step of its own (`Persist(n)`).
    persist_step: bool,
    /// A reader of any node (F1-1): `ReadsOnlyLog`.
    reads: bool,
    reads_committed: bool,
    /// Owners write checkpoints (F1-4): `CheckpointOnLog`, `CheckpointKept`.
    ckpts: bool,
    /// Clients are told their appends' outcomes (`Refuse(o)`): `RefusedNotAcked`.
    told: bool,
    refuse_unheld: bool,
    ckpt_acked: bool,
    keep_checkpoint: bool,
    ckpt_held: bool,
    ckpt_on_log: bool,
    /// The delete's floor: owners above it claim the stream again once it is acknowledged.
    recreate: Option<u8>,
    /// Owners write handoffs, to a successor that never comes (F1-4): `Claimable`.
    handoffs: bool,
    handoff_advisory: bool,
    /// A node takes the owner's runs (`AdoptRuns`, `Copy::accept`) apart from the entries it
    /// then fills, one at a time (`Fill`, each batch of `Owner::sync` or `Owner::append`): a
    /// source lost mid-catch-up is a `Fill` never taken.
    split_adopt: bool,
    /// A node's look at its fence, its store of the batch and its answer are steps of their
    /// own (`Take`, `Store`, `Answer`, in place of `Fill`).
    split_store: bool,
    answer_fenced: bool,
    /// The newest owner goes idle (`Quiet`): `IdleReadsEverywhere`.
    idle: bool,
    catch_up_idle: bool,
    /// A copy ranks by the epoch of the last run that starts at or below what it holds, then
    /// by what it holds (the SDK's `best`; the node's promise hands the runs cut there): one
    /// that took a newer owner's runs and holds less than its inherited prefix ranks by the
    /// run it holds to. Off, by the last run's epoch: such a copy outranks an older one that
    /// holds an acknowledged entry (`MC_owned_split_unheld_rank`, and the retention and delete
    /// case `MC_owned_retention_delete_unheld_rank`).
    rank_held: bool,
}

impl Owned {
    /// How far owner `o` can bring node `n` from where it agrees with `o`'s log (`Owner::
    /// sync`): an entry of `o`'s own, or one a node that agrees with the log still holds;
    /// with `skip_trimmed`, past what a node that agrees took by retention. The length, and
    /// where its trim is then.
    fn reach(&self, s: &State, o: usize, n: usize) -> (u8, u8) {
        self.reach_with(s, o, n, self.skip_trimmed)
    }

    /// `reach`, past what retention took at a source if `skip`. A source is a node not deleted
    /// (one deleted holds nothing of the logs below the floor: `Store::set_floor`), and a skip
    /// goes to its run's end at most (`Owner::sync` fetches a run at a time, `fetch_bound`; the
    /// owner then hands its own entries), as the code does (`owned::model_owned` walks it).
    fn reach_with(&self, s: &State, o: usize, n: usize, skip: bool) -> (u8, u8) {
        let ow = &s.owners[o];
        let c = &s.copies[n];
        let agrees = |m: &Replica, k: usize| m.len as usize >= k && m.log[..k] == ow.log[..k];
        let source = |m: &Replica, k: usize| !m.deleted && agrees(m, k);
        let mut h = (0..=c.len.min(ow.len))
            .rev()
            .find(|&k| agrees(c, k as usize))
            .unwrap_or(0);
        let mut trimmed = c.trimmed.min(h);
        while h < ow.len {
            let k = h as usize;
            let run_end = (h..ow.len)
                .find(|&j| ow.log[j as usize] != ow.log[k])
                .unwrap_or(ow.len);
            if writer(ow.log[k]) == o as u8 + 1
                || s.copies.iter().any(|m| m.trimmed <= h && source(m, k + 1))
            {
                h += 1;
            } else if let Some(t) = (s.copies.iter())
                .filter(|m| skip && m.trimmed > h && source(m, m.trimmed as usize))
                .map(|m| m.trimmed.min(run_end))
                .max()
            {
                (h, trimmed) = (t, t);
            } else {
                break;
            }
        }
        (h, trimmed)
    }

    /// How much of its log node copy `c` serves a reader (F1-1, the node's read path): its
    /// log, the runs' view of what it holds, so never a loser's entry its runs cut; with
    /// `reads_committed` only as far as an owner told it was acknowledged.
    fn served(&self, c: &Replica) -> u8 {
        if self.reads_committed {
            c.len.min(c.commit)
        } else {
            c.len
        }
    }

    /// The owner that serves client `c`'s append (`Http::owned_append`): its own claim's,
    /// or without `epoch_key` the stream's newest claim that owns.
    fn served_by(&self, s: &State, c: usize) -> usize {
        if !self.gateway || self.epoch_key {
            return c;
        }
        (0..self.owners)
            .rev()
            .find(|&o| s.owners[o].phase == 2)
            .unwrap_or(c)
    }

    /// Owner `o`'s epoch: the resumer's is owner 0's.
    fn epoch(&self, o: usize) -> u8 {
        if self.resume && !self.reclaim && o == self.owners {
            1
        } else {
            o as u8 + 1
        }
    }

    /// The epoch of the writer of entry `id` (owner `id - 1`; 0: none).
    fn epoch_of(&self, id: u8) -> u8 {
        if id == 0 {
            0
        } else {
            self.epoch(writer(id) as usize - 1)
        }
    }

    fn rank(&self, c: &Replica) -> u8 {
        if self.stamp_epoch {
            // (`rank_held`: short of its own run's start, the run that holds `c.len`, the
            // last one starting at or below it)
            match self.rank_held && c.len < c.run_start {
                true => self.epoch_of(c.log[c.len as usize]),
                false => c.log_epoch,
            }
        } else if c.len == 0 {
            0
        } else {
            self.epoch_of(c.log[c.len as usize - 1])
        }
    }

    /// What owner `o` acknowledged once its nodes took what `adopted` says: each sequence
    /// number a majority took (`Owner::append`'s count).
    fn acks(&self, ns: &mut State, o: usize) {
        let (e, ow) = (self.epoch(o), ns.owners[o]);
        for k in 0..ow.len as usize {
            let took = ow.adopted.iter().filter(|&&a| a as usize > k).count();
            if took < MAJORITY as usize {
                continue;
            }
            ns.undeleted |= ow.late & (1 << k) != 0;
            ns.fenced_acked |= ow.stale & (1 << k) != 0;
            let (acked, by) = match self.after(e) {
                true => (&mut ns.acked2, &mut ns.acked2_by),
                false => (&mut ns.acked, &mut ns.acked_by),
            };
            if acked[k] == 0 {
                (acked[k], by[k]) = (ow.log[k], e);
            } else if acked[k] != ow.log[k] {
                ns.reused = true;
            }
        }
    }

    /// What owner `ow` knows acknowledged of its log, from the answers it has.
    fn known(ow: &Owner) -> u8 {
        (0..ow.len as usize)
            .take_while(|&k| {
                ow.adopted.iter().filter(|&&a| a as usize > k).count() >= MAJORITY as usize
            })
            .count() as u8
    }

    /// The newest owner that started a takeover, if it owns.
    fn newest_owning(&self, s: &State) -> Option<usize> {
        (0..self.owners)
            .rev()
            .find(|&o| s.owners[o].phase != 0)
            .filter(|&o| s.owners[o].phase == 2)
    }

    /// Whether a node's deleted copy refuses owner epoch `e` (with `recreate`, one at or below
    /// the floor).
    fn refuses(&self, c: &Replica, e: u8) -> bool {
        c.deleted && self.delete_refuses && !self.after(e)
    }

    /// With `recreate`: whether epoch `e` is of the stream created again after the delete.
    fn after(&self, e: u8) -> bool {
        self.recreate.is_some_and(|f| e > f)
    }

    /// What was acknowledged of the stream owner epoch `e` writes: (entries, by whom).
    fn acked_of<'a>(&self, s: &'a State, e: u8) -> (&'a [u8; LEN], &'a [u8; LEN]) {
        match self.after(e) {
            true => (&s.acked2, &s.acked2_by),
            false => (&s.acked, &s.acked_by),
        }
    }

    /// Without `handoff_advisory`, a node holding a handoff promises only its successor,
    /// which is none of the owners here.
    fn handed(&self, c: &Replica) -> bool {
        !self.handoff_advisory && c.log[..c.len as usize].iter().any(|&e| e & HANDOFF != 0)
    }
}

impl Model for Owned {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // (quiet: the newest owner's catch-up alone, and only with `catch_up_idle`)
        if s.quiet && !self.catch_up_idle {
            return;
        }
        let newest = self.newest_owning(s);
        for o in 0..self.owners + self.resume as usize {
            let (e, id) = (self.epoch(o), o as u8 + 1);
            let resumer = self.resume && !self.reclaim && o == self.owners;
            let ow = s.owners[o];
            if s.quiet && Some(o) != newest {
                continue;
            }
            // (the stream's owners after a delete claim it once the delete is acknowledged)
            if self.after(e) && !s.delete_acked {
                continue;
            }
            // Promise(o, n), or the resumer's Read(o, n)
            if ow.phase <= 1 && !s.quiet {
                for n in 0..NODES {
                    let c = s.copies[n];
                    if ow.promised & (1 << n) != 0
                        || self.refuses(&c, e)
                        || self.handed(&c)
                        || (!resumer && self.fence && c.fence >= e)
                    {
                        continue;
                    }
                    let mut ns = *s;
                    if self.fence && !resumer {
                        ns.copies[n].fence = e;
                    }
                    let w = &mut ns.owners[o];
                    w.phase = 1;
                    w.promised |= 1 << n;
                    let r = self.rank(&c);
                    let was = w.log;
                    if (r, c.len) > (w.rank, w.len) {
                        (w.log, w.len, w.rank) = (c.log, c.len, r);
                    }
                    if self.split_store {
                        // (its log is that copy's cut where it held it, `decide::adopt`: a batch
                        // stored late past there is on no log the owner hands on)
                        w.log[w.len as usize..].fill(0);
                    }
                    if self.ckpt_on_log {
                        // (a checkpoint, the one kept or the copy's, where its log agrees with
                        // the best's at its number)
                        let (best, len) = (w.log, w.len);
                        let on = |log: &[u8; LEN], k: u8| {
                            k != 0 && k <= len && log[k as usize - 1] == best[k as usize - 1]
                        };
                        let kept = if on(&was, w.ckpt) { w.ckpt } else { 0 };
                        w.ckpt = kept.max(if on(&c.log, c.ckpt) { c.ckpt } else { 0 });
                    } else {
                        w.ckpt = w.ckpt.max(c.ckpt);
                    }
                    out.push(ns);
                }
            }
            // Own(o)
            let need = if self.majority_tail { MAJORITY } else { 1 };
            if ow.phase == 1 && ow.promised.count_ones() >= need {
                let mut ns = *s;
                let w = &mut ns.owners[o];
                w.phase = 2;
                // (with `recreate`: a deleted log as the best is refused by a deleted node, and
                // every copy left is empty)
                if self.after(e) && w.len > 0 && !self.after(w.rank) {
                    (w.log, w.len, w.rank, w.ckpt) = ([0; LEN], 0, 0, 0);
                }
                // (the takeover as it was keeps a checkpoint below the log's length: exact at
                // one sequence number, where the latest is the only one)
                if w.ckpt > w.len {
                    w.ckpt = 0;
                }
                out.push(ns);
            }
            if ow.phase != 2 {
                continue;
            }
            // Append(o)
            let acked_len = s.acked.iter().take_while(|&&a| a != 0).count();
            let expects =
                !(self.resume && self.expect_seq && e == 1) || ow.len as usize == acked_len;
            // (with `gateway`, Serve(c, o): for each client `o` serves)
            let clients = (0..self.owners + self.resume as usize)
                .filter(|&c| s.owners[c].phase == 2 && self.served_by(s, c) == o)
                .filter(|_| (ow.len as usize) < self.len && expects && !s.quiet);
            // (with `ckpts` or `handoffs`, each kind of event)
            let kinds = [
                Some(0),
                self.ckpts.then_some(CKPT),
                self.handoffs.then_some(HANDOFF),
            ];
            for c in clients {
                let superseded = self.gateway
                    && (0..self.owners)
                        .any(|n| s.owners[n].phase == 2 && self.epoch(n) > self.epoch(c));
                for kind in kinds.into_iter().flatten() {
                    let mut ns = *s;
                    let w = &mut ns.owners[o];
                    w.log[w.len as usize] = id | kind;
                    if s.delete_acked && !self.after(e) {
                        w.late |= 1 << w.len;
                    }
                    if superseded {
                        w.stale |= 1 << w.len;
                    }
                    w.len += 1;
                    out.push(ns);
                }
            }
            // Adopt(o, n)
            for n in 0..NODES {
                let c = s.copies[n];
                let k = c.len.min(ow.len) as usize;
                let holds = c.log_epoch == e && c.len == ow.len && c.log[..k] == ow.log[..k];
                let conflict =
                    (0..k).any(|j| self.epoch_of(c.log[j]) == e && c.log[j] != ow.log[j]);
                // (what the owner knows acknowledged of its log, from the answers it has)
                let known = Self::known(&ow);
                // (the checkpoint it tells: the latest it was handed, or its own it knows
                // acknowledged, `Owner::checkpoint`)
                let ckpt = match self.ckpt_acked {
                    true => ow.ckpt.max(latest_ckpt(&ow.log[..known as usize])),
                    false => 0,
                };
                let told = (!self.reads || c.commit >= known) && (!self.ckpts || c.ckpt >= ckpt);
                if self.refuses(&c, e)
                    || c.fence > e
                    || ow.adopted[n] == ow.len && holds && told
                    || self.identity_conflict && conflict
                {
                    continue;
                }
                let mut ns = *s;
                let d = &mut ns.copies[n];
                if c.log_epoch == e {
                    // a log of its own epoch: the runs are the same, and truncation is by
                    // runs (`Copy::accept`), so the node keeps what it holds past the owner's
                    // length (the batches of epoch `e` it holds, whoever of the epoch wrote
                    // them); for one owner per epoch, its own entries
                    for i in 0..ow.len as usize {
                        d.log[i] = ow.log[i];
                    }
                    d.len = d.len.max(ow.len);
                } else if self.truncate_losers {
                    (d.log, d.len) = (ow.log, ow.len);
                } else {
                    for i in d.len..ow.len {
                        d.log[i as usize] = ow.log[i as usize];
                    }
                    d.len = d.len.max(ow.len);
                }
                if self.split_adopt {
                    // AdoptRuns: the owner's runs, held only as far as the node agrees with
                    // them (the rest comes by `Fill`)
                    let k = c.len.min(ow.len) as usize;
                    let h = (0..=k)
                        .rev()
                        .find(|&j| c.log[..j] == ow.log[..j])
                        .unwrap_or(0);
                    if !(c.log_epoch == e && h == k && c.len > ow.len) {
                        (d.log, d.len) = (ow.log, h as u8);
                    }
                }
                d.log_epoch = e;
                d.run_start = (0..ow.len)
                    .find(|&j| self.epoch_of(ow.log[j as usize]) == e)
                    .unwrap_or(ow.len);
                if self.reads {
                    // the node's mark carries over to the new log where that log holds what
                    // the mark covered (`owned::carry`): every later owner holds an acknowledged
                    // entry at its number, so a takeover not yet held, or never, hides nothing
                    let m = c.commit as usize;
                    let kept = m <= ow.len as usize && c.log[..m] == ow.log[..m];
                    d.commit = if kept { known.max(c.commit) } else { known };
                }
                if self.fence {
                    d.fence = d.fence.max(e);
                }
                let mut took = if self.split_adopt { d.len } else { ow.len };
                if self.split_adopt {
                    d.trimmed = c.trimmed.min(d.len);
                }
                if self.retention && !self.split_adopt {
                    let (h, t) = self.reach(s, o, n);
                    if h <= ow.adopted[n] && ow.adopted[n] < ow.len {
                        continue; // (it can take no more: the same state)
                    }
                    (d.len, d.trimmed, took) = (h, t, h);
                    // (where it holds the log to without a gap taken as gone)
                    let (real, _) = self.reach_with(s, o, n, false);
                    if self.restarts && real < h && d.gap == 0 {
                        d.gap = real + 1;
                    }
                }
                if self.ckpts {
                    // the node's checkpoint carries over where the new log holds it (`owned::
                    // carry`), and the owner's is taken if later (`Copy::accept`, `Copy::mark`);
                    // without `ckpt_acked`, the latest the node stores is its checkpoint. With
                    // `ckpt_held`, only one its retention left (where the request leaves it)
                    let m = c.ckpt as usize;
                    let kept = m <= ow.len as usize && c.log[..m] == ow.log[..m];
                    let carried = if kept { c.ckpt } else { 0 };
                    let told = match self.ckpt_acked {
                        true => ckpt,
                        false => latest_ckpt(&d.log[..d.len as usize]),
                    };
                    let left = |k: u8| !self.ckpt_held || d.trimmed < k;
                    d.ckpt = [carried, told]
                        .into_iter()
                        .filter(|&k| left(k))
                        .max()
                        .unwrap_or(0);
                }
                ns.owners[o].adopted[n] = took;
                self.acks(&mut ns, o);
                out.push(ns);
            }
            // Refuse(o) (`Owner::append`, `not_taken`): the client of `o`'s last entry, its own
            // and not known acknowledged, is told it was refused, once a node refused `o`'s log
            // (fenced past it, or deleted); with `refuse_unheld`, only when none holds the entry
            // (each node refused it or was sent nothing: down, `NotSent`). `o` appends nothing
            // more (phase 3).
            if self.told && ow.len > 0 && Self::known(&ow) < ow.len {
                let k = ow.len as usize - 1;
                let entry = ow.log[k];
                let refusing = |c: &Replica| self.refuses(c, e) || c.fence > e;
                let holds = |c: &Replica| c.len as usize > k && c.log[k] == entry;
                let refused = match self.refuse_unheld {
                    true => s.copies.iter().any(refusing) && !s.copies.iter().any(holds),
                    false => s.copies.iter().any(refusing),
                };
                if writer(entry) == id && refused {
                    let mut ns = *s;
                    ns.refused[k] = entry;
                    ns.owners[o].phase = 3;
                    out.push(ns);
                }
            }
            // Fill(o, n): a node that took `o`'s runs, holding a prefix of its log, takes the
            // next entry (a batch of `Owner::sync` or `Owner::append`): `o`'s own, or one a node
            // not deleted holds; with retention, past a source's trim to its run's end
            if self.split_adopt {
                for n in 0..NODES {
                    let c = s.copies[n];
                    let k = c.len as usize;
                    if self.refuses(&c, e)
                        || c.fence > e
                        || c.log_epoch != e
                        || c.len >= ow.len
                        || c.log[..k] != ow.log[..k]
                    {
                        continue;
                    }
                    if ow.at(n) != 0 {
                        continue; // (its batch before is under way there)
                    }
                    let agrees = |m: &Replica, j: usize| {
                        !m.deleted && m.len as usize >= j && m.log[..j] == ow.log[..j]
                    };
                    let run_end = (c.len..ow.len)
                        .find(|&j| ow.log[j as usize] != ow.log[k])
                        .unwrap_or(ow.len);
                    let skip = (s.copies.iter())
                        .filter(|_| self.retention && self.skip_trimmed)
                        .filter(|m| m.trimmed > c.len && agrees(m, m.trimmed as usize))
                        .map(|m| m.trimmed.min(run_end))
                        .max();
                    let mut ns = *s;
                    let d = &mut ns.copies[n];
                    d.log = ow.log;
                    if writer(ow.log[k]) == o as u8 + 1
                        || s.copies
                            .iter()
                            .any(|m| m.trimmed <= c.len && agrees(m, k + 1))
                    {
                        if self.split_store {
                            // Take(o, n)
                            ns.owners[o].set_at(n, c.len + 1);
                            out.push(ns);
                            continue;
                        }
                        d.len += 1;
                    } else if let Some(t) = skip {
                        (d.len, d.trimmed) = (t, t);
                        if self.restarts && d.gap == 0 {
                            d.gap = c.len + 1;
                        }
                        if self.ckpts && self.ckpt_held && d.ckpt != 0 && d.trimmed >= d.ckpt {
                            d.ckpt = 0;
                        }
                    } else {
                        continue;
                    }
                    ns.owners[o].adopted[n] = ns.copies[n].len;
                    self.acks(&mut ns, o);
                    out.push(ns);
                }
            }
            for n in 0..NODES {
                let c = s.copies[n];
                let (at, len) = (ow.at(n), LEN as u8);
                let mut ns = *s;
                if at == 0 {
                    continue;
                } else if at <= len {
                    // Store(o, n): on the copy's log where that log (a newer owner's, by now)
                    // holds the entry at its number, next to what the node holds
                    let k = at as usize - 1;
                    if !c.deleted && c.len as usize == k && c.log[k] == ow.log[k] {
                        ns.copies[n].len += 1;
                    }
                    ns.owners[o].set_at(n, at + len);
                } else {
                    // Answer(o, n)
                    if !self.answer_fenced || c.fence <= e {
                        let w = &mut ns.owners[o];
                        w.adopted[n] = w.adopted[n].max(at - len);
                        self.acks(&mut ns, o);
                    }
                    ns.owners[o].set_at(n, 0);
                }
                out.push(ns);
            }
        }
        if s.quiet {
            return;
        }
        // Quiet: the newest owner, owning, goes idle
        if self.idle && newest.is_some() {
            let mut ns = *s;
            ns.quiet = true;
            out.push(ns);
        }
        // Restart(n): without `gone_durable` a gap taken as gone is forgotten, and the node holds
        // the log to where it starts
        if self.restarts && !self.gone_durable {
            for n in 0..NODES {
                let c = s.copies[n];
                // Persist(n): the gap seen goes to disk after it was seen
                if c.gap != 0 && self.persist_step {
                    let mut ns = *s;
                    ns.copies[n].gap = 0;
                    out.push(ns);
                }
                if c.gap != 0 {
                    let mut ns = *s;
                    let d = &mut ns.copies[n];
                    d.len = c.gap - 1;
                    d.trimmed = c.trimmed.min(d.len);
                    d.gap = 0;
                    for o in 0..OWNERS {
                        let a = &mut ns.owners[o].adopted[n];
                        *a = (*a).min(d.len);
                    }
                    out.push(ns);
                }
            }
        }
        // Trim(n)
        if self.retention {
            for n in 0..NODES {
                let c = &s.copies[n];
                // (`keep_checkpoint`: never the node's checkpoint, nor anything after it)
                let kept = self.ckpts && self.keep_checkpoint && c.ckpt != 0;
                if c.trimmed < c.len && !(kept && c.trimmed + 1 >= c.ckpt) {
                    let mut ns = *s;
                    ns.copies[n].trimmed += 1;
                    out.push(ns);
                }
            }
        }
        // Delete(n)
        if self.delete {
            for n in 0..NODES {
                if s.deleted & (1 << n) == 0 {
                    let mut ns = *s;
                    if self.recreate.is_some() && !self.after(s.copies[n].log_epoch) {
                        // (the node drops the deleted log, holding none of the stream, and keeps
                        // its fence; a log above the floor it keeps, `Store::set_floor`)
                        let fence = s.copies[n].fence;
                        ns.copies[n] = Replica {
                            fence,
                            ..Default::default()
                        };
                    }
                    ns.copies[n].deleted = true;
                    ns.deleted |= 1 << n;
                    ns.delete_acked = ns.deleted.count_ones() >= MAJORITY;
                    out.push(ns);
                }
            }
        }
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        if s.undeleted {
            return Err("DeletedStaysDeleted");
        }
        // IdleReadsEverywhere: with nothing left to step, every node the idle owner may write
        // to (not deleted, not promised a newer owner) reads what it knows acknowledged
        if let Some(o) = self.newest_owning(s).filter(|_| s.quiet && !has_next) {
            let (e, known) = (self.epoch(o), Self::known(&s.owners[o]));
            let behind = |c: &Replica| !c.deleted && c.fence <= e && self.served(c) < known;
            if s.copies.iter().any(behind) {
                return Err("IdleReadsEverywhere");
            }
        }
        if s.reused {
            return Err("NoLostAck");
        }
        if s.fenced_acked {
            return Err("FencedStaysFenced");
        }
        // RefusedNotAcked: no entry a client was told refused is acknowledged
        if (0..LEN).any(|k| s.refused[k] != 0 && s.acked[k] == s.refused[k]) {
            return Err("RefusedNotAcked");
        }
        // ReadsOnlyLog: a reader of any node reads only acknowledged entries, each at its
        // number: never a superseded owner's
        if self.reads {
            for c in s.copies.iter().filter(|c| !c.deleted) {
                for k in 0..self.served(c) as usize {
                    if s.acked[k] == 0 || c.log[k] != s.acked[k] {
                        return Err("ReadsOnlyLog");
                    }
                }
            }
        }
        // CheckpointOnLog, CheckpointKept: a node's checkpoint is one the stream acknowledged,
        // at its number, and retention never took it
        for c in s.copies.iter().filter(|_| self.ckpts) {
            let (acked, _) = self.acked_of(s, c.log_epoch);
            if c.ckpt != 0 && acked[c.ckpt as usize - 1] & CKPT == 0 {
                return Err("CheckpointOnLog");
            }
            if c.ckpt != 0 && c.trimmed >= c.ckpt {
                return Err("CheckpointKept");
            }
        }
        // Claimable: whoever a handoff named, a majority promises a new owner
        if self.handoffs && s.copies.iter().filter(|c| !self.handed(c)).count() < MAJORITY as usize
        {
            return Err("Claimable");
        }
        for (o, ow) in s.owners.iter().enumerate() {
            let e = self.epoch(o);
            if ow.phase != 2 {
                continue;
            }
            let (acked, acked_by) = self.acked_of(s, e);
            if ow.ckpt != 0 && acked[ow.ckpt as usize - 1] & CKPT == 0 {
                return Err("CheckpointOnLog");
            }
            // (while no node is deleted: a delete under way can leave an owner a log whose
            // entry only a deleted node held, which no catch-up has a source for; the delete
            // then refuses it everywhere, `DeletedStaysDeleted`)
            if self.retention
                && s.deleted == 0
                && s.copies.iter().all(|c| c.fence <= e)
                && (0..NODES).any(|n| self.reach(s, o, n).0 < ow.len)
            {
                return Err("CatchUp");
            }
            for k in 0..LEN {
                if acked[k] != 0
                    && acked_by[k] < e
                    && (ow.len as usize <= k || ow.log[k] != acked[k])
                {
                    return Err("NoLostAck");
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Rules {
    fence: bool,
    majority_tail: bool,
    stamp_epoch: bool,
    truncate_losers: bool,
    delete_refuses: bool,
    identity_conflict: bool,
    expect_seq: bool,
    epoch_key: bool,
    skip_trimmed: bool,
    gone_durable: bool,
    reads_committed: bool,
    ckpt_acked: bool,
    keep_checkpoint: bool,
    ckpt_held: bool,
    ckpt_on_log: bool,
    handoff_advisory: bool,
    rank_held: bool,
    catch_up_idle: bool,
    refuse_unheld: bool,
    answer_fenced: bool,
}

const ALL: Rules = Rules {
    fence: true,
    majority_tail: true,
    stamp_epoch: true,
    truncate_losers: true,
    delete_refuses: true,
    identity_conflict: true,
    expect_seq: true,
    epoch_key: true,
    skip_trimmed: true,
    gone_durable: true,
    reads_committed: true,
    ckpt_acked: true,
    keep_checkpoint: true,
    ckpt_held: true,
    ckpt_on_log: true,
    handoff_advisory: true,
    rank_held: true,
    catch_up_idle: true,
    refuse_unheld: true,
    answer_fenced: true,
};

/// `owners` take over in turn, giving out at most `len` sequence numbers.
fn run(r: Rules, delete: bool, owners: usize, len: usize) -> CheckResult {
    run_resume(r, delete, owners, len, false)
}

/// As `run`, and with `resume` a second owner of epoch 1, resumed from the copies.
fn run_resume(r: Rules, delete: bool, owners: usize, len: usize, resume: bool) -> CheckResult {
    run_miss(r, delete, owners, len, resume, false)
}

/// As `run_resume`, the gateway's miss answered by `reclaim` (a claim at a new epoch) if set.
fn run_miss(
    r: Rules,
    delete: bool,
    owners: usize,
    len: usize,
    resume: bool,
    reclaim: bool,
) -> CheckResult {
    run_with(r, delete, owners, len, resume, reclaim, false)
}

/// As `run_miss`, and with `gateway` each claim's client served by the gateway's owners.
fn run_with(
    r: Rules,
    delete: bool,
    owners: usize,
    len: usize,
    resume: bool,
    reclaim: bool,
    gateway: bool,
) -> CheckResult {
    check_safety(&owned(r, delete, owners, len, resume, reclaim, gateway))
}

/// `owners` take over in turn, giving out at most `len` sequence numbers, while each node's
/// retention takes its oldest entries.
fn run_retention(r: Rules, owners: usize, len: usize) -> CheckResult {
    run_retention_delete(r, false, owners, len)
}

/// As `run`, a node taking an owner's runs apart from the entries it fills (`split_adopt`).
fn run_split(r: Rules, delete: bool, owners: usize, len: usize) -> CheckResult {
    run_split_with(r, owners, len, |m| m.delete = delete)
}

/// `run_split`, with what `with` turns on (a delete, retention, restarts, checkpoints).
fn run_split_with(r: Rules, owners: usize, len: usize, with: impl Fn(&mut Owned)) -> CheckResult {
    let mut m = owned(r, false, owners, len, false, false, false);
    m.split_adopt = true;
    with(&mut m);
    check_safety(&m)
}

/// As `run_retention`, with a delete if `delete`.
fn run_retention_delete(r: Rules, delete: bool, owners: usize, len: usize) -> CheckResult {
    let mut m = owned(r, delete, owners, len, false, false, false);
    m.retention = true;
    check_safety(&m)
}

/// As `run_retention`, and nodes restart; with `persist`, a gap goes to disk in a step of its
/// own (without `gone_durable`).
fn run_restarts(r: Rules, owners: usize, len: usize, persist: bool) -> CheckResult {
    let mut m = owned(r, false, owners, len, false, false, false);
    (m.retention, m.restarts, m.persist_step) = (true, true, persist);
    check_safety(&m)
}

fn owned(
    r: Rules,
    delete: bool,
    owners: usize,
    len: usize,
    resume: bool,
    reclaim: bool,
    gateway: bool,
) -> Owned {
    Owned {
        fence: r.fence,
        majority_tail: r.majority_tail,
        stamp_epoch: r.stamp_epoch,
        truncate_losers: r.truncate_losers,
        delete_refuses: r.delete_refuses,
        delete,
        owners,
        len,
        resume,
        reclaim,
        identity_conflict: r.identity_conflict,
        expect_seq: r.expect_seq,
        gateway,
        epoch_key: r.epoch_key,
        retention: false,
        skip_trimmed: r.skip_trimmed,
        restarts: false,
        gone_durable: r.gone_durable,
        persist_step: false,
        reads: false,
        reads_committed: r.reads_committed,
        ckpts: false,
        ckpt_acked: r.ckpt_acked,
        keep_checkpoint: r.keep_checkpoint,
        ckpt_held: r.ckpt_held,
        ckpt_on_log: r.ckpt_on_log,
        recreate: None,
        handoffs: false,
        handoff_advisory: r.handoff_advisory,
        split_adopt: false,
        split_store: false,
        answer_fenced: r.answer_fenced,
        idle: false,
        catch_up_idle: r.catch_up_idle,
        rank_held: r.rank_held,
        told: false,
        refuse_unheld: r.refuse_unheld,
    }
}

fn run_told(r: Rules, owners: usize, len: usize) -> CheckResult {
    let mut m = owned(r, false, owners, len, false, false, false);
    m.told = true;
    check_safety(&m)
}

/// `owners` take over in turn, giving out at most `len` sequence numbers, any of them a
/// checkpoint, while each node's retention takes its oldest entries.
fn run_ckpts(r: Rules, owners: usize, len: usize) -> CheckResult {
    let mut m = owned(r, false, owners, len, false, false, false);
    (m.retention, m.ckpts) = (true, true);
    check_safety(&m)
}

/// `owners` take over in turn, giving out at most `len` sequence numbers, any of them a
/// checkpoint; the stream is deleted, and the owners above the first (`recreate`'s floor)
/// claim it again once the delete is acknowledged.
fn run_ckpts_recreate(r: Rules, owners: usize, len: usize) -> CheckResult {
    let mut m = owned(r, true, owners, len, false, false, false);
    (m.ckpts, m.recreate) = (true, Some(1));
    check_safety(&m)
}

/// `owners` take over in turn, giving out at most `len` sequence numbers, any of them a
/// handoff to a successor that never comes.
fn run_handoffs(r: Rules, owners: usize, len: usize) -> CheckResult {
    let mut m = owned(r, false, owners, len, false, false, false);
    m.handoffs = true;
    check_safety(&m)
}

/// `owners` take over in turn, giving out at most `len` sequence numbers, and a reader reads
/// any node.
fn run_reads(r: Rules, owners: usize, len: usize) -> CheckResult {
    let mut m = owned(r, false, owners, len, false, false, false);
    m.reads = true;
    check_safety(&m)
}

/// `owners` take over in turn, giving out at most `len` sequence numbers, a reader reads any
/// node, and the newest owner goes idle (`Quiet`).
fn run_idle(r: Rules, owners: usize, len: usize) -> CheckResult {
    let mut m = owned(r, false, owners, len, false, false, false);
    (m.reads, m.idle) = (true, true);
    check_safety(&m)
}

/// `ALL` with the rules `f` turns off.
fn off(f: fn(&mut Rules)) -> Rules {
    let mut r = ALL;
    f(&mut r);
    r
}

// ---------------------------------------------------------------------------
// OwnedLists: an owned stream's batches while the list of nodes changes
// ---------------------------------------------------------------------------
//
// Found by the Jepsen suite (`owned` under `membership`, run 48233758237): acknowledged entries
// on no node once the list had shrunk and grown, though the owners' log went on past them.
// Five nodes, the stream on three of them by the list (`Node::holds`); one owner log of `len`
// entries (its epochs are `OwnedStreams`'): what each node's store holds of it, what its store
// holds as gone, whether its copy took the log, and how far it says it holds it (`held_copy`).
// - `Append(S)` (`Owner::append`): the next entry, stored by the stream's nodes in `S`, which
//   take the log; one whose held reaches it says it holds it.
// - `CatchUp(n, m)` (`Owner::sync`, of a takeover, an append or a tell): node `n`, behind, takes
//   the log and its next entry from node `m`, the one that answers the fetch (the owner's source,
//   any of the stream's nodes by an owner's stale view; before an earlier change's review, also the node a
//   source the list left out passed the fetch to, which `rpc` no longer does for an owner log):
//   `m`'s batch; or, `m` answering with none there, its gap taken as retention's
//   (`Control::Own`'s `gone`): `n` holds as gone every entry from where it holds the log up
//   to `m`'s next batch, or to the log's end with none (`Store::gone_below`). A catch-up cut
//   off after its gone and before the next batch is this step and no next one.
// - `Trim(n)` (retention, `Store::trim`): `n` forgets its oldest batch and all below it, which
//   ages them (each node's retention would take them in time): `AckKept` does not count them.
// - `Tell(n)` (`Control::Own` with a takeover's new log, `Copy::accept`): `n` counts what it
//   holds afresh (its held cache was of the old log).
// - `Repair(n)` (`Node::repair_pass`): `n` takes the batches the stream's other nodes hold that
//   it lacks and does not hold as gone.
// - `List(on)` (`Node::adopt_list`, at every node at once): the stream on three others. Each
//   node keeps the lists it went by since it last settled (`PlacementFile::since`), and is
//   unsettled. Given only while `gate` holds (`leader0-node place`, the controller's Settle).
// - `Settle(n)` (`Node::hand_off`, after a `Node::repair_pass` with every peer followed and no
//   error: `Node::pull_copies`, then `Node::record_handed_off`): `n` takes every batch any node holds that it lacks; of a stream
//   it holds some of and is new to since it last settled, it takes the copies of a majority of
//   the stream's nodes by each of those lists (any two: the third may be down; `Node::
//   pull_copies`), and goes by the list it goes by alone.
// - `Takeover(S)` (`Owner::takeover`, of a majority `S` of the stream's nodes, the third down:
//   an earlier change): the owner starts at the best copy's held (`best`, the largest of `S`'s `said`); a
//   node with no copy hands over none (held 0); at any time, the move under way or not.
// - `Release(n)` (`Node::hand_off_stream`): a node the list left out asks each of the stream's
//   nodes what it lacks of the batches it holds (`Control::Lacks`, `Store::has`: a batch, or a
//   range held as gone, is had), hands those over, and gives the stream up (`Store::release`:
//   its batches and gone ranges go).
//
// Invariants: `AckKept` (an acknowledged entry is stored on some node), `HeldStored` (what a
// node says it holds of the log it stores, or holds as gone: the owner's majority is of these
// words) and `OwnerKeeps` (a takeover starts past every acknowledged entry retention did not
// age, and once the move is over past every acknowledged entry: else its owner numbers over
// them). Rules, a switch each, each off fails:
// - `release_forgets`: a node that gives the stream up forgets its copy but its fence
//   (`LocalNode::released`). Off, as built: its copy and held cache say it holds the log, and
//   back on a list an owner takes it as the best copy and as a source (`HeldStored`).
// - `source_says`: a node answers an owner's fetch at a number it neither holds nor holds as
//   gone with a refusal (`serve_control`'s `FetchLog`). Off, as built: with the batches past it,
//   which the owner takes for retention's gap; the node caught up then has the entry for a
//   hand-off by its gone range, and the last holder gives it up (`AckKept`).
// - `whole_range`: the refusal is of any number from the fetch's to the end of what the owner
//   takes as gone (`m`'s next batch, or the end the fetch names: `FetchLog`'s `end`), not of
//   the fetch's number alone. Off (an earlier change's first version): a node holding 0 as gone (its
//   retention's) and nothing at 1 answers a fetch at 0 with none, the node caught up holds 1
//   as gone, and the holders of 1 give it up (`AckKept`).
// - `handoff_copy`: a node that took the log hands its copy over after the batches
//   (`Node::hand_off_stream`: `Control::Own` at its log's epoch, with no batch), so the node it
//   hands to says it holds what it took. Off, as built: a node that got the stream by hand-off
//   alone has no copy and says 0; with the node the list kept down, a takeover of two such
//   nodes starts at 0 (`OwnerKeeps`).
// - `handoff_gone`: the copy carries how far the node holds the log (`Own`'s `gone`, as a
//   catch-up's: what the node handed to lacks below it went with the giver's retention). Off: a
//   batch retention took at the giver, at both givers, leaves the node handed to saying it
//   holds the log only to there, below acknowledged entries it holds past it (`OwnerKeeps`).
//
// - `gained_refuses`: a node new to the stream since it last settled (not one of its
//   nodes by one of the lists it went by since) refuses a promise (`Node::owned_control`). Off,
//   as built: the list moves the stream to nodes that hold none of it yet, or repair's batches
//   with no copy, and a takeover of them with the one node the list kept down starts at 0.
// - `settle_pulls`: a settle takes the copies of the stream's earlier nodes (above). Off: a
//   node new to the stream that settled says 0 of the batches repair brought it.
//   (A node that stays takes them too: owned_settle.rs. With three
//   copies before and after, as here, a claim meets a node that has the log without that.)
// - `walk` (`Node::pull_copies`'s guard): a settle looks through its streams for those whose
//   nodes changed only while it went by a list other than the one it goes by since it last settled
//   (`since` not empty); with none, no stream is new to it, and the walk of every stream's
//   frontier (~1.3 s under the store's lock at 1M streams) is skipped. `Walk::Never`, the
//   guard's condition off (no walk at all): as `settle_pulls` off.
// A node keeps every list since it last settled, as the code does. With `gate` it needs no more
// than the one before: kept that way, `MC_owned_lists_one_down` held (116,639 states, length
// 1), so no switch for it.
// - `gate`: a list is given only once every node but so many has settled under the one before
//   and given up every stream it left them out of (`Some(1)`: the one the controller replaces).
//   Ungated (`None`): a node that settled off the stream's list retires a list it never read,
//   and pulls the next from nodes that never caught up (`OwnerKeeps`). Lists given at any time
//   would need a takeover to read a majority of every list not yet retired (RAMBO's
//   reconfiguration): not done (spec/README.md, Not verified).
//
// Not checked: an entry retention took on every node of a stream while it moves. A node new
// to the stream that holds none of it knows nothing of it to pull (`settle_pulls` pulls a
// stream the node holds some of), and a takeover before the move is over may number from 0
// again; nothing acknowledged is lost (all of it went), and once the move is over the
// hand-off's copy carries the numbering (`handoff_gone`).

const L_NODES: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct LNode {
    /// The log's entries the node's store holds, and those it holds as gone (bits).
    stored: u8,
    went: u8,
    /// Its copy took the owner's log (else it names none: one a hand-off gave batches to).
    told: bool,
    /// How far it says it holds the log.
    said: u8,
    /// It has settled under the list it goes by (`Settle`), and the lists it went by since it
    /// last settled, that one's and the one it goes by included (bits of `L_LISTS`).
    settled: bool,
    lists: u16,
}

/// The lists that put the stream on three of the five nodes (bits of nodes), one bit each in
/// `LNode::lists`.
const L_LISTS: [u8; 10] = [
    0b00111, 0b01011, 0b01101, 0b01110, 0b10011, 0b10101, 0b10110, 0b11001, 0b11010, 0b11100,
];

fn list_bit(on: u8) -> u16 {
    1 << L_LISTS
        .iter()
        .position(|&l| l == on)
        .expect("three of five")
}

/// The lists of `lists` (bits of `L_LISTS`).
fn lists_of(lists: u16) -> impl Iterator<Item = u8> {
    (0..L_LISTS.len())
        .filter(move |i| lists & (1 << i) != 0)
        .map(|i| L_LISTS[i])
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct LState {
    nodes: [LNode; L_NODES],
    /// The stream's nodes by the list (bits), the entries given out, those acknowledged, and
    /// those retention aged (bits).
    on: u8,
    len: u8,
    acked: u8,
    aged: u8,
    /// A takeover started below an acknowledged entry.
    under: bool,
}

struct OwnedLists {
    len: usize,
    release_forgets: bool,
    source_says: bool,
    whole_range: bool,
    handoff_copy: bool,
    handoff_gone: bool,
    gained_refuses: bool,
    settle_pulls: bool,
    walk: Walk,
    gate: Option<usize>,
}

/// When a settle looks through the node's streams for those it is new to (`OwnedLists::walk`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Walk {
    /// While it went by another list since it last settled (`Node::pull_copies`).
    Since,
    Never,
}

impl OwnedLists {
    /// A node that took the log says it holds it as far as it holds it without a gap, from
    /// where it said so (`owned::Copy::held`, from its held cache).
    fn extend(c: &mut LNode, len: u8) {
        while c.told && c.said < len && (c.stored | c.went) & (1 << c.said) != 0 {
            c.said += 1;
        }
    }

    /// Each entry a majority of the stream's nodes says it holds is acknowledged.
    fn ack(s: &mut LState) {
        for k in 0..s.len {
            let says = (0..L_NODES).filter(|&n| s.on & (1 << n) != 0 && s.nodes[n].said > k);
            if says.count() >= 2 {
                s.acked |= 1 << k;
            }
        }
    }

    fn push(s: LState, out: &mut Vec<LState>) {
        let mut s = s;
        for n in 0..L_NODES {
            Self::extend(&mut s.nodes[n], s.len);
        }
        Self::ack(&mut s);
        out.push(s);
    }
}

impl Model for OwnedLists {
    type State = LState;

    // every action and invariant is the same of any node: states that differ by which node is
    // which are one
    fn canonicalize(&self, mut s: LState) -> LState {
        // (sorted by all but `lists`, which name nodes: renamed after)
        let key = |i: usize| {
            let c = s.nodes[i];
            let mine = lists_of(c.lists).all(|l| l & (1 << i) != 0);
            (
                s.on & (1 << i) != 0,
                c.stored,
                c.went,
                c.told,
                c.said,
                c.settled,
                mine,
            )
        };
        let mut order: [usize; L_NODES] = std::array::from_fn(|i| i);
        order.sort_by_key(|&i| key(i));
        let rename = |bits: u8| {
            (0..L_NODES)
                .filter(|&j| bits & (1 << order[j]) != 0)
                .fold(0u8, |a, j| a | 1 << j)
        };
        let old = s;
        s.on = rename(old.on);
        for (j, &i) in order.iter().enumerate() {
            s.nodes[j] = old.nodes[i];
            s.nodes[j].lists = lists_of(old.nodes[i].lists).fold(0, |a, l| a | list_bit(rename(l)));
        }
        s
    }

    fn init(&self) -> Vec<LState> {
        let mut s = LState {
            on: 0b00111,
            ..Default::default()
        };
        for c in &mut s.nodes {
            (c.settled, c.lists) = (true, list_bit(s.on));
        }
        vec![s]
    }

    fn next(&self, s: &LState, out: &mut Vec<LState>) {
        let on = |n: usize| s.on & (1 << n) != 0;
        // Append(S)
        if (s.len as usize) < self.len {
            for sub in 1..(1u8 << L_NODES) {
                if sub & !s.on != 0 {
                    continue;
                }
                let mut ns = *s;
                ns.len += 1;
                for n in (0..L_NODES).filter(|&n| sub & (1 << n) != 0) {
                    ns.nodes[n].stored |= 1 << s.len;
                    ns.nodes[n].told = true;
                }
                Self::push(ns, out);
            }
        }
        for n in (0..L_NODES).filter(|&n| on(n)) {
            let c = s.nodes[n];
            // Tell(n): a new log, counted afresh
            if !c.told || c.said > 0 {
                let mut ns = *s;
                (ns.nodes[n].told, ns.nodes[n].said) = (true, 0);
                Self::push(ns, out);
            }
            // CatchUp(n, m)
            if c.told && c.said < s.len {
                let bit = 1 << c.said;
                for m in (0..L_NODES).filter(|&m| on(m)) {
                    let src = s.nodes[m];
                    let mut ns = *s;
                    // (gone: up to `m`'s next batch, or the log's end)
                    let first = (c.said..s.len).find(|k| src.stored & (1 << k) != 0);
                    let gone = (1u8 << first.unwrap_or(s.len)) - bit;
                    let vouched = match self.whole_range {
                        true => src.went & gone == gone,
                        false => src.went & bit != 0,
                    };
                    if src.stored & bit != 0 {
                        ns.nodes[n].stored |= bit;
                    } else if !self.source_says || vouched {
                        ns.nodes[n].went |= gone;
                    } else {
                        continue;
                    }
                    Self::push(ns, out);
                }
            }
            // Trim(n)
            if c.stored != 0 {
                let below = (1u8 << c.stored.trailing_zeros()) * 2 - 1;
                let mut ns = *s;
                ns.nodes[n].stored &= !below;
                ns.nodes[n].went |= below;
                ns.aged |= below;
                Self::push(ns, out);
            }
            // Repair(n)
            let others = (0..L_NODES).filter(|&m| m != n && on(m));
            let take = others.fold(0, |a, m| a | s.nodes[m].stored) & !c.went & !c.stored;
            if take != 0 {
                let mut ns = *s;
                ns.nodes[n].stored |= take;
                Self::push(ns, out);
            }
        }
        // List(on)
        // (`gate`: taken only once all nodes but so many have settled under the list it goes by
        // and given up every stream it left them out of)
        let quiet =
            |n: usize| s.nodes[n].settled && (on(n) || s.nodes[n].stored | s.nodes[n].went == 0);
        let loud = (0..L_NODES).filter(|&n| !quiet(n)).count();
        for to in 0..(1u8 << L_NODES) {
            if to.count_ones() == 3 && to != s.on && self.gate.is_none_or(|g| loud <= g) {
                let mut ns = *s;
                ns.on = to;
                for c in &mut ns.nodes {
                    (c.settled, c.lists) = (false, c.lists | list_bit(to));
                }
                Self::push(ns, out);
            }
        }
        // Settle(n): every node followed (repair), and, of the stream's nodes by each list it
        // went by since it last settled, a majority's copies taken (any two: the third may be
        // down)
        let all = s.nodes.iter().fold(0, |a, c| a | c.stored);
        let gained = |n: usize| lists_of(s.nodes[n].lists).any(|l| l & (1 << n) == 0);
        for n in (0..L_NODES).filter(|&n| !s.nodes[n].settled) {
            let mut picks: Vec<u8> = vec![0];
            for l in lists_of(s.nodes[n].lists) {
                let pairs = (0..L_NODES)
                    .filter(|&m| l & (1 << m) != 0)
                    .map(|m| l & !(1 << m));
                let pairs: Vec<u8> = pairs.collect();
                picks = picks
                    .iter()
                    .flat_map(|&p| pairs.iter().map(move |&q| p | q))
                    .collect();
            }
            picks.sort();
            picks.dedup();
            for from in picks {
                let mut ns = *s;
                let d = &mut ns.nodes[n];
                if on(n) {
                    d.stored |= all & !d.went;
                    // (of a stream it holds some of, batches or gone: one it holds none of it
                    // knows nothing of)
                    let knows = d.stored | d.went != 0 && gained(n);
                    // (the walk: only while it went by another list since it settled)
                    let walks = match self.walk {
                        Walk::Since => s.nodes[n].lists != list_bit(s.on),
                        Walk::Never => false,
                    };
                    let pulls =
                        |m: &usize| self.settle_pulls && walks && knows && from & (1 << m) != 0;
                    for m in (0..L_NODES).filter(pulls) {
                        let c = s.nodes[m];
                        if c.told {
                            d.went |= c.went & !d.stored;
                            d.told = true;
                        }
                    }
                }
                (d.settled, d.lists) = (true, list_bit(s.on));
                Self::push(ns, out);
            }
        }
        // Takeover(S): a majority of the stream's nodes, the third down; a node new to the
        // stream since the list it last settled under refuses
        let refuses = |n: usize| self.gained_refuses && gained(n);
        let nodes: Vec<usize> = (0..L_NODES).filter(|&n| on(n) && !refuses(n)).collect();
        for (i, &a) in nodes.iter().enumerate() {
            for &b in &nodes[i + 1..] {
                let start = s.nodes[a].said.max(s.nodes[b].said);
                let moved = (0..L_NODES).all(|n| on(n) || s.nodes[n].stored | s.nodes[n].went == 0);
                let kept = if moved { s.acked } else { s.acked & !s.aged };
                if kept >> start != 0 {
                    let mut ns = *s;
                    ns.under = true;
                    out.push(ns);
                }
            }
        }
        // Release(n)
        for n in (0..L_NODES).filter(|&n| !on(n)) {
            let c = s.nodes[n];
            if c.stored | c.went == 0 && (!self.release_forgets || !c.told) {
                continue;
            }
            let mut ns = *s;
            for m in (0..L_NODES).filter(|&m| on(m)) {
                let d = &mut ns.nodes[m];
                d.stored |= c.stored & !(d.stored | d.went);
                // (its copy: the log, and what of it went here)
                if self.handoff_copy && c.told {
                    if self.handoff_gone {
                        d.went |= c.went & !d.stored;
                    }
                    d.told = true;
                }
            }
            let d = &mut ns.nodes[n];
            (d.stored, d.went) = (0, 0);
            if self.release_forgets {
                (d.told, d.said) = (false, 0);
            }
            Self::push(ns, out);
        }
    }

    fn check_inv(&self, s: &LState, _: bool) -> Result<(), &'static str> {
        if s.under {
            return Err("OwnerKeeps");
        }
        for k in 0..s.len {
            let stored = s.nodes.iter().any(|c| c.stored & (1 << k) != 0);
            if s.acked & !s.aged & (1 << k) != 0 && !stored {
                return Err("AckKept");
            }
        }
        for c in &s.nodes {
            let holds = c.stored | c.went;
            if (0..c.said).any(|k| holds & (1 << k) == 0) {
                return Err("HeldStored");
            }
        }
        Ok(())
    }
}

/// Every rule at the owner log's length `len`, gated as the controller gives lists.
fn lists_all(len: usize) -> OwnedLists {
    OwnedLists {
        len,
        release_forgets: true,
        source_says: true,
        whole_range: true,
        handoff_copy: true,
        handoff_gone: true,
        gained_refuses: true,
        settle_pulls: true,
        walk: Walk::Since,
        gate: Some(0),
    }
}

/// Every rule of a takeover while the stream moves: `gained_refuses`, `settle_pulls`.
const ALL_MOVES: (bool, bool) = (true, true);

fn run_lists(
    len: usize,
    release_forgets: bool,
    (source_says, whole_range): (bool, bool),
    (handoff_copy, handoff_gone): (bool, bool),
    (gained_refuses, settle_pulls): (bool, bool),
    gate: Option<usize>,
) -> CheckResult {
    check_safety(&OwnedLists {
        len,
        release_forgets,
        source_says,
        whole_range,
        handoff_copy,
        handoff_gone,
        gained_refuses,
        settle_pulls,
        walk: Walk::Since,
        gate,
    })
}

// ---------------------------------------------------------------------------
// OwnedCopies: an owned stream's majority while its number of copies changes
// ---------------------------------------------------------------------------
//
// The operator raises `target_copies`: the stream goes from three of the five nodes to all
// five. One owner log; owners of epochs 1.. (`OwnedStreams`' rules on: a
// promise fences, an owner takes the best copy by the epoch of the log it took, then its
// length). What each node holds: its fence, the log it took (the epoch of each entry), that
// log's owner epoch, and the lists it went by since it last settled.
// - `ChangeCopies` (`Node::adopt_list` of a list with other `copies`, at every node at once,
//   gated as the controller gives lists: every node settled under the one before): the stream
//   on five nodes. A node the list adds is new to the stream (`gained`).
// - `Begin(o)` (`Coordinator::takeover`'s `Control::Nodes`): the owner reads how many nodes the stream has
//   from one node, and keeps a majority of that number as `need`.
// - `Promise(o, n)` (`owned::Copy::promise`, by `Node::owned_control`): a node of the stream not
//   new to it (OwnedLists rule `gained_refuses`) raises its fence to the epoch and hands over
//   its copy, and the lists it went by since it settled (`ControlResp::Copy`'s `lists`).
// - `Own(o, S)` (`Owner::takeover`'s `sync`): with the promises it needs, the owner writes the
//   best copy as its log to the nodes `S` (any of them: the others down or cut off); each node
//   of the stream not fenced above the epoch takes it (`owned::Copy::accept`). It owns once
//   the nodes it needs took it, and tries again otherwise.
// - `Append(o, S)` (`Owner::append`): the owner's next entry, sent with its log to the nodes `S`;
//   acknowledged if the nodes that took it are what it needs; else its outcome is unknown and
//   the owner appends nothing more (its client claims again).
// - `Settle(n)` (`Node::pull_copies`, then the node goes by its list alone): a node new to the
//   stream takes the best copy of a majority of the stream's nodes by each list since it
//   settled, as an owner's `Own` at that log's epoch: the fence it takes is that epoch, never a
//   promise's (a takeover that promised and wrote nothing yet fences it at nothing).
//
// Invariant `NoLostAck`: an owner that owns holds, at its number, every entry an older owner
// acknowledged, and no entry is acknowledged at a number another one was.
//
// Its rule, a switch:
// - `joint`: what an owner needs is a majority of each list any node that answered the request
//   went by since it last settled (`Owner::quorum`), beside the number read at the takeover.
//   Off, as built: the number read at the takeover, from any nodes. Raised from three to five,
//   a takeover at the old number promised by two (`MC_owned_copies_fixed_need`), or a newer
//   takeover of three of the five, and the old owner acknowledged by the two added nodes: two
//   quorums that share no node.
// And the code's step-down, which `step_down` turns off with it for the code as built: a node
// that answers fenced is a newer owner's, and an append it fenced is not acknowledged
// (`Owner::append`). Not a rule (`joint` alone keeps `NoLostAck`, and the step-down alone does
// not: cut off from the nodes that fence it, the old owner hears none of them,
// `MC_owned_copies_step_down_only`).
// - `promises_joint`: the takeover's promises are a majority of each list its sync's answers
//   name too. Off (the first version of `joint`, which counted the sync alone): an owner
//   promised by two of the three syncs once the copies are five, the nodes settled (the added
//   ones pull a copy, whose fence is its log's epoch, never a promise's), and an older owner
//   acknowledged by the third and the two added owns without that entry
//   (`MC_owned_copies_sync_alone`).
//
// Not here: the copies lowered, and lists that reach nodes at different times. A node the
// list leaves out hands its copy and batches off before it gives the stream up (OwnedLists'
// `Release`, `handoff_copy`), which this model does not take; the code's rule is the same
// either way. `OwnedSkew` and `OwnedChain` (crates/models/src/owned_skew.rs, spec/OWNED.md)
// model per-node list delivery, shrink, intermediate-list omission, handoff overlap and a
// crash before settlement; this model remains the C1 raise case.

const C_NODES: usize = 5;
const C_LEN: usize = 2;
const C_OWNERS: usize = 2;
/// The stream's nodes by each list (bits of nodes): three copies, and five.
const C_LISTS: [u8; 2] = [0b00111, 0b11111];

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct CNode {
    fence: u8,
    /// The epoch of the owner that wrote each entry of the log it took, its length, and the
    /// epoch of that log's owner.
    log: [u8; C_LEN],
    len: u8,
    log_epoch: u8,
    /// The lists (bits of `C_LISTS`) it went by since it last settled, before the one it goes
    /// by (`PlacementFile::since`).
    since: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct COwner {
    /// 0: not started, 1: taking over, 2: owning, 3: stopped (an outcome not known).
    phase: u8,
    need: u8,
    promised: u8,
    /// The lists the nodes promising it said (bits of `C_LISTS`).
    lists: u8,
    /// The best copy it was handed, ranked by (log epoch, length); then its log.
    log: [u8; C_LEN],
    len: u8,
    rank: (u8, u8),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct CState {
    nodes: [CNode; C_NODES],
    owners: [COwner; C_OWNERS],
    /// The list the nodes go by (an index of `C_LISTS`).
    cur: u8,
    /// The entry acknowledged at each number (its writer's epoch; 0: none), and the epoch of
    /// the owner that acknowledged it first.
    acked: [u8; C_LEN],
    acked_by: [u8; C_LEN],
    reused: bool,
}

struct OwnedCopies {
    joint: bool,
    /// With `joint`: the takeover's promises too are a majority of each list its sync's
    /// answers named (off: the sync's acceptances alone are).
    promises_joint: bool,
    step_down: bool,
    len: usize,
}

impl OwnedCopies {
    fn holds(s: &CState, n: usize) -> bool {
        C_LISTS[s.cur as usize] & (1 << n) != 0
    }

    /// The lists node `n` says it goes by: its own and those since it settled.
    fn said(s: &CState, n: usize) -> u8 {
        s.nodes[n].since | 1 << s.cur
    }

    /// New to the stream since it last settled: not one of its nodes by a list since.
    fn gained(s: &CState, n: usize) -> bool {
        Self::holds(s, n)
            && (0..C_LISTS.len())
                .any(|l| s.nodes[n].since & (1 << l) != 0 && C_LISTS[l] & (1 << n) == 0)
    }

    /// The nodes `took` are what an owner needs: `need` of them, and with `joint` a majority
    /// of each list of `lists`.
    fn enough(&self, took: u8, need: u8, lists: u8) -> bool {
        let majority = |of: u8| (took & of).count_ones() * 2 > of.count_ones();
        took.count_ones() >= need as u32
            && (!self.joint
                || (0..C_LISTS.len())
                    .filter(|l| lists & (1 << l) != 0)
                    .all(|l| majority(C_LISTS[l])))
    }

    /// Owner `o` sends `log` (of length `len`) to the nodes of `to`: those of the stream it
    /// does not fence above the epoch take it. The nodes that took it, the lists the nodes
    /// that answered said, and whether one answered fenced.
    fn send(s: &mut CState, o: usize, to: u8, log: [u8; C_LEN], len: u8) -> (u8, u8, bool) {
        let epoch = o as u8 + 1;
        let (mut took, mut lists, mut fenced) = (0, 0, false);
        let held = C_LISTS[s.cur as usize];
        for n in (0..C_NODES).filter(|&n| to & held & (1 << n) != 0) {
            lists |= Self::said(s, n);
            let c = &mut s.nodes[n];
            if c.fence > epoch {
                fenced = true;
                continue;
            }
            (c.log, c.len, c.log_epoch, c.fence) = (log, len, epoch, epoch);
            took |= 1 << n;
        }
        (took, lists, fenced)
    }
}

impl Model for OwnedCopies {
    type State = CState;

    fn init(&self) -> Vec<CState> {
        vec![CState::default()]
    }

    /// The three nodes of both lists are alike, and so are the two the raise adds: each group
    /// in order of its nodes' state (and which owners each promised).
    fn canonicalize(&self, s: CState) -> CState {
        let mut t = s;
        let mut to = [0usize; C_NODES];
        for group in [0..3, 3..C_NODES] {
            let mut by: Vec<usize> = group.clone().collect();
            let promised = |n: usize| s.owners.map(|o| o.promised >> n & 1);
            by.sort_by_key(|&n| (s.nodes[n], promised(n)));
            for (k, &n) in group.zip(&by) {
                (t.nodes[k], to[n]) = (s.nodes[n], k);
            }
        }
        for (w, o) in t.owners.iter_mut().zip(&s.owners) {
            w.promised = (0..C_NODES)
                .filter(|&n| o.promised >> n & 1 != 0)
                .fold(0, |m, n| m | 1 << to[n]);
        }
        t
    }

    fn next(&self, s: &CState, out: &mut Vec<CState>) {
        let settled = s.nodes.iter().all(|c| c.since == 0);
        if s.cur == 0 && settled {
            let mut t = *s;
            for c in &mut t.nodes {
                c.since |= 1 << s.cur;
            }
            t.cur = 1;
            out.push(t);
        }
        for n in (0..C_NODES).filter(|&n| s.nodes[n].since != 0) {
            if !Self::gained(s, n) {
                let mut t = *s;
                t.nodes[n].since = 0;
                out.push(t);
                continue;
            }
            // the copies of a majority of each list since (this node's own counted)
            for from in 1u8..1 << C_NODES {
                let lists = s.nodes[n].since;
                let majority =
                    |l: usize| (from & C_LISTS[l]).count_ones() * 2 > C_LISTS[l].count_ones();
                if !(0..C_LISTS.len())
                    .filter(|l| lists & (1 << l) != 0)
                    .all(majority)
                {
                    continue;
                }
                let best = (0..C_NODES)
                    .filter(|&m| from & (1 << m) != 0 && s.nodes[m].log_epoch > 0)
                    .max_by_key(|&m| (s.nodes[m].log_epoch, s.nodes[m].len));
                let mut t = *s;
                if let Some(b) = best {
                    let b = s.nodes[b];
                    let c = &mut t.nodes[n];
                    if b.log_epoch >= c.fence {
                        (c.log, c.len, c.log_epoch, c.fence) =
                            (b.log, b.len, b.log_epoch, b.log_epoch);
                    }
                }
                t.nodes[n].since = 0;
                out.push(t);
            }
        }
        for o in 0..C_OWNERS {
            let epoch = o as u8 + 1;
            let ow = s.owners[o];
            match ow.phase {
                0 => {
                    let mut t = *s;
                    let nodes = C_LISTS[s.cur as usize].count_ones() as u8;
                    (t.owners[o].phase, t.owners[o].need) = (1, nodes / 2 + 1);
                    out.push(t);
                }
                1 => {
                    for n in 0..C_NODES {
                        let c = s.nodes[n];
                        if ow.promised & (1 << n) != 0
                            || !Self::holds(s, n)
                            || Self::gained(s, n)
                            || c.fence >= epoch
                        {
                            continue;
                        }
                        let mut t = *s;
                        t.nodes[n].fence = epoch;
                        let w = &mut t.owners[o];
                        w.promised |= 1 << n;
                        w.lists |= Self::said(s, n);
                        if c.log_epoch > 0 && (c.log_epoch, c.len) > w.rank {
                            (w.log, w.len, w.rank) = (c.log, c.len, (c.log_epoch, c.len));
                        }
                        out.push(t);
                    }
                    if !self.enough(ow.promised, ow.need, ow.lists) {
                        continue;
                    }
                    for to in 1u8..1 << C_NODES {
                        let mut t = *s;
                        let (took, lists, _) = Self::send(&mut t, o, to, ow.log, ow.len);
                        // (and the promises a majority of each list the sync's answers said:
                        // one that changed since the promises names nodes that promised nothing)
                        let lists = ow.lists | lists;
                        let promised = match self.promises_joint {
                            true => self.enough(ow.promised, ow.need, lists),
                            false => true,
                        };
                        if self.enough(took, ow.need, lists) && promised {
                            t.owners[o].phase = 2;
                        }
                        out.push(t);
                    }
                }
                2 if (ow.len as usize) < self.len => {
                    let mut log = ow.log;
                    log[ow.len as usize] = epoch;
                    for to in 1u8..1 << C_NODES {
                        let mut t = *s;
                        let (took, lists, fenced) = Self::send(&mut t, o, to, log, ow.len + 1);
                        let acked = self.enough(took, ow.need, if self.joint { lists } else { 0 })
                            && !(self.step_down && fenced);
                        if !acked {
                            t.owners[o].phase = 3;
                            out.push(t);
                            continue;
                        }
                        let acks = t.acked.iter_mut().zip(&mut t.acked_by).zip(log);
                        for ((a, by), e) in acks.take(ow.len as usize + 1) {
                            match *a {
                                0 => (*a, *by) = (e, epoch),
                                x if x != e => t.reused = true,
                                _ => {}
                            }
                        }
                        (t.owners[o].log, t.owners[o].len) = (log, ow.len + 1);
                        out.push(t);
                    }
                }
                _ => {}
            }
        }
    }

    fn check_inv(&self, s: &CState, _: bool) -> Result<(), &'static str> {
        if s.reused {
            return Err("NoLostAck");
        }
        for (o, w) in s.owners.iter().enumerate().filter(|w| w.1.phase >= 2) {
            let epoch = o as u8 + 1;
            for k in (0..C_LEN).filter(|&k| s.acked[k] != 0 && s.acked_by[k] < epoch) {
                if w.len as usize <= k || w.log[k] != s.acked[k] {
                    return Err("NoLostAck");
                }
            }
        }
        Ok(())
    }
}

/// An owned stream while its copies are raised, at the owner log's length `len`.
fn run_copies(joint: bool, step_down: bool, len: usize) -> CheckResult {
    check_safety(&OwnedCopies {
        joint,
        promises_joint: true,
        step_down,
        len,
    })
}

// ============================================================================
// OwnedClockAhead
// ============================================================================

/// `OwnedClockAhead`: an owner's epoch is its claim's, the clock in nanoseconds (`Client::own`,
/// clients/rust/src/owned.rs), and a node refuses a claim below its fence (`Copy::promise`:
/// `Refused::Fenced(fence)`). A takeover is a claim of a newer owner over an older one, the
/// later claim winning; but an owner whose clock ran ahead by more than the bound fenced the
/// nodes at an epoch no clock reading of the claimant after it reaches, and every claim of
/// the later owner (a restart, a failover) was refused for as long as the clock was behind.
///
/// Three nodes. The owner `A` of epoch 2, whose clock is ahead, has been promised by any of
/// them (`AheadPromised(n)`: the claim of `A` that reached node `n`, which raised its fence).
/// The claimant `B` reads its clock: epoch 1, below every reading it can take again; it claims
/// at each node in turn (`Claim(n)`: `Copy::promise` through the owner's node) and owns once a
/// majority promised (`Own`).
/// - `Reclaim` (rule `past_fence`, `Client::own`): refused `Fenced(f)`, the claimant claims
///   again at `max(clock, f + 1)`: epoch 3, above every fence a refusal named. Off, it claims
///   at its clock's epoch again (1). The code claims again once; the model lets it while it is
///   refused, which only helps it (here a second refusal names no fence above epoch 3).
///   Whoever the fence is of: a node refuses a claim at or below its fence, so every refusal
///   names a fence at or above the epoch claimed, and a claimant that was refused by an owner
///   that claimed at the same moment takes the stream from it. Not modelled: two claimants
///   that both claim again on every fence (they take turns; an application re-claims on
///   `Reclaim`, not on being superseded).
///
/// Invariants: `PromiseAboveFence` (a node promises only a claim at or above its fence: the
/// node's refusal stays the fence, the rule adds nothing a node takes). Liveness
/// `OwnerResumes` (`<>[]owns`): the claimant owns, under weak fairness of its claims and of the
/// re-claim.
struct OwnedClockAhead {
    past_fence: bool,
    /// Nodes at most: how many hold `A`'s fence (a majority of them in some runs).
    nodes: usize,
}

const CA_AHEAD: u8 = 2;
const CA_CLOCK: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct CaState {
    /// Each node's fence.
    fence: [u8; NODES],
    /// `B`'s claim's epoch, the nodes whose promise it holds (a bit each), the nodes it has
    /// asked at this epoch, and the newest fence a refusal named (0: none).
    epoch: u8,
    promised: u8,
    asked: u8,
    refused_at: u8,
    owns: bool,
}

const CA_CLAIM: u64 = 1;
const CA_RECLAIM: u64 = 1 << 1;
const CA_OWN: u64 = 1 << 2;

impl OwnedClockAhead {
    fn steps(&self, s: &CaState, out: &mut Vec<(CaState, u64)>) {
        // AheadPromised(n): the claim of A, whose clock is ahead, reaches node n
        for n in 0..self.nodes {
            if s.fence[n] < CA_AHEAD {
                let mut ns = *s;
                ns.fence[n] = CA_AHEAD;
                out.push((ns, 0));
            }
        }
        if s.owns {
            return;
        }
        // Claim(n) (`Copy::promise`): a claim at or above the fence is promised, and raises it;
        // below, refused, naming the fence (`Refused::Fenced`)
        for n in 0..self.nodes {
            if s.asked & (1 << n) != 0 {
                continue;
            }
            let mut ns = *s;
            ns.asked |= 1 << n;
            if s.epoch >= s.fence[n] {
                ns.fence[n] = s.epoch;
                ns.promised |= 1 << n;
            } else {
                ns.refused_at = ns.refused_at.max(s.fence[n]);
            }
            out.push((ns, CA_CLAIM));
        }
        // Reclaim (`Client::own`): refused, a claim again at `max(clock, f + 1)`, once
        if s.refused_at > 0 && s.epoch <= s.refused_at {
            let mut ns = *s;
            ns.epoch = match self.past_fence {
                true => CA_CLOCK.max(s.refused_at + 1),
                false => CA_CLOCK,
            };
            (ns.promised, ns.asked, ns.refused_at) = (0, 0, 0);
            if ns != *s {
                out.push((ns, CA_RECLAIM));
            }
        }
        // Own: a majority promised
        if s.promised.count_ones() >= MAJORITY {
            let mut ns = *s;
            ns.owns = true;
            out.push((ns, CA_OWN));
        }
    }
}

impl Model for OwnedClockAhead {
    type State = CaState;

    fn init(&self) -> Vec<CaState> {
        vec![CaState {
            fence: [0; NODES],
            epoch: CA_CLOCK,
            promised: 0,
            asked: 0,
            refused_at: 0,
            owns: false,
        }]
    }

    fn next(&self, s: &CaState, out: &mut Vec<CaState>) {
        let mut steps = vec![];
        self.steps(s, &mut steps);
        out.extend(steps.into_iter().map(|(ns, _)| ns));
    }

    fn check_inv(&self, s: &CaState, _: bool) -> Result<(), &'static str> {
        // PromiseAboveFence: a promise is at an epoch the node's fence now is, at least
        let bad = (0..self.nodes).any(|n| s.promised & (1 << n) != 0 && s.fence[n] < s.epoch);
        match bad {
            true => Err("PromiseAboveFence"),
            false => Ok(()),
        }
    }
}

impl FairModel for OwnedClockAhead {
    fn property_name(&self) -> &'static str {
        "OwnerResumes"
    }

    fn num_fair_actions(&self) -> usize {
        3
    }

    fn next_fair(&self, s: &CaState, out: &mut Vec<(CaState, u64)>) {
        self.steps(s, out)
    }

    fn goal(&self, s: &CaState) -> bool {
        s.owns
    }
}

fn run_clock_ahead(past_fence: bool, nodes: usize) -> CheckResult {
    check_liveness(&OwnedClockAhead { past_fence, nodes })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run| Case {
        name,
        spec: "OwnedStreams",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    let copies = |name, expect, nightly, run| Case {
        name,
        spec: "OwnedCopies",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    let clock_ahead = |name, expect, run| Case {
        name,
        spec: "OwnedClockAhead",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let lists = |name, expect, nightly, run| Case {
        name,
        spec: "OwnedLists",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        // the copies raised under an owned stream (OwnedCopies, above)
        // an owner whose clock is behind a node's fence claims past it (OwnedClockAhead, below)
        clock_ahead("owned/MC_owned_clock_ahead", None, || {
            run_clock_ahead(true, 3)
        }),
        clock_ahead(
            "owned/MC_owned_clock_ahead_own_clock",
            Some("OwnerResumes"),
            || run_clock_ahead(false, 3),
        ),
        copies("owned/MC_owned_copies", None, false, || {
            run_copies(true, true, 1)
        }),
        copies("owned/MC_owned_copies_large", None, true, || {
            run_copies(true, true, 2)
        }),
        // as built: owner 1 takes over at three copies (needs two) and owns; the copies go to
        // five, and D and E, new to the stream, take its log; owner 2 reads five (needs three),
        // is promised by A, B and C and owns; owner 1, cut off from them, appends at D and E
        // alone and acknowledges it: owner 2's log lacks it
        copies(
            "owned/MC_owned_copies_fixed_need",
            Some("NoLostAck"),
            false,
            || run_copies(false, false, 1),
        ),
        // the promises not checked against the lists the sync's answers named (above)
        copies(
            "owned/MC_owned_copies_sync_alone",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&OwnedCopies {
                    joint: true,
                    promises_joint: false,
                    step_down: true,
                    len: 1,
                })
            },
        ),
        // the step-down alone (a fenced answer stops the owner): cut off from A, B and C, owner
        // 1 hears no fenced answer, and D and E acknowledge as above
        copies(
            "owned/MC_owned_copies_step_down_only",
            Some("NoLostAck"),
            false,
            || run_copies(false, true, 1),
        ),
        // the list changes under an owned stream (OwnedLists, above)
        lists("owned/MC_owned_lists", None, false, || {
            run_lists(2, true, (true, true), (true, true), ALL_MOVES, Some(0))
        }),
        // as built (`a_node_that_gave_an_owned_stream_up_says_it_holds_none_of_it`): a node the
        // list left out hands the stream off and gives it up, and its copy still says it holds
        // the log
        lists(
            "owned/MC_owned_lists_claims_kept",
            Some("HeldStored"),
            false,
            || run_lists(1, false, (true, true), (true, true), ALL_MOVES, Some(0)),
        ),
        // seq 0 at A, B and C; the list moves the stream to A, D and E, and D and E, caught up
        // from themselves (the fetch passed to them), hold it as gone; B and C give it up
        // (D and E have it by their gone ranges); then to B, D and E, B likewise, and A
        // gives it up: it is on no node
        lists(
            "owned/MC_owned_lists_silent_gap",
            Some("AckKept"),
            false,
            || run_lists(1, true, (false, true), (true, true), ALL_MOVES, Some(0)),
        ),
        // seq 0 and 1 at A and B, 0 at C; C's retention takes 0; D, told, is caught up from C
        // at 0, which C holds as gone: with the fetch's number alone checked, D holds 0 and 1
        // as gone (C has no batch past it); C likewise from D; the list moves the stream to C,
        // D and E (E as D), and A and B give 1 up: D, E and C have it by their gone ranges
        lists(
            "owned/MC_owned_lists_point_gone",
            Some("AckKept"),
            false,
            || run_lists(2, true, (true, false), (true, true), ALL_MOVES, Some(0)),
        ),
        // one node down and not settled when a list is given (as the controller replaces it):
        // the owner log's length 1 (48M states, 27 min; length 2 runs past 2 h)
        lists("owned/MC_owned_lists_one_down", None, true, || {
            run_lists(1, true, (true, true), (true, true), ALL_MOVES, Some(1))
        }),
        // as built (`a_takeover_from_the_nodes_a_hand_off_reached_keeps_every_entry`): seq
        // 0 at A and B; the list moves the stream to A, D and E; B hands it off, with no copy,
        // and gives it up (C held none); A is down, and a takeover of D and E (held 0, though
        // both store seq 0) starts at 0
        lists(
            "owned/MC_owned_lists_handoff_untold",
            Some("OwnerKeeps"),
            false,
            || run_lists(2, true, (true, true), (false, false), ALL_MOVES, Some(0)),
        ),
        // the copy without its gone range: seq 0 at A and B, and B's retention takes it; the
        // list moves the stream to A, D and E, and B hands its copy off: D and E, told the log,
        // hold it to 0 (they lack seq 0, and nothing says it went); A is down, and a takeover
        // of D and E starts at 0, the number of an entry acknowledged
        lists(
            "owned/MC_owned_lists_handoff_no_gone",
            Some("OwnerKeeps"),
            false,
            || run_lists(2, true, (true, true), (true, false), ALL_MOVES, Some(0)),
        ),
        // as built: a node new to the stream promises; seq 0 at A and B; the list
        // moves the stream to C, D and E before A and B hand it off: none of them holds any of
        // it, and a takeover of two of them starts at 0
        lists(
            "owned/MC_owned_lists_gained_promises",
            Some("OwnerKeeps"),
            false,
            || run_lists(2, true, (true, true), (true, true), (false, true), Some(0)),
        ),
        // a settle that takes no copy: a node new to the stream that settled holds what repair
        // brought it with no copy, says 0 of it, and a takeover of it and an empty node starts
        // at 0
        lists(
            "owned/MC_owned_lists_settle_without_copies",
            Some("OwnerKeeps"),
            false,
            || run_lists(2, true, (true, true), (true, true), (true, false), Some(0)),
        ),
        // the walk skipped whatever the lists (the guard's condition off): as a settle that
        // takes no copy
        lists(
            "owned/MC_owned_lists_never_walks",
            Some("OwnerKeeps"),
            false,
            || {
                check_safety(&OwnedLists {
                    walk: Walk::Never,
                    ..lists_all(2)
                })
            },
        ),
        // lists given before the cluster settled: a node that settled off the stream's list
        // retires a list it never read, and pulls the next from nodes that never caught up
        // (the general case needs a takeover to read a majority of every list not retired:
        // spec/README.md, Not verified)
        lists(
            "owned/MC_owned_lists_ungated",
            Some("OwnerKeeps"),
            false,
            || run_lists(2, true, (true, true), (true, true), ALL_MOVES, None),
        ),
        case("owned/MC_owned", None, false, || run(ALL, false, 3, 2)),
        case("owned/MC_owned_told", None, false, || run_told(ALL, 3, 1)),
        case("owned/MC_owned_told_large", None, true, || {
            run_told(ALL, 3, 2)
        }),
        case(
            "owned/MC_owned_told_one_refusal",
            Some("RefusedNotAcked"),
            false,
            || run_told(off(|r| r.refuse_unheld = false), 2, 1),
        ),
        // F1-2: retention on every node, and each takeover brings every node up
        case("owned/MC_owned_retention", None, false, || {
            run_retention(ALL, 3, 2)
        }),
        // owner 1's entry at A and B, C down; A's and B's retention take it, and owner 2 takes
        // over from A and B: nothing brings C up, and a takeover that needs C (A down) never
        // finishes
        case(
            "owned/MC_owned_retention_no_skip",
            Some("CatchUp"),
            false,
            || run_retention(off(|r| r.skip_trimmed = false), 2, 1),
        ),
        // and a delete, with `reach` as the code's (no deleted source)
        case("owned/MC_owned_retention_delete", None, false, || {
            run_retention_delete(ALL, true, 3, 1)
        }),
        // as found without `rank_held` (two numbers: beyond memory with the rule on): owner
        // 1's seq 0 at A and B, seq 1 at B; owner 2 takes A and B (B's copy, 2 long); owner 3
        // is promised by B; B is deleted; owner 2 brings A up to 1 only (no source for seq 1),
        // and A's copy ranks by epoch 2; owner 1, unfenced at C, acknowledges seq 1 (B, C);
        // owner 3 is promised by A, takes A's copy over B's, and numbers from 1
        // (`a_copy_that_took_a_newer_log_without_its_prefix_never_outranks_an_acknowledged_entry`)
        case(
            "owned/MC_owned_retention_delete_unheld_rank",
            Some("NoLostAck"),
            true,
            || run_retention_delete(off(|r| r.rank_held = false), true, 3, 2),
        ),
        // a node takes an owner's runs apart from the entries it fills (`split_adopt`): a
        // catch-up's source lost is a fill never taken, and `rank_held` keeps the copy it
        // leaves short below one holding what it lacks
        case("owned/MC_owned_split", None, false, || {
            run_split(ALL, false, 3, 1)
        }),
        case("owned/MC_owned_split_large", None, true, || {
            run_split(ALL, false, 3, 2)
        }),
        // (with retention, two numbers: 180.6M states; with a delete, two numbers are beyond
        // memory)
        case("owned/MC_owned_split_retention_large", None, true, || {
            run_split_with(ALL, 3, 2, |m| m.retention = true)
        }),
        // without `rank_held`: a copy short of its newer runs' start outranks an older one
        // holding an acknowledged entry, and the next owner numbers below it
        case(
            "owned/MC_owned_split_unheld_rank",
            Some("NoLostAck"),
            false,
            || run_split(off(|r| r.rank_held = false), false, 3, 1),
        ),
        // the fence looked at, the batch stored and the answer given apart (`split_store`)
        case("owned/MC_owned_split_store", None, false, || {
            run_split_with(ALL, 2, 1, |m| m.split_store = true)
        }),
        case("owned/MC_owned_split_store_large", None, true, || {
            run_split_with(ALL, 3, 1, |m| m.split_store = true)
        }),
        case("owned/MC_owned_split_store_two", None, true, || {
            run_split_with(ALL, 2, 2, |m| m.split_store = true)
        }),
        case(
            "owned/MC_owned_split_store_unfenced",
            Some("NoLostAck"),
            false,
            || {
                run_split_with(off(|r| r.answer_fenced = false), 2, 1, |m| {
                    m.split_store = true
                })
            },
        ),
        // and with what else changes a fill: a delete (a deleted copy takes none and is no
        // source), retention (a fill past a source's trim), restarts (the gap a fill took as
        // gone, rule `gone_durable`), checkpoints (one a fill's gap passes, rule `ckpt_held`)
        case("owned/MC_owned_split_delete", None, false, || {
            run_split_with(ALL, 3, 1, |m| m.delete = true)
        }),
        case(
            "owned/MC_owned_split_delete_unheld_rank",
            Some("NoLostAck"),
            false,
            || run_split_with(off(|r| r.rank_held = false), 3, 1, |m| m.delete = true),
        ),
        case("owned/MC_owned_split_retention", None, false, || {
            run_split_with(ALL, 3, 1, |m| m.retention = true)
        }),
        case(
            "owned/MC_owned_split_retention_unheld_rank",
            Some("NoLostAck"),
            false,
            || run_split_with(off(|r| r.rank_held = false), 3, 1, |m| m.retention = true),
        ),
        case("owned/MC_owned_split_restart", None, false, || {
            run_split_with(ALL, 3, 1, |m| (m.retention, m.restarts) = (true, true))
        }),
        case("owned/MC_owned_split_checkpoint", None, false, || {
            run_split_with(ALL, 2, 2, |m| (m.retention, m.ckpts) = (true, true))
        }),
        // (the rules a fill keeps, each off: what a fill took as gone is forgotten by a
        // restart; a node keeps a checkpoint a fill's gap passed)
        case(
            "owned/MC_owned_split_restart_gone_forgotten",
            Some("NoLostAck"),
            false,
            || {
                let r = off(|r| r.gone_durable = false);
                run_split_with(r, 3, 1, |m| (m.retention, m.restarts) = (true, true))
            },
        ),
        case(
            "owned/MC_owned_split_checkpoint_unheld",
            Some("CheckpointKept"),
            false,
            || {
                let r = off(|r| r.ckpt_held = false);
                run_split_with(r, 2, 2, |m| (m.retention, m.ckpts) = (true, true))
            },
        ),
        // nodes restart under retention: what a catch-up took as gone lasts (`gone_durable`)
        case("owned/MC_owned_retention_restart", None, false, || {
            run_restarts(ALL, 3, 1, false)
        }),
        // CI's case (`model_owner`): owner 1's seq 0 at A and B; A's retention takes it;
        // owner 2 takes A and C, and C takes it as gone; C restarts and forgets it; owner 3 takes
        // B and C, ranks C's copy (owner 2's log, length 0) above B's (owner 1's, length 1), and
        // numbers from 0
        case(
            "owned/MC_owned_retention_gone_forgotten",
            Some("NoLostAck"),
            false,
            || run_restarts(off(|r| r.gone_durable = false), 3, 1, false),
        ),
        // the review of an earlier change: the gap seen (by the catch-up's answer, and by a takeover's
        // promise meanwhile) before a checkpoint awaited after it puts it on disk; a restart
        // between loses an acknowledged entry as above
        case(
            "owned/MC_owned_retention_gone_unpersisted",
            Some("NoLostAck"),
            false,
            || run_restarts(off(|r| r.gone_durable = false), 3, 1, true),
        ),
        case("owned/MC_owned_delete", None, false, || {
            run(ALL, true, 3, 1)
        }),
        // four takeovers, one sequence number each: the bound of figure 8 (below); 21M states
        case("owned/Nightly_owned_four", None, true, || {
            run(ALL, false, 4, 1)
        }),
        case("owned/MC_owned_no_fence", Some("NoLostAck"), false, || {
            run(off(|r| r.fence = false), false, 3, 2)
        }),
        case("owned/MC_owned_one_tail", Some("NoLostAck"), false, || {
            run(off(|r| r.majority_tail = false), false, 3, 2)
        }),
        // figure 8: 1 writes seq 0 at A; 2 takes B and C, writes its own seq 0 at B; 3 takes
        // A and C, acknowledges 1's entry at A and C; 4 takes B and C, and B's last entry (2's)
        // outranks A's (1's)
        case(
            "owned/MC_owned_last_entry_rank",
            Some("NoLostAck"),
            false,
            || run(off(|r| r.stamp_epoch = false), false, 4, 1),
        ),
        case(
            "owned/MC_owned_losers_kept",
            Some("NoLostAck"),
            false,
            || run(off(|r| r.truncate_losers = false), false, 3, 2),
        ),
        case(
            "owned/MC_owned_delete_ignored",
            Some("DeletedStaysDeleted"),
            false,
            || run(off(|r| r.delete_refuses = false), true, 3, 1),
        ),
        // same-epoch resume with no takeover after it: the two owners of epoch 1 are kept
        // apart by the batch-identity conflict
        case("owned/MC_owned_resume_alone", None, false, || {
            run_resume(ALL, false, 1, 2, true)
        }),
        // the resumer's seq 0 acknowledged at B and C, then owner 0's at A and B over it
        case(
            "owned/MC_owned_resume_no_identity",
            Some("NoLostAck"),
            false,
            || run_resume(off(|r| r.identity_conflict = false), false, 1, 2, true),
        ),
        // holds: `expect_seq` is not what keeps the two owners of epoch 1 apart (the conflict
        // is); it keeps a client's retry at the number it expects, which `NoLostAck` does not
        // see
        case("owned/MC_owned_resume_no_expect_seq", None, false, || {
            run_resume(off(|r| r.expect_seq = false), false, 1, 2, true)
        }),
        // the counterexample to same-epoch resume (module doc, O2): with every rule, a
        // takeover after a resume loses an acknowledged entry
        case("owned/MC_owned_resume", Some("NoLostAck"), false, || {
            run_resume(ALL, false, 2, 1, true)
        }),
        // the decision (O2): a miss never resumes. The gateway answers 409 `reclaim` and the
        // client claims again, a takeover at a new epoch; the counterexample's bound holds
        case("owned/MC_owned_reclaim", None, false, || {
            run_miss(ALL, false, 2, 1, true, true)
        }),
        // F1-5: the gateway serves each claim's client by the owner of its claim's epoch, and
        // a client a newer claim superseded is fenced (by the nodes, as any owner)
        case("owned/MC_owned_gateway", None, false, || {
            run_with(ALL, false, 3, 2, false, false, true)
        }),
        // keyed by the stream alone: client 0 appends after claim 1 owns, and claim 1's owner
        // acknowledges it
        case(
            "owned/MC_owned_gateway_stream_key",
            Some("FencedStaysFenced"),
            false,
            || {
                run_with(
                    off(|r| r.epoch_key = false),
                    false,
                    2,
                    1,
                    false,
                    false,
                    true,
                )
            },
        ),
        // F1-1: a reader of any node reads only the stream's acknowledged entries
        case("owned/MC_owned_reads", None, false, || run_reads(ALL, 3, 2)),
        // the design as first written (reads follow a node's runs log alone): a node serves
        // an entry a majority does not yet hold, which a later owner may supersede (owner 2's
        // seq 1 on B alone, then owner 3's acknowledged from A and C, B still behind)
        case(
            "owned/MC_owned_reads_log_only",
            Some("ReadsOnlyLog"),
            false,
            || run_reads(off(|r| r.reads_committed = false), 3, 2),
        ),
        // an idle owner's acknowledged entries reach every node it may write to
        case("owned/MC_owned_idle", None, false, || run_idle(ALL, 3, 2)),
        // the owner as it was (CI's `model_fork`, run 47320982289): owner 1's seq 0 taken by
        // B and C, A's request failed; owner 1 goes idle, and A never reads it
        case(
            "owned/MC_owned_idle_no_catch_up",
            Some("IdleReadsEverywhere"),
            false,
            || run_idle(off(|r| r.catch_up_idle = false), 1, 1),
        ),
        // F1-4: checkpoints, under retention and takeovers
        case("owned/MC_owned_checkpoint", None, false, || {
            run_ckpts(ALL, 2, 2)
        }),
        // three takeovers, one sequence number (3 owners of two would take more memory than a
        // runner has)
        case("owned/MC_owned_checkpoint_three", None, false, || {
            run_ckpts(ALL, 3, 1)
        }),
        // owner 1 writes a checkpoint at seq 0 on A alone, and A takes it as the stream's
        // before a majority holds it (owner 2 may supersede it)
        case(
            "owned/MC_owned_checkpoint_unacked",
            Some("CheckpointOnLog"),
            false,
            || run_ckpts(off(|r| r.ckpt_acked = false), 1, 1),
        ),
        // owner 1's checkpoint at seq 0 acknowledged and told; A's retention takes it
        case(
            "owned/MC_owned_checkpoint_trimmed",
            Some("CheckpointKept"),
            false,
            || run_ckpts(off(|r| r.keep_checkpoint = false), 1, 1),
        ),
        // what the model found (rule `ckpt_held`): owner 1's checkpoint at seq 0 stored at A
        // and B, acknowledged; A's retention takes it before the owner's next request tells A
        // it is the checkpoint, and A takes it
        case(
            "owned/MC_owned_checkpoint_trimmed_first",
            Some("CheckpointKept"),
            false,
            || run_ckpts(off(|r| r.ckpt_held = false), 1, 1),
        ),
        // an earlier change: the stream claimed again after a delete a node missed
        case("owned/MC_owned_checkpoint_delete", None, false, || {
            run_ckpts_recreate(ALL, 3, 1)
        }),
        // the takeover as it was (`model_owner`'s walk): owner 1's checkpoint at seq 0
        // acknowledged at A and B, and told to A; B and C delete; owner 2 takes over from B and
        // C and writes seq 0 at B; owner 3 takes over from A and B, B's log the best, and A's
        // checkpoint, of the deleted log, the claim's
        case(
            "owned/MC_owned_checkpoint_deleted_handed",
            Some("CheckpointOnLog"),
            false,
            || run_ckpts_recreate(off(|r| r.ckpt_on_log = false), 3, 1),
        ),
        // F1-4: a handoff is advisory
        case("owned/MC_owned_handoff", None, false, || {
            run_handoffs(ALL, 2, 2)
        }),
        // a handoff that fenced: owner 1's handoff at A and B, and no new owner gets a majority
        case(
            "owned/MC_owned_handoff_fences",
            Some("Claimable"),
            false,
            || run_handoffs(off(|r| r.handoff_advisory = false), 1, 1),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a base too small for a digit carries into the next node's, which only the nightly
    /// config of two numbers has a digit high enough to show.
    #[test]
    fn where_each_node_s_batch_is_reads_back_as_set() {
        let mut o = Owner::default();
        for i in 0..125 {
            let digits = [i % 5, i / 5 % 5, i / 25];
            for (n, &d) in digits.iter().enumerate() {
                o.set_at(n, d);
            }
            assert_eq!([o.at(0), o.at(1), o.at(2)], digits);
        }
    }

    /// Why: where each node's batch is, is digits of one number (`Owner::in_flight`): one read or
    /// written wrong is steps lost, or a batch of another node's, and changes the count even where
    /// no invariant notices.
    #[test]
    fn a_store_apart_from_its_answer_is_held_to_the_fence_and_has_every_step() {
        for (rules, violated, distinct) in [
            (ALL, None, 588_460),
            (off(|r| r.answer_fenced = false), Some("NoLostAck"), 104_077),
        ] {
            let r = run_split_with(rules, 2, 1, |m| m.split_store = true);
            assert_eq!((r.violated, r.distinct), (violated, distinct));
        }
    }

    /// Why: OwnerKeeps counts an aged entry only once the move is over (`moved` in Takeover);
    /// no config's counterexample reaches that arm alone.
    #[test]
    fn an_aged_entry_counts_once_the_move_is_over_and_not_before() {
        // seq 0 acknowledged and aged; A holds it as gone and says 1, D and E hold none and
        // say 0: a takeover by D and E starts under it once B and C hold none of the stream
        // (the move is over: nothing hands it on), and not while B still holds it as gone
        let m = OwnedLists {
            len: 1,
            release_forgets: true,
            source_says: true,
            whole_range: true,
            handoff_copy: true,
            handoff_gone: true,
            gained_refuses: true,
            settle_pulls: true,
            walk: Walk::Since,
            gate: Some(0),
        };
        let mut s = LState {
            on: 0b11001,
            len: 1,
            acked: 1,
            aged: 1,
            ..Default::default()
        };
        for c in &mut s.nodes {
            (c.settled, c.lists) = (true, list_bit(s.on));
        }
        (s.nodes[0].went, s.nodes[0].told, s.nodes[0].said) = (1, true, 1);
        let under = |s: &LState| {
            let mut out = vec![];
            m.next(s, &mut out);
            out.iter().any(|t| t.under)
        };
        assert!(under(&s));
        s.nodes[1].went = 1;
        assert!(!under(&s));
    }

    /// Why: the model's mutants are caught only where its configs run; OwnedLists holds, and
    /// its PR configs fail as each says (as `wal::tests`). At the owner log's length 1,
    /// and without `MC_owned_lists_ungated` (1M states): the PR job runs both, and a debug
    /// build takes minutes at that.
    #[test]
    fn owned_lists_holds_and_each_rule_is_needed() {
        let all = run_lists(1, true, (true, true), (true, true), ALL_MOVES, Some(0));
        assert_eq!(all.violated, None);
        let fails = |c: &&Case| c.spec == "OwnedLists" && !c.nightly && c.expect.is_some();
        for c in cases().iter().filter(fails) {
            if c.name != "owned/MC_owned_lists_ungated" {
                assert_eq!((c.run)().violated, c.expect, "{}", c.name);
            }
        }
    }

    /// Why (the diff's mutants: `cargo test` runs no `OwnedCopies` config, whose checker runs
    /// are the `models` gate's): what the copies model's helpers say, of each list.
    #[test]
    fn model_copies_helpers_read_the_lists_as_the_nodes_say_them() {
        let mut s = CState::default();
        let holds = |s: &CState| (0..C_NODES).filter(|&n| OwnedCopies::holds(s, n)).count();
        assert_eq!(holds(&s), 3, "list 0: nodes 0, 1, 2");
        s.cur = 1;
        assert_eq!(holds(&s), 5, "list 1: all five");
        assert!(!OwnedCopies::holds(&CState::default(), 3));

        assert_eq!(OwnedCopies::said(&s, 0), 0b10, "its own list");
        s.nodes[0].since = 0b10;
        assert_eq!(OwnedCopies::said(&s, 0), 0b10, "said once");
        s.nodes[0].since = 0b01;
        assert_eq!(OwnedCopies::said(&s, 0), 0b11, "and those since it settled");

        s.nodes[3].since = 0b01;
        assert!(OwnedCopies::gained(&s, 3), "node 3 is new since list 0");
        assert!(!OwnedCopies::gained(&s, 0), "node 0 was in list 0");
        s.nodes[3].since = 0b10;
        assert!(!OwnedCopies::gained(&s, 3), "list 1 names node 3");
        s.nodes[3].since = 0;
        assert!(!OwnedCopies::gained(&s, 3), "settled");
        let mut before = s;
        (before.cur, before.nodes[3].since) = (0, 0b01);
        assert!(!OwnedCopies::gained(&before, 3), "not a node of the stream");
    }

    #[test]
    fn model_copies_enough_is_need_and_a_majority_of_each_list() {
        let joint = run_copies_model(true);
        let fixed = run_copies_model(false);
        // (took, need, lists): joint, fixed
        for (took, need, lists, j, f) in [
            (0b00011, 2, 0b11, false, true), // 2 of list 0, 2 of 5
            (0b00111, 3, 0b11, true, true),
            (0b11011, 3, 0b11, true, true),
            (0b11001, 3, 0b01, false, true), // 1 of list 0
            (0b11001, 3, 0b10, true, true),  // list 1 alone
            (0b11001, 3, 0b00, true, true),
            (0b11001, 4, 0b00, false, false),
            (0b11000, 2, 0b10, false, true), // 2 of 5
        ] {
            assert_eq!(
                joint.enough(took, need, lists),
                j,
                "{took:#b} {need} {lists:#b}"
            );
            assert_eq!(
                fixed.enough(took, need, lists),
                f,
                "{took:#b} {need} {lists:#b}"
            );
        }
    }

    #[test]
    fn model_copies_a_send_reaches_only_the_stream_s_nodes_it_names_that_do_not_fence_it() {
        let mut s = CState::default();
        s.nodes[1].fence = 2;
        let log = [1; C_LEN];
        let (took, lists, fenced) = OwnedCopies::send(&mut s, 0, 0b11011, log, 1);
        assert_eq!((took, lists, fenced), (0b00001, 0b01, true));
        assert_eq!(
            (s.nodes[0].log, s.nodes[0].len, s.nodes[0].fence),
            (log, 1, 1)
        );
        for n in 1..C_NODES {
            assert_eq!(s.nodes[n].len, 0, "node {n} took nothing");
        }
    }

    #[test]
    fn model_copies_states_alike_but_for_which_node_promised_are_one_state() {
        let m = run_copies_model(true);
        let promised_by = |n: usize| {
            let mut s = CState::default();
            s.owners[0].promised = 1 << n;
            s
        };
        assert_eq!(
            m.canonicalize(promised_by(1)),
            m.canonicalize(promised_by(2))
        );
        assert_eq!(
            m.canonicalize(promised_by(3)),
            m.canonicalize(promised_by(4))
        );
        assert_ne!(
            m.canonicalize(promised_by(2)),
            m.canonicalize(promised_by(3))
        );
    }

    #[test]
    fn model_copies_a_later_owner_without_an_earlier_owner_s_ack_loses_it() {
        let m = run_copies_model(true);
        let mut s = CState {
            acked: [1, 0],
            acked_by: [1, 0],
            ..Default::default()
        };
        s.owners[0].phase = 2; // its own ack: nothing earlier to keep
        assert_eq!(m.check_inv(&s, false), Ok(()));
        s.owners[1].phase = 2;
        assert_eq!(
            m.check_inv(&s, false),
            Err("NoLostAck"),
            "owner 2 holds none of it"
        );
        (s.owners[1].log, s.owners[1].len) = ([2, 0], 1);
        assert_eq!(
            m.check_inv(&s, false),
            Err("NoLostAck"),
            "owner 2 holds other bytes"
        );
        s.owners[1].log = [1, 0];
        assert_eq!(m.check_inv(&s, false), Ok(()));
    }

    /// What an append that a majority took records: the entry it acknowledged, by whom, and
    /// whether it acknowledged other bytes than an earlier owner's at a number.
    #[test]
    fn model_copies_an_append_records_what_it_acknowledged() {
        let m = OwnedCopies {
            len: 2,
            ..run_copies_model(true)
        };
        let appended = |s: &CState, o: usize| {
            let mut out = Vec::new();
            m.next(s, &mut out);
            let len = s.owners[o].len + 1;
            let to_all = |t: &&CState| t.owners[o].len == len && t.nodes[2].len == len;
            *out.iter().find(to_all).expect("an append all three took")
        };
        let mut s = CState::default();
        (s.owners[0].phase, s.owners[0].need) = (2, 2);
        let t = appended(&s, 0);
        assert_eq!((t.acked, t.acked_by, t.reused), ([1, 0], [1, 0], false));
        let t = appended(&t, 0);
        assert_eq!((t.acked, t.acked_by, t.reused), ([1, 1], [1, 1], false));

        // owner 2 took over holding entry 1 as acknowledged: its append re-acknowledges it
        let mut s = CState {
            acked: [1, 0],
            acked_by: [1, 0],
            ..Default::default()
        };
        (s.owners[1].phase, s.owners[1].need) = (2, 2);
        (s.owners[1].log, s.owners[1].len) = ([1, 0], 1);
        let t = appended(&s, 1);
        assert_eq!((t.acked, t.acked_by, t.reused), ([1, 2], [1, 2], false));
        s.owners[1].log = [2, 0]; // other bytes at number 0
        assert!(appended(&s, 1).reused);
    }

    fn run_copies_model(joint: bool) -> OwnedCopies {
        OwnedCopies {
            joint,
            promises_joint: joint,
            step_down: true,
            len: 1,
        }
    }
}
