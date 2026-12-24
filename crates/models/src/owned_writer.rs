//! A claim of a stream a writer wrote first (`OwnedWriter`), and the same exclusion when the
//! stream's copies grow (`WriterCopies`).
//!
//! `OwnedWriter` extends the draft model to the protocol's actual writer acknowledgement
//! settings and to the reverse rule: a replica that has promised ownership refuses an
//! incompatible plain write. A stream generation is `Unclaimed`, `Writer` (a plain batch is
//! acknowledged) or `Owned(epoch)` (a claim has a majority's promises). A partial promise is
//! only `promised`, never `Owned`.
//!
//! Three nodes, one writer's batch and two claims (epochs 1 and 2; a delete's floor is 3, and a
//! recreated generation's claims are 4 and 5):
//! - `AdmitLocal(n)`, `AdmitPeer(n, m)`, `AdmitRepair(n, m)` (`Node::append`'s local
//!   admission, peer replication and repair): node `n` admits a writer's batch, pending until
//!   `Deliver(n)` stores it durably. Peer and repair admission require a held copy at the
//!   source. With `owner_refuses_write`, a node that has granted a claim's promise (or holds an
//!   owner's log) refuses the write at admission (local or peer). Repair (`Repaired(n)`,
//!   `store_local(b, false)`) is never refused: it copies what the stream already holds, and
//!   only admitted copies (`admitted`, the origin's fan-out) count toward the acknowledgement.
//! - `Deliver(n)`: the pending write is stored durably; a copy set that meets the writer's
//!   acknowledgement count acknowledges the batch. With `writer_majority`, that count is a
//!   majority of the stream's nodes; off, the current legal minimum of one copy (a producer's
//!   `copies = 1`) acknowledges it. With `commit_check`, a write admitted before a promise is
//!   revalidated at delivery and dropped if the node has since granted ownership; off, it is
//!   stored after the promise (an operation already past admission).
//! - `Record(c, n)` and `Look(c, n)` (`owned::Copy::promise` in `Node::owned_control`): node
//!   `n` records the promise, raising its fence, and looks at what it holds after it records;
//!   with `refuse_written`, it refuses while it holds writer-log evidence and no owner's log.
//!   `look_after` off looks before recording; `by_log` off refuses by the fence before the
//!   record instead of by the absence of an owner's log.
//! - `Own(c)`: a majority granted the promise (`owns`); `Adopt(c, n)` (`Copy::accept`): node
//!   `n` takes the owner's log.
//! - With `retention`, `Trim(n)` (`Store::trim`) takes node `n`'s writer batch; with
//!   `trim_keeps_end`, its writer log remains in the node's ends as evidence. With `lifecycle`,
//!   `Delete(n)` clears node `n`'s writer and owner evidence (a majority deletes the
//!   generation), and `Recreate` starts generation 1; `new_generation` clears the old
//!   generation's acknowledgement facts, while off carries them into the new generation.
//!
//! Invariants: `WriterStreamUnclaimed` (a writer's acknowledged batch before any promise
//! recorded means no claim owns it) and `ExclusiveMode` (an acknowledged writer batch and a
//! successful ownership claim do not coexist in a generation).
//!
//! Each rule is a switch, and each off config fails:
//! - `refuse_written`: `MC_owned_writer_claimed` (`WriterStreamUnclaimed`).
//! - `look_after`: `MC_owned_writer_look_first` (`WriterStreamUnclaimed`).
//! - `by_log`: `MC_owned_writer_by_fence` (`WriterStreamUnclaimed`).
//! - `writer_majority`: `MC_owned_writer_minority` (`WriterStreamUnclaimed`): a writer batch
//!   acknowledged on one node, and a claim whose majority never touches it.
//! - `owner_refuses_write`: `MC_owned_writer_owner_write` (`ExclusiveMode`).
//! - `commit_check`: `MC_owned_writer_admitted_before_promise` (`ExclusiveMode`).
//! - `trim_keeps_end`: `MC_owned_writer_trim_no_end` (`WriterStreamUnclaimed`).
//! - `new_generation`: `MC_owned_writer_recreate_carries_ack` (`WriterStreamUnclaimed`).
//!
//! The fence-set rule (`fence_set`, `decide::claim_need`): a plain writer's batch is
//! acknowledged on `k` of the `n` nodes (`k` from 1 to `n`, the producer's `copies`), and a
//! claim needs `n - k + 1` promises, never fewer than a majority. Every claim set then meets
//! every writer acknowledgement set at a node that holds the writer's data, and with
//! `refuse_written`, `look_after` and `by_log` that node refuses. The code does not know `k`,
//! so it takes `k = 1` (a claim needs every node), except that a claim one of whose promises
//! handed over an owner's log needs a majority (`owned_log`): that log was adopted after a
//! claim every node promised, and each of them has refused plain writes since. The
//! `MC_owned_writer_k*` configs run with that shortcut on and `ExclusiveMode` reported first:
//! - `k = 1, 2, 3` hold (`MC_owned_writer_k1`, `_k2`, `_k3`).
//! - `claim_short` (a claim at `n - k`): `MC_owned_writer_k1_short`, `_k2_short`
//!   (`ExclusiveMode`); `MC_owned_writer_minority` is the same claim with the rule off.
//! - the rule without the refusal rules: `_k1_claimed`, `_k1_look_first`, `_k1_by_fence`.
//! - `owned_log` off (a raised fence taken for an owner's log): `_k1_fence_as_log`.
//!
//! `WriterCopies`: five nodes, the stream on ABC, then on ABCDE after the list is raised and
//! the stream settled. The writer's batch is acknowledged on a majority of ABC (`stored`, two
//! of three; a one-copy writer with `writer_majority` off). New nodes follow every peer's log
//! before they settle (`Node::repair_pass`), so a writer batch already stored on A or B is
//! learned by C, D and E during the follow (`evidence`); a claim through C, D and E then
//! refuses with the draft `refuse_written` rule on. Main does not have that fixed-list rule,
//! so `MC_owned_writer_copies_main` takes the claim anyway (`ExclusiveMode` fails). The race
//! on main is that a batch stored after an earlier follow is not seen: current `followed` is
//! stale, so `MC_owned_writer_copies_stale_follow` leaves `ExclusiveMode` violated; fresh
//! follow after every peer goes by the new list (`fresh_follow`) sees it and
//! `MC_owned_writer_copies` holds. With every peer followed, even a one-copy writer
//! acknowledgement is learned (`MC_owned_writer_copies_minority` holds).
//! With the fence-set rule on the new list (`MC_owned_writer_copies_k1*`, `_shrink_*`): on a
//! raise every old node is on the new list, so a claim of all of it meets the writer's node
//! even with the stale follow (`_copies_k1_stale` holds; one too few, `_copies_k1_short`,
//! fails). On a shrink the writer's node may leave the list, and the rule alone does not
//! reach it: only the fresh follow carries its evidence (`_copies_shrink_k1` holds,
//! `_copies_shrink_stale` fails `ExclusiveMode`).

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const MAJORITY: u32 = 2;
const CLAIMS: usize = 2;
/// A delete's floor: above every claim's epoch of the generation it deletes (1 and 2), so the
/// next generation's claims are 4 and 5.
const FLOOR: u8 = CLAIMS as u8 + 1;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// Nodes whose durable store holds the writer's batch, and whose ends show a writer log
    /// (stored, or retained after `Trim`).
    stored: u8,
    evidence: u8,
    /// Nodes with an admitted writer write not yet stored.
    pending: u8,
    /// Nodes with a repair of a held copy not yet stored (`Node::repair_peer`'s
    /// `store_local(b, false)`): never refused by a promise, never an acknowledgement.
    repairing: u8,
    /// Nodes whose copy was stored by admission (local or peer replication): the copies the
    /// origin's fan-out counts toward the writer's acknowledgement.
    admitted: u8,
    /// The writer's batch was acknowledged before any claim's first promise was recorded.
    written_first: bool,
    writer_acked: bool,
    /// Any promise was recorded.
    promised_any: bool,
    /// The highest promise or owner-log epoch of each node.
    fence: [u8; NODES],
    /// The highest epoch of an owner's log the node holds (0: none).
    owner_log: [u8; NODES],
    /// Deleted nodes of generation 0.
    deleted: u8,
    /// A majority deleted generation 0.
    closed: bool,
    generation: u8,
    /// Per claim: nodes that recorded a promise, nodes whose look saw writer evidence (with
    /// `look_after` off) or whose fence was 0 before recording (with `look_after` on), nodes
    /// that looked, nodes that granted the promise, and whether the claim owns.
    recorded: [u8; CLAIMS],
    saw: [u8; CLAIMS],
    looked: [u8; CLAIMS],
    promised: [u8; CLAIMS],
    /// Per claim: nodes whose granted promise handed over an owner's log (with `owned_log`) or,
    /// with it off, a fence some earlier promise had raised: the claim's evidence that the
    /// stream was claimed before (`decide::claim_need`).
    logged: [u8; CLAIMS],
    owns: [bool; CLAIMS],
    /// Per claim: nodes whose promise a wipe took from them, not from the claim that counted it;
    /// and nodes whose promise the claim saw stand once it had all it needs (`asks_twice`).
    lost: [u8; CLAIMS],
    stands: [u8; CLAIMS],
    /// The node wiped after a promise, till it asked another node (`empty_asks`); and whether that
    /// node told it a fence.
    empty: u8,
    told: u8,
    /// Nodes that go by a list naming the stream's owned class (`Rules::owned`), each taken
    /// at its own time, and those the claim's node heard going by it (`peers_newest`).
    cls: u8,
    seen: u8,
    wiped: bool,
}

#[derive(Clone, Copy)]
struct Rules {
    refuse_written: bool,
    look_after: bool,
    by_log: bool,
    writer_majority: bool,
    owner_refuses_write: bool,
    commit_check: bool,
    trim_keeps_end: bool,
    new_generation: bool,
    /// The fence-set rule: a claim needs `n - k + 1` promises (and never fewer than a
    /// majority), where `k` is the number of nodes a plain writer's batch may be acknowledged
    /// on (`decide::claim_need`). Off: a majority, as main before it.
    fence_set: bool,
    /// One too few: a claim at `n - k` (with `fence_set`), which must fail `ExclusiveMode`.
    claim_short: bool,
    /// A claim one of whose promises handed over an owner's log needs only a majority: that
    /// log was taken after a claim every node promised, and each of them refuses a plain write
    /// since (`owner_refuses_write`). Off, the claim takes the stream as claimed before on a
    /// raised fence alone, which a claim refused by a writer's node leaves behind.
    owned_log: bool,
    /// The shortcut counts only an owner's log of the stream's current generation. A node
    /// that missed a delete still hands over the deleted generation's; each promise names the
    /// node's delete floor, and a claim's promises meet the delete's majority, so the claim
    /// counts only logs above the highest floor named (`decide::claimed` over
    /// `decide::adoptable`). Off, a stale log lets a majority claim a recreated stream a
    /// writer wrote.
    live_log: bool,
    /// A node going by the owned class refuses a plain write (a client's or a peer's; repair
    /// as before). Off, it takes one.
    class_refuses: bool,
    /// A node takes the class only while it holds nothing of a plain writer's (no batch, none
    /// on its way): one that does refuses the list. Off, it takes it, its batch kept.
    adopt_clean: bool,
    /// A claim needs only a majority by the class once every node of the list goes by it
    /// (the claim's node knows the lists its peers go by; `Node::classed`, a peer's newer
    /// list counting only if it owns the stream). Off, once its promisers do.
    class_settled: bool,
    /// A node that starts acknowledges nothing before it has asked its peers' lists and goes by
    /// the newest (Placement rule `restart_looks`, `Node::look` in `append_waiting`): a node wiped
    /// and back on a config without the class takes the class again, its store empty, before it
    /// takes a plain write. Off, it takes plain writes by its config's list: the code today for
    /// a node that starts empty (`fresh`, which counts as looked), an open finding
    /// (`MC_owned_writer_class_wiped_fresh`, spec/OWNED.md §4.1).
    restart_looks: bool,
    /// A node that started empty takes no plain write of a stream before it asked another of its
    /// nodes for the stream's fence, and refuses it if there is one (`NodeOf::take_fences`).
    empty_asks: bool,
    /// A claim that found no owner's log asks each node for its promise a second time once it has
    /// them all, and owns the stream once each gave it again: a node wiped between its promise and
    /// another's holds no fence, and none it could ask had one to tell it (`Coordinator::stood`,
    /// and at the node `decide::written_since`).
    asks_twice: bool,
}

const ALL: Rules = Rules {
    refuse_written: true,
    look_after: true,
    by_log: true,
    writer_majority: true,
    owner_refuses_write: true,
    commit_check: true,
    trim_keeps_end: true,
    new_generation: true,
    fence_set: false,
    claim_short: false,
    owned_log: true,
    live_log: true,
    class_refuses: true,
    adopt_clean: true,
    class_settled: true,
    restart_looks: true,
    empty_asks: true,
    asks_twice: true,
};

/// `ALL` with the fence-set rule on.
const FENCE_SET: Rules = Rules {
    fence_set: true,
    ..ALL
};

struct OwnedWriter {
    r: Rules,
    claims: usize,
    retention: bool,
    lifecycle: bool,
    /// Admission, pending delivery, replication and repair (the extended writer model).
    extended: bool,
    /// The nodes a plain writer's batch is acknowledged on (`Node::append_waiting`'s `copies`,
    /// from 1 to the stream's `NODES`).
    k: u32,
    /// A claim that found an owner's log needs a majority (`owned_log`): off, every claim needs
    /// what the fence-set rule says.
    shortcut: bool,
    /// Report `ExclusiveMode` before its writer-first case `WriterStreamUnclaimed`.
    exclusive_first: bool,
    /// A recreation leaves the nodes that missed the delete with their copy as it was: its
    /// fence and its owner's log, of the deleted generation (a liveness delay until they learn
    /// the floor, spec/OWNED.md §1.4).
    stale: bool,
    /// The stream's owned class, taken by each node at its own time (the list's skew).
    class: bool,
    /// A node may be wiped once (`Wipe`).
    wipe: bool,
    /// A node that promised may be wiped once (`WipePromised`).
    wipe_promised: bool,
}

impl OwnedWriter {
    fn epoch(&self, c: usize, s: &State) -> u8 {
        c as u8 + 1 + FLOOR * s.generation
    }

    /// Whether node `n` has granted ownership to any claim, or taken an owner's log.
    fn has_promised(&self, s: &State, n: usize) -> bool {
        let bit = 1 << n;
        let promised = |c: usize| s.promised[c] & !s.lost[c] & bit != 0;
        s.owner_log[n] != 0 || s.told & bit != 0 || (0..self.claims).any(promised)
    }

    /// Whether node `n` refuses a claim, from what it holds (`written`) and its copy: no
    /// owner's log (`by_log`), or a fence of 0 before this promise (`fence0`).
    fn refuses(&self, written: bool, s: &State, n: usize, fence0: bool) -> bool {
        let unowned = match self.r.by_log {
            true => s.owner_log[n] == 0,
            false => fence0,
        };
        self.r.refuse_written && written && unowned
    }

    fn ack(&self, s: &State) -> bool {
        s.admitted.count_ones() >= self.k
    }

    /// The promises claim `c` needs to own (`decide::claim_need`): a majority, or with the
    /// fence-set rule `n - k + 1`, unless a promise handed over an owner's log.
    fn need(&self, s: &State, c: usize) -> u32 {
        if !self.r.fence_set || (self.shortcut && s.logged[c] != 0) || self.classed(s, c) {
            return MAJORITY;
        }
        let need = MAJORITY.max(NODES as u32 - self.k + 1);
        need - u32::from(self.r.claim_short)
    }

    /// Whether claim `c` may take the stream by its owned class with a majority.
    fn classed(&self, s: &State, c: usize) -> bool {
        let all = (1u8 << NODES) - 1;
        match (self.class, self.r.class_settled) {
            (false, _) => false,
            (true, true) => s.seen == all,
            (true, false) => s.promised[c] != 0 && s.promised[c] & !s.cls == 0,
        }
    }

    /// Whether node `n`'s granted promise tells the claim the stream was claimed before: an
    /// owner's log (`owned_log`), or else any fence an earlier promise raised (`fence0`
    /// false).
    fn logs(&self, s: &State, n: usize, fence0: bool) -> bool {
        if !self.shortcut {
            return false;
        }
        match self.r.owned_log {
            true if self.r.live_log => s.owner_log[n] > FLOOR * s.generation,
            true => s.owner_log[n] != 0,
            false => !fence0,
        }
    }

    /// Whether a claim owns in any generation (`owns` is reset when a generation is recreated).
    fn any_owns(&self, s: &State) -> bool {
        (0..self.claims).any(|c| s.owns[c])
    }
}

impl Model for OwnedWriter {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    /// Nodes are symmetric: sort them by their local state and permute every bit set and
    /// per-node field.
    fn canonicalize(&self, s: State) -> State {
        let key = |n: usize| {
            let bit = 1 << n;
            let flags = |bits: [u8; CLAIMS]| -> [bool; CLAIMS] {
                std::array::from_fn(|c| c < self.claims && bits[c] & bit != 0)
            };
            (
                s.fence[n],
                s.owner_log[n],
                s.evidence & bit != 0,
                s.stored & bit != 0,
                s.pending & bit != 0,
                s.repairing & bit != 0,
                s.admitted & bit != 0,
                (s.deleted & bit != 0, s.cls & bit != 0, s.seen & bit != 0),
                flags(s.saw),
                flags(s.recorded),
                flags(s.looked),
                (
                    flags(s.promised),
                    flags(s.logged),
                    flags(s.lost),
                    flags(s.stands),
                    s.empty & bit != 0,
                    s.told & bit != 0,
                ),
            )
        };
        let mut order: Vec<usize> = (0..NODES).collect();
        order.sort_by_key(|&n| key(n));
        let rename = |bits: u8| {
            (0..NODES)
                .filter(|&j| bits & (1 << order[j]) != 0)
                .fold(0u8, |a, j| a | 1 << j)
        };
        let old = s;
        let mut t = old;
        t.stored = rename(old.stored);
        t.evidence = rename(old.evidence);
        t.pending = rename(old.pending);
        t.repairing = rename(old.repairing);
        t.admitted = rename(old.admitted);
        t.deleted = rename(old.deleted);
        t.cls = rename(old.cls);
        t.seen = rename(old.seen);
        (t.empty, t.told) = (rename(old.empty), rename(old.told));
        for (j, &i) in order.iter().enumerate() {
            t.fence[j] = old.fence[i];
            t.owner_log[j] = old.owner_log[i];
        }
        for c in 0..self.claims {
            t.saw[c] = rename(old.saw[c]);
            t.lost[c] = rename(old.lost[c]);
            t.stands[c] = rename(old.stands[c]);
            t.recorded[c] = rename(old.recorded[c]);
            t.looked[c] = rename(old.looked[c]);
            t.promised[c] = rename(old.promised[c]);
            t.logged[c] = rename(old.logged[c]);
        }
        t
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.closed {
            if self.lifecycle && s.generation == 0 {
                // (a node that applied the delete holds no owner's log, and a fence below every
                // epoch of the new generation: the floor, here 0, which acts alike, the epochs
                // starting above `FLOOR`)
                let mut t = State {
                    generation: 1,
                    ..Default::default()
                };
                if self.stale {
                    (t.fence, t.owner_log) = (s.fence, s.owner_log);
                }
                if !self.r.new_generation {
                    t.writer_acked = s.writer_acked;
                    t.written_first = s.written_first;
                }
                out.push(t);
            }
            return;
        }
        if !self.extended {
            // The draft model's direct store: a durable writer copy on a node.
            for n in 0..NODES {
                let bit = 1 << n;
                if s.stored & bit == 0 {
                    let mut t = *s;
                    t.stored |= bit;
                    t.evidence |= bit;
                    t.admitted |= bit;
                    if !t.writer_acked && self.ack(&t) {
                        t.writer_acked = true;
                        if !t.promised_any {
                            t.written_first = true;
                        }
                    }
                    out.push(t);
                }
            }
        } else {
            // Writer admission: local write or peer replication (`Node::append`,
            // `Node::replicate`); repair of a held copy (`Node::repair_peer`) is not admission.
            for n in 0..NODES {
                let bit = 1 << n;
                if s.pending & bit != 0 || s.repairing & bit != 0 || s.stored & bit != 0 {
                    continue;
                }
                let classed = self.class && self.r.class_refuses && s.cls & bit != 0;
                let ask = self.r.empty_asks && s.empty & bit != 0;
                if s.evidence & bit == 0
                    && !classed
                    && !ask
                    && !(self.r.owner_refuses_write && self.has_promised(s, n))
                {
                    // local admission, or a peer's replication from an origin holding it
                    let mut t = *s;
                    t.pending |= bit;
                    out.push(t);
                }
                // repair from another stored node: never refused by a promise (the copy is
                // already in the stream, on its source), and never an acknowledgement
                if (0..NODES).any(|src| src != n && s.stored & (1 << src) != 0) {
                    let mut t = *s;
                    t.repairing |= bit;
                    out.push(t);
                }
            }
            // Deliver: pending write becomes durable, or is dropped by commit-time validation.
            for n in 0..NODES {
                let bit = 1 << n;
                if s.pending & bit == 0 {
                    continue;
                }
                let mut t = *s;
                t.pending &= !bit;
                let refused =
                    self.r.owner_refuses_write && self.r.commit_check && self.has_promised(s, n);
                if !refused {
                    t.stored |= bit;
                    t.evidence |= bit;
                    t.admitted |= bit;
                    if !t.writer_acked && self.ack(&t) {
                        t.writer_acked = true;
                        if !t.promised_any {
                            t.written_first = true;
                        }
                    }
                }
                out.push(t);
            }
            // Repaired: the repair's copy is durable, as evidence, not as an acknowledgement.
            for n in 0..NODES {
                let bit = 1 << n;
                if s.repairing & bit == 0 {
                    continue;
                }
                let mut t = *s;
                t.repairing &= !bit;
                t.stored |= bit;
                t.evidence |= bit;
                out.push(t);
            }
        }
        // WipePromised(n): node `n`, which promised, comes back empty, once. (Not one alone with the
        // batch: what a one-copy acknowledgement loses with its only disk is no matter of fences.)
        if self.wipe_promised {
            for n in 0..NODES {
                let bit = 1 << n;
                let kept = s.evidence & bit == 0 || s.stored & !bit != 0;
                if !s.wiped && s.fence[n] != 0 && kept {
                    let mut t = *s;
                    (t.fence[n], t.owner_log[n]) = (0, 0);
                    (t.stored, t.evidence) = (s.stored & !bit, s.evidence & !bit);
                    (t.admitted, t.pending) = (s.admitted & !bit, s.pending & !bit);
                    for c in 0..self.claims {
                        t.lost[c] |= s.recorded[c] & bit;
                        t.looked[c] |= s.recorded[c] & bit;
                    }
                    (t.empty, t.wiped) = (bit, true);
                    out.push(t);
                }
                // AskAll(n): each other node answers. The fence of the owner whose log one holds,
                // else the lowest, none if a node holds none: a claim no node handed a log owns
                // the stream only once every node promised it (`fences::fence_of`).
                if s.empty & bit != 0 {
                    let others = || (0..NODES).filter(|&m| m != n);
                    let owner = others().map(|m| s.owner_log[m]).max().unwrap_or(0);
                    let least = others().map(|m| s.fence[m]).min().unwrap_or(0);
                    let mut t = *s;
                    (t.empty, t.fence[n]) = (0, if owner > 0 { owner } else { least });
                    t.told |= if t.fence[n] > 0 { bit } else { 0 };
                    out.push(t);
                }
                // Ask(n, m): one of them alone answers, and what fence it holds is taken.
                for m in (0..NODES).filter(|&m| m != n && s.empty & bit != 0) {
                    let mut t = *s;
                    t.empty = 0;
                    if s.fence[m] > 0 {
                        t.fence[n] = s.fence[n].max(s.fence[m]);
                        t.told |= bit;
                    }
                    out.push(t);
                }
            }
        }
        // AdoptClass(n): node `n` goes by the list naming the owned class (`Node::adopt_list`);
        // with `adopt_clean`, refused while it holds a plain writer's batch or one on its way.
        if self.class {
            for n in 0..NODES {
                let bit = 1 << n;
                let held = (s.evidence | s.pending | s.repairing) & bit != 0;
                if s.cls & bit == 0 && !(self.r.adopt_clean && held) {
                    let mut t = *s;
                    t.cls |= bit;
                    out.push(t);
                }
                // Heard(n): the claim's node hears node `n`'s list (a repair pass)
                let heard = match s.cls & bit != 0 {
                    true => s.seen | bit,
                    false => s.seen & !bit,
                };
                if heard != s.seen {
                    let mut t = *s;
                    t.seen = heard;
                    out.push(t);
                }
                // Wipe(n): node `n` comes back empty on a config without the class (once, and
                // only a node that holds no promise: its fences are its own matter)
                if self.wipe && !s.wiped && s.cls & bit != 0 && s.fence[n] == 0 {
                    let mut t = *s;
                    if !self.r.restart_looks {
                        t.cls &= !bit;
                    }
                    (t.stored, t.evidence) = (s.stored & !bit, s.evidence & !bit);
                    (t.admitted, t.pending) = (s.admitted & !bit, s.pending & !bit);
                    t.repairing &= !bit;
                    t.wiped = true;
                    out.push(t);
                }
            }
        }
        // Trim: retention takes the batch; the writer log's end stays as evidence.
        if self.retention {
            for n in 0..NODES {
                let bit = 1 << n;
                if s.stored & bit != 0 {
                    let mut t = *s;
                    t.stored &= !bit;
                    t.admitted &= !bit;
                    if !self.r.trim_keeps_end {
                        t.evidence &= !bit;
                    }
                    out.push(t);
                }
            }
        }
        // Delete a node, and recreate the stream after a majority deleted it.
        if self.lifecycle && s.generation == 0 {
            for n in 0..NODES {
                let bit = 1 << n;
                if s.deleted & bit != 0 {
                    continue;
                }
                let mut t = *s;
                t.deleted |= bit;
                t.stored &= !bit;
                t.evidence &= !bit;
                t.pending &= !bit;
                t.repairing &= !bit;
                t.admitted &= !bit;
                t.owner_log[n] = 0;
                t.fence[n] = FLOOR;
                if t.deleted.count_ones() >= MAJORITY {
                    t.closed = true;
                }
                out.push(t);
            }
        }
        for c in 0..self.claims {
            let epoch = self.epoch(c, s);
            for n in 0..NODES {
                let bit = 1 << n;
                // `look_after` off: the look first, seeing writer evidence at that instant.
                if !self.r.look_after && s.looked[c] & bit == 0 && s.recorded[c] & bit == 0 {
                    let mut t = *s;
                    t.looked[c] |= bit;
                    if s.evidence & bit != 0 {
                        t.saw[c] |= bit;
                    }
                    out.push(t);
                }
                let can_record = self.r.look_after || s.looked[c] & bit != 0;
                // Record(c, n), and with `look_after` off its answer at once.
                if can_record && s.recorded[c] & bit == 0 && epoch > s.fence[n] {
                    let mut t = *s;
                    let fence0 = s.fence[n] == 0;
                    t.fence[n] = epoch;
                    t.promised_any = true;
                    t.recorded[c] |= bit;
                    if self.r.look_after {
                        if fence0 {
                            t.saw[c] |= bit;
                        }
                    } else {
                        let written = s.saw[c] & bit != 0;
                        if !self.refuses(written, s, n, fence0) {
                            t.promised[c] |= bit;
                            if self.logs(s, n, fence0) {
                                t.logged[c] |= bit;
                            }
                        }
                    }
                    out.push(t);
                }
                // Look(c, n): after the record, what the node holds now.
                if self.r.look_after && s.recorded[c] & bit != 0 && s.looked[c] & bit == 0 {
                    let mut t = *s;
                    t.looked[c] |= bit;
                    let written = s.evidence & bit != 0;
                    let fence0 = s.saw[c] & bit != 0;
                    if s.fence[n] <= epoch && !self.refuses(written, s, n, fence0) {
                        t.promised[c] |= bit;
                        if self.logs(s, n, fence0) {
                            t.logged[c] |= bit;
                        }
                    }
                    out.push(t);
                }
                // Adopt(c, n): the node takes the owner's log unless fenced past the epoch.
                if s.owns[c] && s.owner_log[n] < epoch && s.fence[n] <= epoch {
                    let mut t = *s;
                    t.owner_log[n] = epoch;
                    out.push(t);
                }
            }
            // Again(c, n): with the promises it needs, the claim asks each node for its promise
            // again. A node with a writer's batch by now refuses; one wiped since promises anew.
            // (A claim that found an owner's log asks nothing: every node was fenced before it.)
            let enough = s.promised[c].count_ones() >= self.need(s, c);
            let again = self.wipe_promised && self.r.asks_twice && s.logged[c] == 0;
            for n in (0..NODES).filter(|_| again && enough && !s.owns[c]) {
                let bit = 1 << n;
                let e = self.epoch(c, s);
                if s.promised[c] & !s.stands[c] & !s.evidence & bit != 0 && s.fence[n] <= e {
                    let mut t = *s;
                    t.fence[n] = e;
                    t.stands[c] |= bit;
                    t.lost[c] &= !bit;
                    out.push(t);
                }
            }
            // Own(c): the promises the claim needs, not a partial promise.
            let stood = !again || s.stands[c].count_ones() >= self.need(s, c);
            if !s.owns[c] && enough && stood {
                let mut t = *s;
                t.owns[c] = true;
                out.push(t);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        let mixed = self.extended && s.writer_acked && self.any_owns(s);
        if self.exclusive_first && mixed {
            return Err("ExclusiveMode");
        }
        if s.written_first && self.any_owns(s) {
            return Err("WriterStreamUnclaimed");
        }
        if mixed {
            return Err("ExclusiveMode");
        }
        Ok(())
    }
}

fn run_writer(
    r: Rules,
    claims: usize,
    retention: bool,
    lifecycle: bool,
    extended: bool,
) -> CheckResult {
    let k = match r.writer_majority {
        true => MAJORITY,
        false => 1,
    };
    check_safety(&OwnedWriter {
        r,
        claims,
        retention,
        lifecycle,
        extended,
        k,
        shortcut: false,
        exclusive_first: false,
        stale: false,
        class: false,
        wipe: false,
        wipe_promised: false,
    })
}

/// The fence-set rule's configs: a writer acknowledged on `k` nodes, two claims, the shortcut
/// of a claim that found an owner's log on; `ExclusiveMode` reported first.
fn run_k(r: Rules, k: u32) -> CheckResult {
    check_safety(&OwnedWriter {
        r,
        claims: 2,
        retention: false,
        lifecycle: false,
        extended: true,
        k,
        shortcut: true,
        exclusive_first: true,
        stale: false,
        class: false,
        wipe: false,
        wipe_promised: false,
    })
}

/// `run_k` with a node wiped once after it promised.
fn run_wiped_promised(r: Rules) -> CheckResult {
    check_safety(&OwnedWriter {
        r,
        claims: 2,
        retention: false,
        lifecycle: false,
        extended: true,
        k: 1,
        shortcut: true,
        exclusive_first: true,
        stale: false,
        class: false,
        wipe: false,
        wipe_promised: true,
    })
}

/// `run_k` with the stream's owned class, taken by each node at its own time.
fn run_classed(r: Rules) -> CheckResult {
    check_safety(&OwnedWriter {
        r,
        claims: 2,
        retention: false,
        lifecycle: false,
        extended: true,
        k: 1,
        shortcut: true,
        exclusive_first: true,
        stale: false,
        class: true,
        wipe: false,
        wipe_promised: false,
    })
}

/// `run_classed` with a node wiped once, back on a config without the class.
fn run_classed_wiped(r: Rules) -> CheckResult {
    check_safety(&OwnedWriter {
        r,
        claims: 2,
        retention: false,
        lifecycle: false,
        extended: true,
        k: 1,
        shortcut: true,
        exclusive_first: true,
        stale: false,
        class: true,
        wipe: true,
        wipe_promised: false,
    })
}

/// `run_k` across a delete and a recreation, the nodes that missed the delete left stale.
fn run_k_recreated(r: Rules) -> CheckResult {
    check_safety(&OwnedWriter {
        r,
        claims: 2,
        retention: false,
        lifecycle: true,
        extended: true,
        k: 1,
        shortcut: true,
        exclusive_first: true,
        stale: true,
        class: false,
        wipe: false,
        wipe_promised: false,
    })
}

/// `FENCE_SET` with the rules `f` changes.
fn fs(f: fn(&mut Rules)) -> Rules {
    let mut r = FENCE_SET;
    f(&mut r);
    r
}

/// `ALL` with the rules `f` turns off.
fn off(f: fn(&mut Rules)) -> Rules {
    let mut r = ALL;
    f(&mut r);
    r
}

// ---------------------------------------------------------------------------
// WriterCopies: a writer's stream while its copies grow
// ---------------------------------------------------------------------------
const WC_NODES: usize = 5;
const WC_ABC: u8 = 0b00111;
const WC_ABCDE: u8 = 0b11111;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct WCState {
    /// The writer's batch copies on the old list, and the writer-log evidence on any node.
    stored: u8,
    evidence: u8,
    /// Nodes that adopted, followed every peer under, and settled under the new list.
    adopted: u8,
    followed: u8,
    settled: u8,
    promised: u8,
    owns: bool,
}

struct WriterCopies {
    /// The nodes the writer's batch is acknowledged on, of the old list.
    k: u32,
    /// A peer log growing after a node followed it invalidates that node's follow, as the
    /// fresh follow in `hand_off` after `peers_go_by` does; off, current code's stale
    /// `followed` lets new nodes settle without seeing a writer batch stored after the pass.
    fresh_follow: bool,
    /// The fixed-list refusal from the draft writer model; off, main takes a claim even of a
    /// plainly written stream. This model keeps that rule a switch so the gap on main is a
    /// reproducible counterexample (`MC_owned_writer_copies_main`).
    refuse_written: bool,
    /// The fence-set rule on the new list: a claim needs `n - k + 1` of its `n` nodes (never
    /// fewer than a majority); off, a majority. `claim_short` takes one fewer.
    fence_set: bool,
    claim_short: bool,
    /// The list the writer's batch was acknowledged under, and the list the stream is raised
    /// or shrunk to.
    old: u8,
    new: u8,
}

impl WriterCopies {
    fn writer_acked(&self, s: &WCState) -> bool {
        (s.stored & self.old).count_ones() >= self.k
    }

    /// The promises of the new list's nodes a claim needs (`decide::claim_need`).
    fn need(&self) -> u32 {
        let n = self.new.count_ones();
        let majority = n / 2 + 1;
        if !self.fence_set {
            return majority;
        }
        majority.max(n + 1 - self.k) - u32::from(self.claim_short)
    }
}

impl Model for WriterCopies {
    type State = WCState;

    fn init(&self) -> Vec<WCState> {
        vec![WCState::default()]
    }

    fn next(&self, s: &WCState, out: &mut Vec<WCState>) {
        // The writer's copies on the old list.
        for n in 0..WC_NODES {
            let bit = 1 << n;
            if self.old & bit != 0 && s.stored & bit == 0 && s.adopted & bit == 0 {
                let mut t = *s;
                t.stored |= bit;
                t.evidence |= bit;
                if self.fresh_follow {
                    // (a peer's log grew: a node that followed before has to follow again)
                    t.followed &= bit;
                }
                out.push(t);
            }
        }
        // A node adopts the new list.
        for n in 0..WC_NODES {
            let bit = 1 << n;
            if s.adopted & bit == 0 {
                let mut t = *s;
                t.adopted |= bit;
                t.followed &= !bit;
                t.settled &= !bit;
                out.push(t);
            }
        }
        // Follow every peer's log under the new list (`Node::repair_pass`); a node follows
        // the writer-log evidence its peers hold.
        for n in 0..WC_NODES {
            let bit = 1 << n;
            if s.adopted & bit == 0 || s.settled & bit != 0 || s.followed & bit != 0 {
                continue;
            }
            let mut t = *s;
            t.followed |= bit;
            if (0..WC_NODES).any(|m| m != n && s.evidence & (1 << m) != 0) {
                t.evidence |= bit;
            }
            out.push(t);
        }
        // Settle under the new list: `followed` and `peers_go_by` (every node goes by the
        // new list; in this two-list model all adopted it).
        let all_adopted = s.adopted == (1 << WC_NODES) - 1;
        for n in 0..WC_NODES {
            let bit = 1 << n;
            if s.settled & bit != 0 || s.followed & bit == 0 || !all_adopted {
                continue;
            }
            let mut t = *s;
            t.settled |= bit;
            out.push(t);
        }
        // A claim's promise from a node of the new list, refused by a node holding writer-log
        // evidence when the draft rule is on; a new member promises after settling.
        for n in 0..WC_NODES {
            let bit = 1 << n;
            if self.new & bit == 0 || s.owns || s.settled & bit == 0 {
                continue;
            }
            if self.refuse_written && s.evidence & bit != 0 {
                continue;
            }
            let mut t = *s;
            t.promised |= bit;
            out.push(t);
        }
        if !s.owns && s.promised.count_ones() >= self.need() {
            let mut t = *s;
            t.owns = true;
            out.push(t);
        }
    }

    fn check_inv(&self, s: &WCState, _has_next: bool) -> Result<(), &'static str> {
        if s.owns && self.writer_acked(s) {
            return Err("ExclusiveMode");
        }
        Ok(())
    }
}

/// The stream raised from ABC to ABCDE, a majority's claim, the writer acknowledged on a
/// majority (`writer_majority`) or one node.
fn run_copies(writer_majority: bool, fresh_follow: bool, refuse_written: bool) -> CheckResult {
    check_safety(&WriterCopies {
        k: if writer_majority { 2 } else { 1 },
        fresh_follow,
        refuse_written,
        fence_set: false,
        claim_short: false,
        old: WC_ABC,
        new: WC_ABCDE,
    })
}

/// The fence-set rule's copy changes: the writer acknowledged on `k` nodes of `old`, the claim
/// on `new`.
fn run_copies_k(k: u32, fresh_follow: bool, claim_short: bool, old: u8, new: u8) -> CheckResult {
    check_safety(&WriterCopies {
        k,
        fresh_follow,
        refuse_written: true,
        fence_set: true,
        claim_short,
        old,
        new,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, spec, expect, run| Case {
        name,
        spec,
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let w = |name, expect, run| case(name, "OwnedWriter", expect, run);
    let c = |name, expect, run| case(name, "WriterCopies", expect, run);
    vec![
        w("owned_writer/MC_owned_writer", None, || {
            run_writer(ALL, 2, false, false, true)
        }),
        w(
            "owned_writer/MC_owned_writer_claimed",
            Some("WriterStreamUnclaimed"),
            || run_writer(off(|r| r.refuse_written = false), 2, false, false, false),
        ),
        w(
            "owned_writer/MC_owned_writer_look_first",
            Some("WriterStreamUnclaimed"),
            || run_writer(off(|r| r.look_after = false), 2, false, false, false),
        ),
        w(
            "owned_writer/MC_owned_writer_by_fence",
            Some("WriterStreamUnclaimed"),
            || run_writer(off(|r| r.by_log = false), 2, false, false, false),
        ),
        // A writer's batch acknowledged on one node (a legal copies = 1) and a claim whose
        // majority touches only the other two nodes.
        w(
            "owned_writer/MC_owned_writer_minority",
            Some("WriterStreamUnclaimed"),
            || run_writer(off(|r| r.writer_majority = false), 1, false, false, true),
        ),
        // A claim owns, then the writer gets a majority after it: without the reverse rule,
        // the nodes that promised ownership still store the plain write.
        w(
            "owned_writer/MC_owned_writer_owner_write",
            Some("ExclusiveMode"),
            || {
                run_writer(
                    off(|r| r.owner_refuses_write = false),
                    1,
                    false,
                    false,
                    true,
                )
            },
        ),
        // A write admitted before a promise is delivered after the claim owns, with no
        // commit-time revalidation.
        w(
            "owned_writer/MC_owned_writer_admitted_before_promise",
            Some("ExclusiveMode"),
            || run_writer(off(|r| r.commit_check = false), 1, false, false, true),
        ),
        w("owned_writer/MC_owned_writer_retention", None, || {
            run_writer(ALL, 1, true, false, true)
        }),
        // Retention takes the batch and its end is forgotten: a claim majority of nodes that
        // no longer show a writer log takes the writer's stream.
        w(
            "owned_writer/MC_owned_writer_trim_no_end",
            Some("WriterStreamUnclaimed"),
            || run_writer(off(|r| r.trim_keeps_end = false), 1, true, false, true),
        ),
        w("owned_writer/MC_owned_writer_recreate", None, || {
            run_writer(ALL, 1, false, true, true)
        }),
        // Recreation carries the deleted generation's acknowledgement facts into the new one.
        w(
            "owned_writer/MC_owned_writer_recreate_carries_ack",
            Some("WriterStreamUnclaimed"),
            || run_writer(off(|r| r.new_generation = false), 1, false, true, true),
        ),
        // Copies raised while new nodes follow every peer's log before they settle. Fresh
        // follow after those nodes are all on the list sees a writer batch stored after an
        // earlier pass (`MC_owned_writer_copies`); the stale follow of current code does not
        // (`MC_owned_writer_copies_stale_follow`), and main without the draft refusal rule
        // takes the claim even with evidence (`MC_owned_writer_copies_main`).
        c("owned_writer/MC_owned_writer_copies", None, || {
            run_copies(true, true, true)
        }),
        c(
            "owned_writer/MC_owned_writer_copies_stale_follow",
            Some("ExclusiveMode"),
            || run_copies(true, false, true),
        ),
        c(
            "owned_writer/MC_owned_writer_copies_main",
            Some("ExclusiveMode"),
            || run_copies(true, true, false),
        ),
        // Once new nodes follow every peer's log, even a one-copy writer acknowledgement is
        // learned by them; the fixed-list sub-majority case remains OwnedWriter's.
        c("owned_writer/MC_owned_writer_copies_minority", None, || {
            run_copies(false, true, true)
        }),
        // The fence-set rule (`decide::claim_need`): a writer acknowledged on `k` of the three
        // nodes, two claims, each needing `n - k + 1` promises unless one handed over an owner's
        // log. The code assumes `k = 1` (a claim needs every node); k = 2 and 3 are the rule
        // for any count. One too few, or the rule without the fixed-list refusal, or a raised
        // fence taken for an owner's log, each lets a claim take a writer's stream.
        w("owned_writer/MC_owned_writer_k1", None, || {
            run_k(FENCE_SET, 1)
        }),
        w("owned_writer/MC_owned_writer_k2", None, || {
            run_k(FENCE_SET, 2)
        }),
        w("owned_writer/MC_owned_writer_k3", None, || {
            run_k(FENCE_SET, 3)
        }),
        w(
            "owned_writer/MC_owned_writer_k1_short",
            Some("ExclusiveMode"),
            || run_k(fs(|r| r.claim_short = true), 1),
        ),
        w(
            "owned_writer/MC_owned_writer_k2_short",
            Some("ExclusiveMode"),
            || run_k(fs(|r| r.claim_short = true), 2),
        ),
        w(
            "owned_writer/MC_owned_writer_k1_claimed",
            Some("ExclusiveMode"),
            || run_k(fs(|r| r.refuse_written = false), 1),
        ),
        w(
            "owned_writer/MC_owned_writer_k1_look_first",
            Some("ExclusiveMode"),
            || run_k(fs(|r| r.look_after = false), 1),
        ),
        w(
            "owned_writer/MC_owned_writer_k1_by_fence",
            Some("ExclusiveMode"),
            || run_k(fs(|r| r.by_log = false), 1),
        ),
        w(
            "owned_writer/MC_owned_writer_k1_fence_as_log",
            Some("ExclusiveMode"),
            || run_k(fs(|r| r.owned_log = false), 1),
        ),
        // Across a delete and a recreation with a node that missed the delete: its owner's log
        // of the deleted generation is no sign the new one was claimed (`live_log`).
        w("owned_writer/MC_owned_writer_k1_recreate", None, || {
            run_k_recreated(FENCE_SET)
        }),
        w(
            "owned_writer/MC_owned_writer_k1_stale_log",
            Some("ExclusiveMode"),
            || run_k_recreated(fs(|r| r.live_log = false)),
        ),
        // The owned class (`Rules::owned`): a node going by it refuses plain writes, takes it
        // only while it holds no plain batch, and a claim needs a majority by it once every
        // node goes by it. Each rule off lets a claim take a stream a writer acknowledged on
        // one node.
        w("owned_writer/MC_owned_writer_class", None, || {
            run_classed(FENCE_SET)
        }),
        w(
            "owned_writer/MC_owned_writer_class_takes_writes",
            Some("ExclusiveMode"),
            || run_classed(fs(|r| r.class_refuses = false)),
        ),
        w(
            "owned_writer/MC_owned_writer_class_over_a_batch",
            Some("ExclusiveMode"),
            || run_classed(fs(|r| r.adopt_clean = false)),
        ),
        w(
            "owned_writer/MC_owned_writer_class_by_promisers",
            Some("ExclusiveMode"),
            || run_classed(fs(|r| r.class_settled = false)),
        ),
        w("owned_writer/MC_owned_writer_class_wiped", None, || {
            run_classed_wiped(FENCE_SET)
        }),
        w(
            "owned_writer/MC_owned_writer_class_wiped_fresh",
            Some("ExclusiveMode"),
            || run_classed_wiped(fs(|r| r.restart_looks = false)),
        ),
        // A node that promised, wiped and back empty, takes a plain write beside the owner, unless it
        // asks another node first and a claim checks its promises stand.
        w("owned_writer/MC_owned_writer_wiped_promised", None, || {
            run_wiped_promised(FENCE_SET)
        }),
        w(
            "owned_writer/MC_owned_writer_wiped_promised_unasked",
            Some("ExclusiveMode"),
            || run_wiped_promised(fs(|r| r.empty_asks = false)),
        ),
        w(
            "owned_writer/MC_owned_writer_wiped_promised_once",
            Some("ExclusiveMode"),
            || run_wiped_promised(fs(|r| r.asks_twice = false)),
        ),
        // The same rule while the copies change: on a raise every old node is in the new list,
        // so a claim of all of it meets the writer's node even with the stale follow; on a
        // shrink the writer's node may leave, and only the fresh follow carries its evidence.
        c("owned_writer/MC_owned_writer_copies_k1", None, || {
            run_copies_k(1, true, false, WC_ABC, WC_ABCDE)
        }),
        c("owned_writer/MC_owned_writer_copies_k1_stale", None, || {
            run_copies_k(1, false, false, WC_ABC, WC_ABCDE)
        }),
        c(
            "owned_writer/MC_owned_writer_copies_k1_short",
            Some("ExclusiveMode"),
            || run_copies_k(1, false, true, WC_ABC, WC_ABCDE),
        ),
        c(
            "owned_writer/MC_owned_writer_copies_shrink_k1",
            None,
            || run_copies_k(1, true, false, WC_ABCDE, WC_ABC),
        ),
        c(
            "owned_writer/MC_owned_writer_copies_shrink_stale",
            Some("ExclusiveMode"),
            || run_copies_k(1, false, false, WC_ABCDE, WC_ABC),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_writer_refuses_only_without_an_owner_log_or_by_fence() {
        let m = OwnedWriter {
            r: ALL,
            claims: 2,
            retention: false,
            lifecycle: false,
            extended: true,
            k: 2,
            shortcut: false,
            exclusive_first: false,
            stale: false,
            class: false,
            wipe: false,
            wipe_promised: false,
        };
        let s = State::default();
        assert!(m.refuses(true, &s, 0, true));
        assert!(!m.refuses(false, &s, 0, true));
        let mut with_log = s;
        with_log.owner_log[0] = 1;
        assert!(!m.refuses(true, &with_log, 0, true));
        let by_fence = OwnedWriter {
            r: off(|r| r.by_log = false),
            ..m
        };
        assert!(!by_fence.refuses(true, &with_log, 0, false));
        assert!(by_fence.refuses(true, &with_log, 0, true));
    }

    #[test]
    fn owned_writer_counts_an_ack_at_one_copy_only_without_the_majority_rule() {
        let majority = OwnedWriter {
            r: ALL,
            claims: 1,
            retention: false,
            lifecycle: false,
            extended: true,
            k: 2,
            shortcut: false,
            exclusive_first: false,
            stale: false,
            class: false,
            wipe: false,
            wipe_promised: false,
        };

        let mut s = State {
            stored: 0b001,
            admitted: 0b001,
            ..Default::default()
        };
        assert!(!majority.ack(&s));
        let one = OwnedWriter { k: 1, ..majority };
        assert!(one.ack(&s));
        // (a repaired copy is stored, never an acknowledgement: `Repaired`)
        s.stored = 0b011;
        assert!(!majority.ack(&s));
        s.admitted = 0b011;
        assert!(majority.ack(&s));
    }

    #[test]
    fn owned_writer_states_alike_nodes_canonicalize_to_one() {
        let m = OwnedWriter {
            r: ALL,
            claims: 2,
            retention: false,
            lifecycle: false,
            extended: true,
            k: 2,
            shortcut: false,
            exclusive_first: false,
            stale: false,
            class: false,
            wipe: false,
            wipe_promised: false,
        };
        let with = |n: usize| State {
            stored: 1 << n,
            evidence: 1 << n,
            ..Default::default()
        };
        assert_eq!(m.canonicalize(with(0)), m.canonicalize(with(1)));
        assert_eq!(m.canonicalize(with(1)), m.canonicalize(with(2)));
        let two = State {
            stored: 0b011,
            evidence: 0b011,
            pending: 0b100,
            ..Default::default()
        };
        let mut permuted = two;
        let p = |x: u8| {
            // swap node 0 and 2
            (x & 0b010) | ((x & 0b001) << 2) | ((x & 0b100) >> 2)
        };
        permuted.stored = p(two.stored);
        permuted.evidence = p(two.evidence);
        permuted.pending = p(two.pending);
        assert_eq!(m.canonicalize(two), m.canonicalize(permuted));
    }

    #[test]
    fn writer_copies_ack_requires_the_old_list_majority_with_the_rule() {
        let m = WriterCopies {
            k: 2,
            fresh_follow: true,
            refuse_written: true,
            fence_set: false,
            claim_short: false,
            old: WC_ABC,
            new: WC_ABCDE,
        };
        let mut s = WCState {
            stored: 0b001,
            ..Default::default()
        };
        assert!(!m.writer_acked(&s));
        s.stored = 0b011;
        assert!(m.writer_acked(&s));
        let one = WriterCopies { k: 1, ..m };
        s.stored = 0b001;
        assert!(one.writer_acked(&s));
    }

    /// Why: the fence-set rule's arithmetic is the rule (`decide::claim_need`): `n - k + 1`,
    /// never below a majority, one fewer with `claim_short`, a majority once a promise handed
    /// over an owner's log, and on a list change the new list's count.
    #[test]
    fn a_claim_needs_n_minus_k_plus_one_and_a_majority_once_owned() {
        let m = |k, r| OwnedWriter {
            r,
            claims: 2,
            retention: false,
            lifecycle: false,
            extended: true,
            k,
            shortcut: true,
            exclusive_first: true,
            stale: false,
            class: false,
            wipe: false,
            wipe_promised: false,
        };
        let s = State::default();
        let needs = |r: Rules| [1, 2, 3].map(|k| m(k, r).need(&s, 0));
        assert_eq!(needs(FENCE_SET), [3, 2, 2]);
        assert_eq!(needs(fs(|r| r.claim_short = true)), [2, 1, 1]);
        assert_eq!(needs(ALL), [2, 2, 2]);
        let logged = State {
            logged: [0, 0b100],
            ..s
        };
        assert_eq!(m(1, FENCE_SET).need(&logged, 0), 3);
        assert_eq!(m(1, FENCE_SET).need(&logged, 1), 2);
        let no_shortcut = OwnedWriter {
            shortcut: false,
            ..m(1, FENCE_SET)
        };
        assert_eq!(no_shortcut.need(&logged, 1), 3);
        // a granted promise tells the claim of an owner's log, or with `owned_log` off of any
        // fence raised before
        let with_log = State {
            owner_log: [0, 1, 0],
            ..s
        };
        assert!(m(1, FENCE_SET).logs(&with_log, 1, false));
        assert!(!m(1, FENCE_SET).logs(&with_log, 0, false));
        let by_fence = m(1, fs(|r| r.owned_log = false));
        assert!(by_fence.logs(&s, 0, false));
        assert!(!by_fence.logs(&with_log, 1, true));
        let wc = |k, claim_short, new| WriterCopies {
            k,
            fresh_follow: true,
            refuse_written: true,
            fence_set: true,
            claim_short,
            old: WC_ABC,
            new,
        };
        assert_eq!(wc(1, false, WC_ABCDE).need(), 5);
        assert_eq!(wc(2, false, WC_ABCDE).need(), 4);
        assert_eq!(wc(3, false, WC_ABCDE).need(), 3);
        assert_eq!(wc(1, true, WC_ABCDE).need(), 4);
        assert_eq!(wc(1, false, WC_ABC).need(), 3);
        assert_eq!(
            WriterCopies {
                fence_set: false,
                ..wc(1, false, WC_ABCDE)
            }
            .need(),
            3
        );
    }

    /// Each `pr` case's states, pinned (the checker is a serial BFS, so a failing case's count to
    /// its counterexample is fixed too): a step, a rule or the symmetry reduction changed changes
    /// them, as a mutant of `next` or `canonicalize` does without changing a verdict.
    const DISTINCT: [(&str, usize); 40] = [
        ("owned_writer/MC_owned_writer", 53257),
        ("owned_writer/MC_owned_writer_claimed", 1115),
        ("owned_writer/MC_owned_writer_look_first", 2683),
        ("owned_writer/MC_owned_writer_by_fence", 2127),
        ("owned_writer/MC_owned_writer_minority", 541),
        ("owned_writer/MC_owned_writer_owner_write", 725),
        ("owned_writer/MC_owned_writer_admitted_before_promise", 725),
        ("owned_writer/MC_owned_writer_retention", 6050),
        ("owned_writer/MC_owned_writer_trim_no_end", 2138),
        ("owned_writer/MC_owned_writer_recreate", 8099),
        ("owned_writer/MC_owned_writer_recreate_carries_ack", 7103),
        ("owned_writer/MC_owned_writer_copies", 6627),
        ("owned_writer/MC_owned_writer_copies_stale_follow", 23248),
        ("owned_writer/MC_owned_writer_copies_main", 13664),
        ("owned_writer/MC_owned_writer_copies_minority", 6627),
        ("owned_writer/MC_owned_writer_k1", 30411),
        ("owned_writer/MC_owned_writer_k2", 61841),
        ("owned_writer/MC_owned_writer_k3", 59640),
        ("owned_writer/MC_owned_writer_k1_short", 4351),
        ("owned_writer/MC_owned_writer_k2_short", 3445),
        ("owned_writer/MC_owned_writer_k1_claimed", 11845),
        ("owned_writer/MC_owned_writer_k1_look_first", 20509),
        ("owned_writer/MC_owned_writer_k1_by_fence", 15806),
        ("owned_writer/MC_owned_writer_k1_fence_as_log", 7609),
        ("owned_writer/MC_owned_writer_k1_recreate", 505585),
        ("owned_writer/MC_owned_writer_k1_stale_log", 434758),
        ("owned_writer/MC_owned_writer_class", 182119),
        ("owned_writer/MC_owned_writer_class_takes_writes", 418067),
        ("owned_writer/MC_owned_writer_class_over_a_batch", 421058),
        ("owned_writer/MC_owned_writer_class_by_promisers", 33059),
        ("owned_writer/MC_owned_writer_class_wiped", 333827),
        ("owned_writer/MC_owned_writer_class_wiped_fresh", 406235),
        ("owned_writer/MC_owned_writer_wiped_promised", 604145),
        (
            "owned_writer/MC_owned_writer_wiped_promised_unasked",
            478131,
        ),
        ("owned_writer/MC_owned_writer_wiped_promised_once", 172721),
        ("owned_writer/MC_owned_writer_copies_k1", 6522),
        ("owned_writer/MC_owned_writer_copies_k1_stale", 23286),
        ("owned_writer/MC_owned_writer_copies_k1_short", 23298),
        ("owned_writer/MC_owned_writer_copies_shrink_k1", 24880),
        ("owned_writer/MC_owned_writer_copies_shrink_stale", 53270),
    ];

    /// Every config the checker's `pr` run takes (`cases()`), as the other models' tests do: the
    /// design holds and each rule's off config violates the invariant it is for, in the states
    /// pinned. cargo-mutants runs tests, not the `pr` command: its mutants of the model's own
    /// transitions (`next`, `canonicalize`, the quorum arithmetic) survived the unit tests above.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let cases: Vec<_> = cases().into_iter().filter(|c| !c.nightly).collect();
        assert_eq!(cases.len(), DISTINCT.len(), "a case not pinned");
        for (c, (name, states)) in cases.into_iter().zip(DISTINCT) {
            assert_eq!(c.name, name);
            let r = (c.run)();
            assert_eq!((r.violated, r.distinct), (c.expect, states), "{name}");
        }
    }
}
