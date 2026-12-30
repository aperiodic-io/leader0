//! Forks of owned streams on the cell: `OwnerReq::Fork { from: A, at, to: B, epoch }` copies A's
//! first `at` committed events into B, each at its own seq, then the fork event `{from: A, at}` at
//! seq `at`; B's own events follow from `at + 1`. The protocol is the old engine's (`fork.rs` here,
//! `fork::fork` in crates/node-agents/src/fork.rs, `fork_resume` / `resume_step` in
//! crates/wire-agents/src/fork.rs), unchanged; what is new is where it runs. Modelled before it is
//! built (AGENTS.md, Formal verification 5). The code is `serve::fork` (crates/cell/src/serve/fork.rs),
//! on the node asked (its ops go to the leader), taking `OwnerReq::Fork` after `serve::own`'s checks
//! and a barrier: `Node::fork` is `Start(c)`'s read, `fork_look` its compare, `fork_claim` `Claim(c)`,
//! `fork_done` `Claimed(c)` (`same_len`, `unchanged`) and the answers, `fork_copy` `Copy(c)` and
//! `Finish(c)` (`same_from` in `fork_moved`), `fork_write` their `Op::Own`. Its model test is
//! crates/cell/src/node/model_node/model_fork.rs (`forks_on_a_cell_keep_the_models_invariants`,
//! three nodes over TCP), beside the old engine's fork tests as a cell's and one per rule the
//! interleavings seldom reach (`a_fork_whose_stream_is_written_again_as_it_claims_...`,
//! `a_fork_whose_source_is_deleted_as_it_copies_...`, `a_fork_at_or_below_its_stream_s_owner_s_epoch_...`). It reads A and B as `owner_read`
//! does (the table: what is committed and applied), off the cell's loop, so ops commit between
//! its reads and its ops; and it writes the copy as the cell's own ops, as `serve::own` puts them:
//! `Op::Claim` (`u64 epoch | stream`) and `Op::Own` (`u64 expect | ckpt | batch`), applied by
//! `Table::claim` and `Table::own`, which answer the request's origin as they apply it.
//!
//! The cell's log: a leader proposes ops (the tail), and applies one only once it is committed
//! (`Commit`), answering its origin then. A leader that dies leaves its tail, of which the next
//! leader commits a prefix and loses the rest, answering nobody (`LeaderDie(k)`); every fork
//! attempt it ran dies with it, and its client asks again on the next. B's table (crates/cell's
//! `Table`): `claim` takes an epoch not below B's delete floor and above its owner's (rule
//! `claim_above`), and answers B's length; `own` refuses an op below the floor or the owner's
//! epoch (rule `fence`), and anywhere but at the owner's length (rule `at_len`); `delete`, by an
//! epoch not below the owner's, sets the floor above the newest epoch and clears B (its owner's
//! events are taken back; nothing else takes one back).
//!
//! A is kept as `fork.rs` has it, at a small bound: `AAppend`, `ACommit`, `ATakeover` (its owner
//! appends, the cell commits, a new owner supersedes the uncommitted tail its leader lost), and
//! `ADelete` (`Table::delete` of A, once: its events are taken back, and its next owner writes
//! from seq 0 at an epoch above the floor). That its ops share the cell's log with B's is left
//! out: the copy reads A only as applied.
//!
//! Actions (the step of `serve::fork` each is):
//! - `Start(c)`: ask `c` (a request, or one asked again after its leader died or while an earlier
//!   one still copies; any `at` up to A's committed end, past it `BeyondEnd`) reads B as the table
//!   holds it and compares it with A (`fork_resume`): this fork whole answers done and takes nothing
//!   over, a prefix of A's committed events resumes, anything else is `Exists` / `Conflict`. To
//!   resume it keeps B's length and floor, and A's, as it read them.
//! - `Claim(c)`: proposes `Op::Claim` at the ask's epoch, any of `1..=EPOCHS` (an `OwnerReq::Fork`
//!   sent again names the same one; a slow clock's is below the owner's); ops of others commit
//!   between its `Start` and this.
//! - `Claimed(c)` (in `Commit`): `Table::claim`'s `Claimed { len }` is the length it compared (rule
//!   `same_len`, the old engine's `next_seq(&o) == k`) of the B it compared (rule `unchanged`);
//!   else, or refused (`Fenced`, `Deleted`), it asks again (the old engine's "{to} changed as it
//!   was compared: ask again").
//! - `Copy(c)`: proposes A's next committed event, of the A it compared (rule `same_from`: A
//!   deleted since, it asks again), at B's next seq (`Op::Own`), without waiting for the one
//!   before (a leader's rounds are pipelined).
//! - `Finish(c)`: proposes the fork event at `at`; the ask is answered done (`OwnerResp::Forked`)
//!   when it is applied.
//! - `Own(c)`: the caller then appends B's own events at that epoch (`serve::own`).
//! - `Claim`, `Write`: another client claims B, at any epoch, and appends at it, mid-copy;
//!   `Delete`: B is deleted (`Table::delete`, by the top epoch: one below the owner's is refused and
//!   changes nothing).
//! - `Commit`, `LeaderDie(k)`: above.
//!
//! Invariants: `ForkExact` (a fork answered done, B not deleted since: B's first `at` are the
//! committed events of one A, as it is or as it was before its delete, at their seqs, the fork
//! event at `at`, and nothing copied past it), `AckKept` (every append B's table acknowledged since
//! B's delete, a fork event included, is there, at its seq, once), and `fork.rs`'s
//! `CommittedOnly`, `NoSuperseded`, `PrefixIntact`, `Provenance`, `Fenced`. `Resumed` is no
//! invariant: `MC_cell_fork_resumed` shows an ask that resumed over a prefix is answered done
//! (it fails as one is).
//!
//! Its rules, a switch each; each off fails:
//! - `fence`: `Table::own` refuses an op from below the owner's epoch (off: a stale attempt's op
//!   is taken after a newer claim; `Fenced`).
//! - `claim_above`: `Table::claim` takes only an epoch above the owner's (off: another client's
//!   claim at the ask's epoch is taken, its event lands at seq 0 and the ask's pipelined fork event
//!   after it; `Provenance`).
//! - `committed_only`: `at` is checked against A's committed end, and A is read only below it, from
//!   the table (off: an uncommitted event is copied; `CommittedOnly`).
//! - `stop_at`: the copy stops at `at`, and the fork event goes there (off: `Provenance`).
//! - `resume_len`: a resumed copy reads A from B's length (off: from 0; `PrefixIntact`).
//! - `check_prefix`: it resumes only over a prefix of A's committed events, or answers done on its
//!   own fork whole (off: over another client's events; `Provenance`).
//! - `read_committed`: B is read as the table holds it, not with the leader's proposed ops (off: an
//!   ask answers done on a fork event another ask proposed, before B holds it; `ForkExact`).
//! - `claim_new`: an ask claims B at its own epoch before it copies (off: it writes at B's owner's
//!   epoch as it read it, beside that owner, whose event lands under the copy; `Provenance`).
//! - `same_len`: it copies only once its claim is applied at the length it compared (off: its copy,
//!   pipelined after the claim, goes on past another owner's event appended between; `Provenance`).
//! - `unchanged`: it copies only if its claim is applied to the B it compared: B's floor as it read
//!   it (in the code its floor and runs, or B compared with A again under the claimed epoch) (off:
//!   B, A's seq 0 at its look, is deleted, another client claims it and writes one event, and the
//!   claim answers length 1; the copy goes on over it; `Provenance`).
//! - `same_from`: it copies from the A it compared: A's floor as it read it (off: A deleted
//!   mid-copy and written again, its new events copied after its old; `Provenance`).
//! - `ack_committed`: done is answered when the fork event is applied (off: when proposed, before B
//!   holds it; `ForkExact`).
//!
//! `AckKept` is `at_len`'s, and `fence`, `claim_above` and `same_len` keep it as well: an op below
//! the owner's length comes only from an owner fenced off, one beside another at its epoch, or one
//! that compared a shorter B; so `at_len` off alone passes, and with `claim_above` off too it
//! fails (`MC_cell_fork_overwrite`: the other client's event at the ask's epoch written over its
//! fork event). Reading B from the committed length, not a dead leader's
//! proposed tail, needs no switch of its own: a new leader never holds a dead one's lost ops (they
//! are lost to every node), and what it holds past its table is `read_committed`. A's superseded
//! events (`fork.rs`'s `hide_superseded`) are no rule here: the table holds none.
//!
//! Not modelled: a plain A, or `from == to` (refused before anything is read); a plain
//! (non-owner) append to B (`Table` refuses it on an owned stream, `Refusal::Other`); a tenant
//! moved between cells mid-fork (A and B are a tenant's, in its one cell); a copy op of more than
//! one event (one at a time is the finer interleaving); the duplicate answer of `Table::own` for a
//! batch sent again (each attempt's ops are its own epoch's); retention or a trim of A or B
//! mid-copy (it takes events off a stream's front and moves neither its length nor its floor: a
//! copy that reads a trimmed event of A finds none and fails, `BeyondEnd`; B's front was compared
//! already, and the copy writes only past its length).

use crate::checker::{Case, Model, check_safety};

/// A's seqs at most, and its owners' epochs (1..=, and one more after its delete).
const A_LEN: usize = 2;
const A_EPOCHS: u8 = 2;
/// A's events, its fork event, and one of B's own.
const B_LEN: usize = A_LEN + 2;
/// Asks at most, ops a leader holds proposed, and the epochs a claim or a delete of B names
/// (1..=, each picked freely: a repeated ask's, a slow clock's).
const COPIERS: usize = 2;
const TAIL: usize = 3;
const EPOCHS: u8 = 3;

// B's entries: 0 none; a copy of A's seq `src` written by A's owner of epoch `v`; the fork
// event naming `at`; another client's event; ask `c`'s caller's own event.
const COPY: u8 = 0x10;
const FORK: u8 = 0x80;
const FOREIGN: u8 = 0x40;
const OWN: u8 = 0x20;
/// An op's `e`: `Op::Claim` 0, `Op::Delete` this, else `Op::Own` of entry `e`.
const DEL: u8 = 1;

fn copy(src: usize, v: u8) -> u8 {
    COPY | (src as u8) << 2 | v
}

/// `Some((src, v))` for a copied entry.
fn copied(e: u8) -> Option<(usize, u8)> {
    (e & 0xF0 == COPY).then_some(((e >> 2 & 3) as usize, e & 3))
}

/// An op in the leader's tail: `Op::Claim` (`e` 0), `Op::Delete` (`e` `DEL`, by `epoch`) or
/// `Op::Own` of entry `e` at `first`, from `who` (an ask or its caller, `COPIERS` the other
/// client).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Op {
    epoch: u8,
    first: u8,
    e: u8,
    who: u8,
}

// Phases of an ask: not asked, compared (its claim not proposed), claim proposed, copying, fork
// event proposed, its caller owning B, over (refused, asked again, died with its leader, or its
// caller refused).
const IDLE: u8 = 0;
const READ: u8 = 1;
const CLAIMING: u8 = 2;
const COPYING: u8 = 3;
const FINISHING: u8 = 4;
const OWNING: u8 = 5;
const OVER: u8 = 6;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Copier {
    phase: u8,
    /// Answered done: 1, or 2 as B's table applied its fork event (`ForkExact` holds of it from
    /// then on, and `AckKept` of that event, until B is deleted).
    done: u8,
    epoch: u8,
    at: u8,
    /// B's seq of its next op, A's seq it copies next, and B's length, B's floor and A's deletes
    /// as it compared them.
    pos: u8,
    src: u8,
    k: u8,
    bf: u8,
    ag: u8,
    /// B's seq its fork event was applied at (`at` until it is), and its caller's own events
    /// acknowledged (from the one after).
    fat: u8,
    acked: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// A's owner's log (each entry its writer's epoch), its length, how much of it is committed,
    /// the owner's epoch.
    a_log: [u8; A_LEN],
    a_len: u8,
    a_committed: u8,
    a_epoch: u8,
    /// A's committed events before its delete, and its deletes (0 or 1).
    a_old: [u8; A_LEN],
    a_old_committed: u8,
    a_gen: u8,
    /// B as the table holds it: its events, its owner's length, its owner's epoch (0: none), and
    /// its delete floor.
    b_log: [u8; B_LEN],
    b_len: u8,
    b_epoch: u8,
    b_floor: u8,
    /// The leader's proposed ops, and leaders that died.
    tail: [Op; TAIL],
    tail_len: u8,
    deaths: u8,
    copiers: [Copier; COPIERS],
    /// The other client: 0 not started, 1 claim proposed, 2 owning, 3 over; its epoch, next seq,
    /// the length its claim was answered, and its events acknowledged.
    claimant: (u8, u8, u8, u8, u8),
    /// B's delete proposed.
    b_del: bool,
    /// An op from below B's owner's epoch was taken.
    zombie: bool,
}

#[derive(Clone, Copy)]
struct Rules {
    fence: bool,
    at_len: bool,
    claim_above: bool,
    committed_only: bool,
    stop_at: bool,
    resume_len: bool,
    check_prefix: bool,
    read_committed: bool,
    claim_new: bool,
    same_len: bool,
    unchanged: bool,
    same_from: bool,
    ack_committed: bool,
}

const ALL: Rules = Rules {
    fence: true,
    at_len: true,
    claim_above: true,
    committed_only: true,
    stop_at: true,
    resume_len: true,
    check_prefix: true,
    read_committed: true,
    claim_new: true,
    same_len: true,
    unchanged: true,
    same_from: true,
    ack_committed: true,
};

#[derive(Clone, Copy)]
struct CellFork {
    r: Rules,
    copiers: usize,
    claimant: bool,
    deaths: u8,
    /// A deleted (and owned again), B deleted, once each.
    del_a: bool,
    del_b: bool,
    /// Check that an ask that resumed over a prefix answers done (`Resumed` is that it did).
    reach: bool,
}

/// One ask, nothing else.
const ONE: CellFork = CellFork {
    r: ALL,
    copiers: 1,
    claimant: false,
    deaths: 0,
    del_a: false,
    del_b: false,
    reach: false,
};

/// B's seq `k` of `log` holds A's committed event `k`: of A as it is, or (`old`) as it was
/// before its delete.
fn holds_a(s: &State, log: &[u8; B_LEN], k: usize, old: bool) -> bool {
    let (a, n) = match old {
        false => (&s.a_log, s.a_committed),
        true => (&s.a_old, s.a_old_committed),
    };
    k < n as usize && log[k] == copy(k, a[k])
}

/// `log`'s first `n` are the first `n` committed events of one A: as it is, or as it was before
/// its delete.
fn prefix(s: &State, log: &[u8; B_LEN], n: usize) -> bool {
    let of = |old| (0..n).all(|k| holds_a(s, log, k, old));
    of(false) || (s.a_gen > 0 && of(true))
}

impl CellFork {
    fn propose(s: &mut State, op: Op) {
        s.tail[s.tail_len as usize] = op;
        s.tail_len += 1;
    }

    /// `Table::claim` / `Table::delete` / `Table::own` of `op`: Some(len) if taken (a claim's
    /// `Claimed { len }`).
    fn apply(&self, s: &mut State, op: Op) -> Option<u8> {
        if op.e == DEL {
            // (never owned, or deleted since: `Deleted(0)`, nothing changes)
            if s.b_epoch == 0 {
                return Some(0);
            }
            if op.epoch < s.b_epoch {
                return None;
            }
            s.b_floor = s.b_epoch + 1;
            (s.b_log, s.b_len, s.b_epoch) = ([0; B_LEN], 0, 0);
            // (what B acknowledged, and a fork answered done of it, are taken back with it)
            for cp in &mut s.copiers {
                (cp.done, cp.acked) = (0, 0);
            }
            (s.claimant.3, s.claimant.4) = (0, 0);
            return Some(s.b_floor);
        }
        // (`Refusal::Deleted`)
        if op.epoch < s.b_floor {
            return None;
        }
        if op.e == 0 {
            if self.r.claim_above && op.epoch <= s.b_epoch {
                return None;
            }
            s.b_epoch = op.epoch;
            return Some(s.b_len);
        }
        if s.b_epoch == 0 || op.epoch > s.b_epoch {
            return None;
        }
        if op.epoch < s.b_epoch {
            if self.r.fence {
                return None;
            }
            s.zombie = true;
        }
        let next = if self.r.at_len {
            op.first == s.b_len
        } else {
            op.first <= s.b_len
        };
        if !next || op.first as usize >= B_LEN {
            return None;
        }
        s.b_log[op.first as usize] = op.e;
        s.b_len = s.b_len.max(op.first + 1);
        Some(op.first)
    }

    /// The cell commits and applies its tail's first op, and answers its origin (`answer`).
    fn commit(&self, s: &mut State, answer: bool) {
        let op = s.tail[0];
        s.tail.copy_within(1.., 0);
        s.tail[TAIL - 1] = Op::default();
        s.tail_len -= 1;
        let got = self.apply(s, op);
        if !answer || op.e == DEL {
            return;
        }
        let w = op.who as usize;
        if w == COPIERS {
            let c = &mut s.claimant;
            match (op.e, got) {
                (0, Some(len)) => (c.0, c.2, c.3) = (2, len, len),
                (_, Some(_)) if c.0 == 2 => c.4 += 1,
                (_, None) => c.0 = 3,
                _ => {}
            }
            return;
        }
        let (r, floor) = (self.r, s.b_floor);
        let cp = &mut s.copiers[w];
        match cp.phase {
            CLAIMING | COPYING | FINISHING => match (op.e, got) {
                (_, None) => cp.phase = OVER,
                // "{to} changed as it was compared: ask again"
                (0, Some(len)) if r.same_len && len != cp.k => cp.phase = OVER,
                (0, Some(_)) if r.unchanged && floor != cp.bf => cp.phase = OVER,
                (0, Some(_)) if cp.phase == CLAIMING => cp.phase = COPYING,
                (e, Some(seq)) if e & FORK != 0 && cp.phase == FINISHING => {
                    (cp.phase, cp.done, cp.fat) = (OWNING, 2, seq)
                }
                _ => {}
            },
            OWNING if op.e & 0xF0 == OWN => match got {
                Some(_) => cp.acked += 1,
                None => cp.phase = OVER,
            },
            _ => {}
        }
    }

    /// B as ask `c` reads it: the table, or (rule `read_committed` off) with the leader's tail.
    fn view(&self, s: &State) -> ([u8; B_LEN], u8) {
        if self.r.read_committed {
            return (s.b_log, s.b_len);
        }
        let mut ns = *s;
        for op in &s.tail[..s.tail_len as usize] {
            self.apply(&mut ns, *op);
        }
        (ns.b_log, ns.b_len)
    }

    /// `fork_resume` of B as read, for a fork at `at`: Some(true) done, Some(false) copy on from
    /// B's length, None `Exists` / `Conflict`.
    fn resume(&self, s: &State, (log, len): ([u8; B_LEN], u8), at: u8) -> Option<bool> {
        let (at, len) = (at as usize, len as usize);
        let done = len > at && log[at] == FORK | at as u8;
        if !self.r.check_prefix {
            return Some(done);
        }
        let prefix = |n| (0..n).all(|k| holds_a(s, &log, k, false));
        if done && prefix(at) {
            Some(true)
        } else if len <= at && prefix(len) {
            Some(false)
        } else {
            None
        }
    }
}

impl Model for CellFork {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            a_epoch: 1,
            ..State::default()
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let r = self.r;
        // AAppend
        if (s.a_len as usize) < A_LEN {
            let mut ns = *s;
            ns.a_log[s.a_len as usize] = s.a_epoch;
            ns.a_len += 1;
            out.push(ns);
        }
        // ACommit
        if s.a_committed < s.a_len {
            let mut ns = *s;
            ns.a_committed += 1;
            out.push(ns);
        }
        // ATakeover: the uncommitted tail is superseded
        if s.a_epoch < A_EPOCHS {
            let mut ns = *s;
            ns.a_epoch += 1;
            ns.a_len = s.a_committed;
            out.push(ns);
        }
        // ADelete: A's events are taken back, and its next owner claims above the floor
        if self.del_a && s.a_gen == 0 {
            let mut ns = *s;
            (ns.a_old, ns.a_old_committed, ns.a_gen) = (s.a_log, s.a_committed, 1);
            (ns.a_log, ns.a_len, ns.a_committed) = ([0; A_LEN], 0, 0);
            ns.a_epoch += 1;
            out.push(ns);
        }
        // Commit
        if s.tail_len > 0 {
            let mut ns = *s;
            self.commit(&mut ns, true);
            out.push(ns);
        }
        // LeaderDie(k): the next leader commits k of the tail, answering nobody; the rest is lost
        if s.deaths < self.deaths {
            for k in 0..=s.tail_len {
                let mut ns = *s;
                for _ in 0..k {
                    self.commit(&mut ns, false);
                }
                ns.tail = [Op::default(); TAIL];
                ns.tail_len = 0;
                ns.deaths += 1;
                for cp in &mut ns.copiers {
                    if matches!(cp.phase, READ | CLAIMING | COPYING | FINISHING) {
                        cp.phase = OVER;
                    }
                }
                out.push(ns);
            }
        }
        let room = (s.tail_len as usize) < TAIL;
        let readable = if r.committed_only {
            s.a_committed
        } else {
            s.a_len
        };
        for c in 0..self.copiers {
            let cp = s.copiers[c];
            let who = c as u8;
            match cp.phase {
                // Start(c): asks come in turn (one asked again follows the one before)
                IDLE if c == 0 || s.copiers[c - 1].phase != IDLE => {
                    let b = self.view(s);
                    for at in 0..=readable {
                        let mut ns = *s;
                        let w = &mut ns.copiers[c];
                        (w.at, w.fat) = (at, at);
                        match self.resume(s, b, at) {
                            Some(true) => (w.phase, w.done) = (OVER, 1),
                            None => w.phase = OVER,
                            Some(false) => {
                                (w.pos, w.k, w.bf, w.ag) = (b.1, b.1, s.b_floor, s.a_gen);
                                w.src = if r.resume_len { b.1 } else { 0 };
                                if r.claim_new {
                                    w.phase = READ;
                                } else {
                                    (w.epoch, w.phase) = (s.b_epoch, COPYING);
                                }
                            }
                        }
                        out.push(ns);
                    }
                }
                // Claim(c): at any epoch
                READ if room => {
                    for epoch in 1..=EPOCHS {
                        let mut ns = *s;
                        (ns.copiers[c].epoch, ns.copiers[c].phase) = (epoch, CLAIMING);
                        Self::propose(
                            &mut ns,
                            Op {
                                epoch,
                                who,
                                ..Op::default()
                            },
                        );
                        out.push(ns);
                    }
                }
                CLAIMING | COPYING if cp.phase == COPYING || !r.same_len => {
                    let (epoch, first) = (cp.epoch, cp.pos);
                    let fits = room && (cp.pos as usize) < B_LEN;
                    let more = !r.stop_at || cp.src < cp.at;
                    if more && r.same_from && s.a_gen != cp.ag {
                        // Copy(c) of an A deleted since it compared: ask again
                        let mut ns = *s;
                        ns.copiers[c].phase = OVER;
                        out.push(ns);
                    } else if fits && more && cp.src < readable {
                        // Copy(c)
                        let mut ns = *s;
                        let e = copy(cp.src as usize, s.a_log[cp.src as usize]);
                        Self::propose(
                            &mut ns,
                            Op {
                                epoch,
                                first,
                                e,
                                who,
                            },
                        );
                        ns.copiers[c].pos += 1;
                        ns.copiers[c].src += 1;
                        out.push(ns);
                    }
                    // Finish(c)
                    let there = if r.stop_at {
                        cp.src == cp.at
                    } else {
                        cp.src >= cp.at
                    };
                    if fits && there {
                        let mut ns = *s;
                        let e = FORK | cp.at;
                        Self::propose(
                            &mut ns,
                            Op {
                                epoch,
                                first,
                                e,
                                who,
                            },
                        );
                        let w = &mut ns.copiers[c];
                        w.pos += 1;
                        if r.ack_committed {
                            w.phase = FINISHING;
                        } else {
                            (w.phase, w.done) = (OWNING, 1);
                        }
                        out.push(ns);
                    }
                }
                // Own(c)
                OWNING if room && (cp.pos as usize) < B_LEN => {
                    let mut ns = *s;
                    let (epoch, first, e) = (cp.epoch, cp.pos, OWN | who);
                    Self::propose(
                        &mut ns,
                        Op {
                            epoch,
                            first,
                            e,
                            who,
                        },
                    );
                    ns.copiers[c].pos += 1;
                    out.push(ns);
                }
                _ => {}
            }
        }
        if !room {
            return;
        }
        let who = COPIERS as u8;
        // Delete: B's, by the top epoch (one below the owner's is refused, and changes nothing)
        if self.del_b && !s.b_del {
            let mut ns = *s;
            ns.b_del = true;
            let (epoch, e) = (EPOCHS, DEL);
            Self::propose(
                &mut ns,
                Op {
                    epoch,
                    e,
                    who,
                    ..Op::default()
                },
            );
            out.push(ns);
        }
        if !self.claimant {
            return;
        }
        let (phase, epoch, pos, ..) = s.claimant;
        // Claim: at any epoch
        if phase == 0 {
            for epoch in 1..=EPOCHS {
                let mut ns = *s;
                (ns.claimant.0, ns.claimant.1) = (1, epoch);
                Self::propose(
                    &mut ns,
                    Op {
                        epoch,
                        who,
                        ..Op::default()
                    },
                );
                out.push(ns);
            }
        }
        // Write
        if phase == 2 && (pos as usize) < B_LEN {
            let mut ns = *s;
            let (first, e) = (pos, FOREIGN);
            Self::propose(
                &mut ns,
                Op {
                    epoch,
                    first,
                    e,
                    who,
                },
            );
            ns.claimant.2 += 1;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        let (b, len) = (&s.b_log, s.b_len as usize);
        let holds =
            |from: usize, n: u8, e: u8| (from..from + n as usize).all(|k| k < len && b[k] == e);
        let (_, _, _, from, n) = s.claimant;
        let mine = |(c, cp): (usize, &Copier)| {
            let at = cp.fat as usize;
            holds(at, (cp.done == 2) as u8, FORK | cp.at) && holds(at + 1, cp.acked, OWN | c as u8)
        };
        if !holds(from as usize, n, FOREIGN) || !s.copiers.iter().enumerate().all(mine) {
            return Err("AckKept");
        }
        if s.zombie {
            return Err("Fenced");
        }
        for k in 0..len {
            let e = b[k];
            if let Some((src, v)) = copied(e) {
                let of = |a: &[u8; A_LEN], n: u8| src < n as usize && v == a[src];
                let old = s.a_gen > 0;
                if !of(&s.a_log, s.a_committed) && !(old && of(&s.a_old, s.a_old_committed)) {
                    let held =
                        src < s.a_committed as usize || (old && src < s.a_old_committed as usize);
                    return Err(if held {
                        "NoSuperseded"
                    } else {
                        "CommittedOnly"
                    });
                }
                if src != k {
                    return Err("PrefixIntact");
                }
            }
            if e & FORK != 0 {
                let at = (e & !FORK) as usize;
                if at != k || !prefix(s, b, at) {
                    return Err("Provenance");
                }
            }
        }
        for cp in s.copiers.iter().filter(|cp| cp.done > 0) {
            let at = cp.at as usize;
            let past = (at + 1..len).any(|k| copied(b[k]).is_some() || b[k] & FORK != 0);
            if len <= at || b[at] != FORK | cp.at || !prefix(s, b, at) || past {
                return Err("ForkExact");
            }
            if self.reach && cp.k > 0 {
                return Err("Resumed");
            }
        }
        Ok(())
    }
}

/// `ALL` with the rules `f` turns off.
fn off(f: fn(&mut Rules)) -> Rules {
    let mut r = ALL;
    f(&mut r);
    r
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run| Case {
        name,
        spec: "CellFork",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        // a request and one asked again (each with any `at` and epoch), another client claiming
        // B, and a leader that dies
        case("cell_fork/MC_cell_fork", None, false, || {
            check_safety(&CellFork {
                copiers: 2,
                claimant: true,
                deaths: 1,
                ..ONE
            })
        }),
        // the same with B deleted once, and no leader dying
        case("cell_fork/MC_cell_fork_deletes", None, false, || {
            check_safety(&CellFork {
                copiers: 2,
                claimant: true,
                del_b: true,
                ..ONE
            })
        }),
        // two asks with A deleted once, and a leader that dies
        case("cell_fork/MC_cell_fork_a_deleted", None, false, || {
            check_safety(&CellFork {
                copiers: 2,
                deaths: 1,
                del_a: true,
                ..ONE
            })
        }),
        // two asks, the other client, B deleted, and a leader that dies
        case("cell_fork/Nightly_cell_fork", None, true, || {
            check_safety(&CellFork {
                copiers: 2,
                claimant: true,
                deaths: 1,
                del_b: true,
                ..ONE
            })
        }),
        // the other client's claim applied between a stale attempt's claim and its copy
        case(
            "cell_fork/MC_cell_fork_no_fence",
            Some("Fenced"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.fence = false),
                    claimant: true,
                    ..ONE
                })
            },
        ),
        // the other client's claim at the ask's epoch taken: its event lands at seq 0, the ask's
        // copy there is refused, and its pipelined fork event lands after it
        case(
            "cell_fork/MC_cell_fork_claim_below",
            Some("Provenance"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.claim_above = false),
                    claimant: true,
                    ..ONE
                })
            },
        ),
        // with the claim's check off as well, the other client's event at the ask's epoch is
        // written over the fork event B acknowledged
        case(
            "cell_fork/MC_cell_fork_overwrite",
            Some("AckKept"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| (r.at_len, r.claim_above) = (false, false)),
                    claimant: true,
                    ..ONE
                })
            },
        ),
        // A's uncommitted event copied
        case(
            "cell_fork/MC_cell_fork_uncommitted",
            Some("CommittedOnly"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.committed_only = false),
                    ..ONE
                })
            },
        ),
        // A's seq `at` copied, and the fork event after it
        case(
            "cell_fork/MC_cell_fork_past_at",
            Some("Provenance"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.stop_at = false),
                    ..ONE
                })
            },
        ),
        // asked again, it copies A's seq 0 at B's seq 1
        case(
            "cell_fork/MC_cell_fork_restart",
            Some("PrefixIntact"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.resume_len = false),
                    copiers: 2,
                    deaths: 1,
                    ..ONE
                })
            },
        ),
        // the other client's event at B's seq 0, and the fork resumed over it
        case(
            "cell_fork/MC_cell_fork_blind_resume",
            Some("Provenance"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.check_prefix = false),
                    claimant: true,
                    ..ONE
                })
            },
        ),
        // asked again while the first ask copies, it reads the fork event the first proposed
        // and answers done before B holds it
        case(
            "cell_fork/MC_cell_fork_proposed",
            Some("ForkExact"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.read_committed = false),
                    copiers: 2,
                    ..ONE
                })
            },
        ),
        // it writes at the other client's epoch, whose event lands at seq 0 before its fork event
        case(
            "cell_fork/MC_cell_fork_no_claim",
            Some("Provenance"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.claim_new = false),
                    claimant: true,
                    ..ONE
                })
            },
        ),
        // the other client's event between its look and its claim, and its copy pipelined past it
        case(
            "cell_fork/MC_cell_fork_moved_under",
            Some("Provenance"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.same_len = false),
                    claimant: true,
                    ..ONE
                })
            },
        ),
        // asked again over the first ask's copy of A's seq 0, B is deleted between its look and
        // its claim, the other client claims it and writes one event, and the claim answers
        // length 1: the copy goes on over it
        case(
            "cell_fork/MC_cell_fork_deleted_under",
            Some("Provenance"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.unchanged = false),
                    copiers: 2,
                    claimant: true,
                    del_b: true,
                    ..ONE
                })
            },
        ),
        // A deleted mid-copy and written again: its new seq 1 copied after its old seq 0
        case(
            "cell_fork/MC_cell_fork_from_gone",
            Some("Provenance"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.same_from = false),
                    del_a: true,
                    ..ONE
                })
            },
        ),
        // done answered as the fork event is proposed, before B holds it
        case(
            "cell_fork/MC_cell_fork_early_done",
            Some("ForkExact"),
            false,
            || {
                check_safety(&CellFork {
                    r: off(|r| r.ack_committed = false),
                    ..ONE
                })
            },
        ),
        // asked again after its leader died, over the copy the next leader committed, it is
        // answered done (`Resumed` is that it is reached)
        case(
            "cell_fork/MC_cell_fork_resumed",
            Some("Resumed"),
            false,
            || {
                check_safety(&CellFork {
                    copiers: 2,
                    deaths: 1,
                    reach: true,
                    ..ONE
                })
            },
        ),
    ]
}
