//! Forks of owned streams on the cell: `OwnerReq::Fork { from: A, at, to: B, epoch }` copies A's
//! first `at` committed events into B, each at its own seq, then the fork event `{from: A, at}` at
//! seq `at`; B's own events follow from `at + 1`. The protocol is the old engine's (`fork.rs` here,
//! `fork::fork` in crates/node-agents/src/fork.rs, `fork_resume` / `resume_step` in
//! crates/wire-agents/src/fork.rs), unchanged; what is new is where it runs. Modelled before it is
//! built (AGENTS.md, Formal verification 5). The code will be a `serve::fork` on the leader of B,
//! taking `OwnerReq::Fork` (today refused by name in `serve::own`): it reads A and B as `owner_read`
//! does (the table: what is committed and applied), and writes the copy as the cell's own ops, as
//! `serve::own` puts them: `Op::Claim` (`u64 epoch | stream`) and `Op::Own`
//! (`u64 expect | ckpt | batch`), applied by `Table::claim` and `Table::own`, which answer the
//! request's origin as they apply it.
//!
//! The cell's log: a leader proposes ops (the tail), and applies one only once it is committed
//! (`Commit`), answering its origin then. A leader that dies leaves its tail, of which the next
//! leader commits a prefix and loses the rest, answering nobody (`LeaderDie(k)`); every fork
//! attempt it ran dies with it, and its client asks again on the next. B's table is
//! `Table::claim` (an epoch above the owner's, else refused) and `Table::own` (refused below the
//! owner's epoch, rule `fence`, and anywhere but at the owner's length: nothing is ever taken back).
//!
//! A is kept as `fork.rs` has it, at a small bound: `AAppend`, `ACommit`, `ATakeover` (its owner
//! appends, the cell commits, a new owner supersedes the uncommitted tail its leader lost). That
//! its ops share the cell's log with B's is left out: the copy reads A only as applied.
//!
//! Actions (the step of `serve::fork` each will be):
//! - `Start(c)`: ask `c` (a request, or one asked again after its leader died or while an earlier
//!   one still copies; any `at` up to A's committed end, past it `BeyondEnd`) reads B as the table
//!   holds it and compares it with A (`fork_resume`): this fork whole answers done and takes nothing
//!   over, a prefix of A's committed events resumes, anything else is `Exists` / `Conflict`. To
//!   resume it proposes `Op::Claim` at the ask's epoch (each ask a new one).
//! - `Claimed(c)` (in `Commit`): `Table::claim`'s `Claimed { len }` is the length it compared, or
//!   it is refused (ask again), as the old engine's `next_seq(&o) == k`.
//! - `Copy(c)`: proposes A's next committed event at B's next seq (`Op::Own`), without waiting for
//!   the one before (a leader's rounds are pipelined).
//! - `Finish(c)`: proposes the fork event at `at`; the ask is answered done (`OwnerResp::Forked`)
//!   when it is applied.
//! - `Own(c)`: the caller then appends B's own events at that epoch (`serve::own`).
//! - `Claim`, `Write`: another client claims B and appends at its epoch, mid-copy.
//! - `Commit`, `LeaderDie(k)`: above.
//!
//! Invariants: `ForkExact` (a fork answered done: B's first `at` are A's committed events at their
//! seqs, the fork event at `at`, and nothing copied past it), `AckKept` (every append B's table
//! acknowledged is there, at its seq, once), and `fork.rs`'s `CommittedOnly`, `NoSuperseded`,
//! `PrefixIntact`, `Provenance`, `Fenced`.
//!
//! Its rules, a switch each; each off fails:
//! - `fence`: `Table::own` refuses an op from below the owner's epoch (off: a stale attempt's op
//!   is taken after a newer claim; `Fenced`).
//! - `committed_only`: `at` is checked against A's committed end, and A is read only below it, from
//!   the table (off: an uncommitted event is copied; `CommittedOnly`).
//! - `stop_at`: the copy stops at `at`, and the fork event goes there (off: `Provenance`).
//! - `resume_len`: a resumed copy reads A from B's length (off: from 0; `PrefixIntact`).
//! - `check_prefix`: it resumes only over a prefix of A's committed events, or answers done on its
//!   own fork whole (off: over another client's events; `Provenance`).
//! - `read_committed`: B is read as the table holds it, not with the leader's proposed ops (off: an
//!   ask answers done on a fork event its leader proposed, and lost; `ForkExact`).
//! - `claim_new`: an ask claims B at its own epoch before it copies (off: it writes at B's owner's
//!   epoch as it read it, beside that owner, whose event lands under the copy; `Provenance`).
//! - `same_len`: it copies only once its claim is applied at the length it compared (off: its copy,
//!   pipelined after the claim, goes on past another owner's event appended between; `Provenance`).
//! - `ack_committed`: done is answered when the fork event is applied (off: when proposed, and the
//!   leader dies with it; `ForkExact`).
//!
//! `AckKept` has no rule of the fork's that keeps it: it holds by `Table::own` taking an op only at
//! the owner's length and nothing in the cell taking one back. Reading B from the committed length,
//! not a dead leader's proposed tail, needs no switch of its own: a new leader never holds a dead
//! one's lost ops (they are lost to every node), and what it holds past its table is `read_committed`.
//! A's superseded events (`fork.rs`'s `hide_superseded`) are no rule here: the table holds none.
//!
//! Not modelled: a plain A, or `from == to` (refused before anything is read); a tenant moved
//! between cells mid-fork (A and B are a tenant's, in its one cell); a copy op of more than one
//! event (one at a time is the finer interleaving); the duplicate answer of `Table::own` for a
//! batch sent again (each attempt's ops are its own epoch's).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// A's seqs at most, and its owners' epochs (1..=).
const A_LEN: usize = 2;
const A_EPOCHS: u8 = 2;
/// A's events, its fork event, and one of B's own.
const B_LEN: usize = A_LEN + 2;
/// Asks at most, and ops a leader holds proposed.
const COPIERS: usize = 3;
const TAIL: usize = 3;

// B's entries: 0 none; a copy of A's seq `src` written by A's owner of epoch `v`; the fork
// event naming `at`; another client's event; ask `c`'s caller's own event.
const COPY: u8 = 0x10;
const FORK: u8 = 0x80;
const FOREIGN: u8 = 0x40;
const OWN: u8 = 0x20;

fn copy(src: usize, v: u8) -> u8 {
    COPY | (src as u8) << 2 | v
}

/// `Some((src, v))` for a copied entry.
fn copied(e: u8) -> Option<(usize, u8)> {
    (e & 0xF0 == COPY).then_some(((e >> 2 & 3) as usize, e & 3))
}

/// An op in the leader's tail: `Op::Claim` (`e` 0) or `Op::Own` of entry `e` at `first`, from
/// `who` (an ask or its caller, `COPIERS` the other client).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Op {
    epoch: u8,
    first: u8,
    e: u8,
    who: u8,
}

// Phases of an ask: not asked, claim proposed, copying, fork event proposed, its caller owning B,
// over (refused, died with its leader, or its caller refused).
const IDLE: u8 = 0;
const CLAIMING: u8 = 1;
const COPYING: u8 = 2;
const FINISHING: u8 = 3;
const OWNING: u8 = 4;
const OVER: u8 = 5;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Copier {
    phase: u8,
    /// Answered done (`ForkExact` holds of it from then on).
    done: bool,
    epoch: u8,
    at: u8,
    /// B's seq of its next op, A's seq it copies next, and the length it compared.
    pos: u8,
    src: u8,
    k: u8,
    /// Its caller's own events acknowledged (from `at + 1`).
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
    /// B as the table holds it: its events, its owner's length, and its owner's epoch (0: none).
    b_log: [u8; B_LEN],
    b_len: u8,
    b_epoch: u8,
    /// The leader's proposed ops, and leaders that died.
    tail: [Op; TAIL],
    tail_len: u8,
    deaths: u8,
    /// Epochs asked so far (each ask's and claim's a new one).
    epochs: u8,
    copiers: [Copier; COPIERS],
    /// The other client: 0 not started, 1 claim proposed, 2 owning, 3 over; its epoch, next seq,
    /// the length its claim was answered, and its events acknowledged.
    claimant: (u8, u8, u8, u8, u8),
    /// An op from below B's owner's epoch was taken.
    zombie: bool,
}

#[derive(Clone, Copy)]
struct Rules {
    fence: bool,
    committed_only: bool,
    stop_at: bool,
    resume_len: bool,
    check_prefix: bool,
    read_committed: bool,
    claim_new: bool,
    same_len: bool,
    ack_committed: bool,
}

const ALL: Rules = Rules {
    fence: true,
    committed_only: true,
    stop_at: true,
    resume_len: true,
    check_prefix: true,
    read_committed: true,
    claim_new: true,
    same_len: true,
    ack_committed: true,
};

struct CellFork {
    r: Rules,
    copiers: usize,
    claimant: bool,
    deaths: u8,
}

/// B's seq `k` of `log` holds A's committed event `k`.
fn holds_a(s: &State, log: &[u8; B_LEN], k: usize) -> bool {
    k < s.a_committed as usize && log[k] == copy(k, s.a_log[k])
}

impl CellFork {
    fn propose(s: &mut State, op: Op) {
        s.tail[s.tail_len as usize] = op;
        s.tail_len += 1;
    }

    /// `Table::claim` / `Table::own` of `op`: Some(len) if taken (a claim's `Claimed { len }`).
    fn apply(&self, s: &mut State, op: Op) -> Option<u8> {
        if op.e == 0 {
            if op.epoch <= s.b_epoch {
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
        if op.first != s.b_len || op.first as usize >= B_LEN {
            return None;
        }
        s.b_log[op.first as usize] = op.e;
        s.b_len += 1;
        Some(op.first)
    }

    /// The cell commits and applies its tail's first op, and answers its origin (`answer`).
    fn commit(&self, s: &mut State, answer: bool) {
        let op = s.tail[0];
        s.tail.copy_within(1.., 0);
        s.tail[TAIL - 1] = Op::default();
        s.tail_len -= 1;
        let got = self.apply(s, op);
        if !answer {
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
        let cp = &mut s.copiers[w];
        match cp.phase {
            CLAIMING | COPYING | FINISHING => match (op.e, got) {
                (_, None) => cp.phase = OVER,
                (0, Some(len)) if self.r.same_len && len != cp.k => cp.phase = OVER,
                (0, Some(_)) if cp.phase == CLAIMING => cp.phase = COPYING,
                (e, Some(_)) if e & FORK != 0 && cp.phase == FINISHING => {
                    (cp.phase, cp.done) = (OWNING, true)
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
        let prefix = |n| (0..n).all(|k| holds_a(s, &log, k));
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
                    if matches!(cp.phase, CLAIMING | COPYING | FINISHING) {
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
                IDLE if room && (c == 0 || s.copiers[c - 1].phase != IDLE) => {
                    let b = self.view(s);
                    for at in 0..=readable {
                        let mut ns = *s;
                        let w = &mut ns.copiers[c];
                        w.at = at;
                        match self.resume(s, b, at) {
                            Some(true) => (w.phase, w.done) = (OVER, true),
                            None => w.phase = OVER,
                            Some(false) => {
                                (w.pos, w.k) = (b.1, b.1);
                                w.src = if r.resume_len { b.1 } else { 0 };
                                if r.claim_new {
                                    ns.epochs += 1;
                                    let epoch = ns.epochs;
                                    (w.epoch, w.phase) = (epoch, CLAIMING);
                                    Self::propose(
                                        &mut ns,
                                        Op {
                                            epoch,
                                            who,
                                            ..Op::default()
                                        },
                                    );
                                } else {
                                    (w.epoch, w.phase) = (s.b_epoch, COPYING);
                                }
                            }
                        }
                        out.push(ns);
                    }
                }
                CLAIMING | COPYING if cp.phase == COPYING || !r.same_len => {
                    let (epoch, first) = (cp.epoch, cp.pos);
                    let fits = room && (cp.pos as usize) < B_LEN;
                    // Copy(c)
                    let more = !r.stop_at || cp.src < cp.at;
                    if fits && more && cp.src < readable {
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
                            (w.phase, w.done) = (OWNING, true);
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
        if !self.claimant || !room {
            return;
        }
        let who = COPIERS as u8;
        let (phase, epoch, pos, ..) = s.claimant;
        // Claim
        if phase == 0 {
            let mut ns = *s;
            ns.epochs += 1;
            ns.claimant.0 = 1;
            let epoch = ns.epochs;
            ns.claimant.1 = epoch;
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
        if s.zombie {
            return Err("Fenced");
        }
        let b = &s.b_log;
        for k in 0..s.b_len as usize {
            let e = b[k];
            if let Some((src, v)) = copied(e) {
                if src >= s.a_committed as usize {
                    return Err("CommittedOnly");
                }
                if v != s.a_log[src] {
                    return Err("NoSuperseded");
                }
                if src != k {
                    return Err("PrefixIntact");
                }
            }
            if e & FORK != 0 {
                let at = (e & !FORK) as usize;
                if at != k || !(0..at).all(|j| holds_a(s, b, j)) {
                    return Err("Provenance");
                }
            }
        }
        let len = s.b_len as usize;
        let holds =
            |from: usize, n: u8, e: u8| (from..from + n as usize).all(|k| k < len && b[k] == e);
        for (c, cp) in s.copiers.iter().enumerate() {
            let at = cp.at as usize;
            if !cp.done {
                continue;
            }
            let past = (at + 1..len).any(|k| copied(b[k]).is_some() || b[k] & FORK != 0);
            if len <= at || b[at] != FORK | cp.at || !(0..at).all(|k| holds_a(s, b, k)) || past {
                return Err("ForkExact");
            }
            if !holds(at + 1, cp.acked, OWN | c as u8) {
                return Err("AckKept");
            }
        }
        let (_, _, _, from, n) = s.claimant;
        if !holds(from as usize, n, FOREIGN) {
            return Err("AckKept");
        }
        Ok(())
    }
}

fn run(r: Rules, copiers: usize, claimant: bool, deaths: u8) -> CheckResult {
    check_safety(&CellFork {
        r,
        copiers,
        claimant,
        deaths,
    })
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
        // a request and one asked again (each with any `at`), another client claiming B, and a
        // leader that dies
        case("cell_fork/MC_cell_fork", None, false, || {
            run(ALL, 2, true, 1)
        }),
        // three asks, and two leaders that die
        case("cell_fork/Nightly_cell_fork", None, true, || {
            run(ALL, COPIERS, true, 2)
        }),
        // the other client's claim applied between a stale attempt's claim and its copy
        case(
            "cell_fork/MC_cell_fork_no_fence",
            Some("Fenced"),
            false,
            || run(off(|r| r.fence = false), 1, true, 0),
        ),
        // A's uncommitted event copied
        case(
            "cell_fork/MC_cell_fork_uncommitted",
            Some("CommittedOnly"),
            false,
            || run(off(|r| r.committed_only = false), 1, false, 0),
        ),
        // A's seq `at` copied, and the fork event after it
        case(
            "cell_fork/MC_cell_fork_past_at",
            Some("Provenance"),
            false,
            || run(off(|r| r.stop_at = false), 1, false, 0),
        ),
        // asked again, it copies A's seq 0 at B's seq 1
        case(
            "cell_fork/MC_cell_fork_restart",
            Some("PrefixIntact"),
            false,
            || run(off(|r| r.resume_len = false), 2, false, 1),
        ),
        // the other client's event at B's seq 0, and the fork resumed over it
        case(
            "cell_fork/MC_cell_fork_blind_resume",
            Some("Provenance"),
            false,
            || run(off(|r| r.check_prefix = false), 1, true, 0),
        ),
        // asked again, it reads the fork event its leader proposed, answers done, and the leader
        // dies with it
        case(
            "cell_fork/MC_cell_fork_proposed",
            Some("ForkExact"),
            false,
            || run(off(|r| r.read_committed = false), 2, false, 1),
        ),
        // it writes at the other client's epoch, whose event lands at seq 0 before its fork event
        case(
            "cell_fork/MC_cell_fork_no_claim",
            Some("Provenance"),
            false,
            || run(off(|r| r.claim_new = false), 1, true, 0),
        ),
        // the other client's event between its look and its claim, and its copy pipelined past it
        case(
            "cell_fork/MC_cell_fork_moved_under",
            Some("Provenance"),
            false,
            || run(off(|r| r.same_len = false), 1, true, 0),
        ),
        // done answered as the fork event is proposed, and the leader dies with it
        case(
            "cell_fork/MC_cell_fork_early_done",
            Some("ForkExact"),
            false,
            || run(off(|r| r.ack_committed = false), 1, false, 1),
        ),
    ]
}
