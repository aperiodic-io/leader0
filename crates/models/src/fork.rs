//! Forks by copy: `fork(A, at, B)` copies owned
//! stream A's first `at` events into a new owned stream B, then writes a fork control event
//! `{from: A, at}` at B's seq `at`; B's own events follow. Modelled before it is built
//! (AGENTS.md, Formal verification 5). The code: the copier is `fork::fork` on a
//! node (`crates/node-agents/src/fork.rs`), which an SDK's `fork` (`Kind::Owner`)
//! and the gateway's `POST /v1/streams/<A>/fork` (`crates/gateway/src/http.rs`) both ask for;
//! each action below names the step of it that it is. `Start(c)` after a copier died is a fork
//! asked again.
//!
//! B is an owned stream, and the owned protocol (`owned_local.rs`, `OwnedLocal`) is taken as
//! given: here B is one log, a fence (the newest claim's epoch), and an append from an epoch
//! replaces the log from its seq on, as a node taking an owner's log does. A is an owned
//! stream whose owner keeps writing: entries past its committed mark, and takeovers that drop
//! that uncommitted tail, so a seq can have held a superseded entry before its committed one.
//!
//! Actions:
//! - `AAppend`, `ACommit`, `ATakeover`: A's owner appends (`Owner::append` on A), a majority
//!   acknowledges (the committed mark, `acked` in `Control::Own`), a new owner of A
//!   takes over (`Owner::takeover` on A) and supersedes the uncommitted tail.
//! - `Start(c)`: fork attempt `c` (a request, or its retry after the gateway died) checks
//!   `at` against A's committed mark (409 `beyond_end`), claims B at a new epoch
//!   (`Owner::takeover` on B), and reads what B holds (`fork_resume`): B's fork event for the
//!   same `(A, at)` is done (an idempotent retry), a prefix of A's committed events resumes
//!   the copy at B's length, and anything else is 409 `conflict` (409 `exists` is the case of
//!   an unrelated B).
//! - `Copy(c)`: the attempt reads A's next event (a plain read of A, `Copy::visible_end` and
//!   the runs log) and appends it to B (`Owner::append`). Attempts never stop by
//!   themselves: an attempt overtaken by a retry still has its append in flight.
//! - `Finish(c)`: the attempt appends the fork event at `at` (`Owner::append`), and returns
//!   `{epoch, next_seq: at + 1}`.
//! - `Own(c)`: the caller then writes B's own events with that epoch (`Owner::append`).
//! - `Claim`, `Write`: another client claims B mid-copy (`Owner::takeover`) and appends its
//!   own events.
//!
//! Invariants: `CommittedOnly` (every copied event is committed in A), `NoSuperseded` (it is
//! A's committed event at its seq), `PrefixIntact` (B's seq `k` holds A's seq `k`: a retry
//! neither duplicates nor reorders), `Provenance` (a fork event at seq `j` names `at = j`, and
//! B's first `at` are A's: nothing past `at` and nothing foreign before it), `Fenced` (no
//! append from an epoch older than B's fence is taken).
//!
//! Its rules, a switch each, each off fails:
//! - `committed_only`: `at` is checked against A's committed mark, and A is read only below
//!   it (off: an uncommitted event is copied; `CommittedOnly`).
//! - `hide_superseded`: A is read along its runs log (off: a node's copy may hand over a
//!   superseded owner's event at a committed seq; `NoSuperseded`).
//! - `stop_at`: the copy stops at `at` and the fork event goes there (off: `Provenance`).
//! - `fence`: B refuses an append from an epoch below its fence (off: an overtaken attempt
//!   writes over its retry; `Fenced`).
//! - `resume_len`: a retry copies from B's length, A's seq and B's in step (off: from 0, and
//!   the copy is duplicated; `PrefixIntact`).
//! - `check_prefix`: a retry resumes only over a prefix of A's committed events, or returns
//!   on its own fork event (off: it resumes over another claimant's events; `Provenance`).
//!
//! Not modelled: a plain A (refused before anything is read), a fork the token may not make (403,
//! by name), batches of more than one event (one at a time is the finer interleaving).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// A's seqs at most, and its owners' epochs (1..=).
const A_LEN: usize = 2;
const A_EPOCHS: u8 = 2;
/// A's events, its fork event, and one of B's own.
const B_LEN: usize = A_LEN + 2;
/// Fork attempts at most (a request and its retries).
const COPIERS: usize = 3;

// B's entries: 0 none; a copy of A's seq `src` written by A's owner of epoch `v`; the fork
// event naming `at`; another claimant's event; B's own event after the fork.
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

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Copier {
    /// 0: not started, 1: copying, 2: done (holds B's pen), 3: refused (fenced or 409).
    phase: u8,
    epoch: u8,
    at: u8,
    /// B's seq of its next append (its `Owner`'s length), and A's seq it copies next.
    pos: u8,
    src: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// A's current owner's log (each entry its writer's epoch), its length, how much of it is
    /// committed, the owner's epoch, and every epoch that wrote each seq.
    a_log: [u8; A_LEN],
    a_len: u8,
    a_committed: u8,
    a_epoch: u8,
    a_written: [u8; A_LEN],
    b_log: [u8; B_LEN],
    b_len: u8,
    b_fence: u8,
    /// Epochs claimed on B so far.
    epochs: u8,
    copiers: [Copier; COPIERS],
    /// The other claimant: 0 not started, 1 owning, 2 refused; its epoch and next seq.
    claimant: (u8, u8, u8),
    /// An append from an epoch below B's fence was taken.
    zombie: bool,
}

#[derive(Clone, Copy)]
struct Rules {
    committed_only: bool,
    hide_superseded: bool,
    stop_at: bool,
    fence: bool,
    resume_len: bool,
    check_prefix: bool,
}

const ALL: Rules = Rules {
    committed_only: true,
    hide_superseded: true,
    stop_at: true,
    fence: true,
    resume_len: true,
    check_prefix: true,
};

struct Fork {
    r: Rules,
    copiers: usize,
    claimant: bool,
}

impl Fork {
    /// B's append from `epoch` at `pos`: refused below the fence (rule `fence`), else it
    /// replaces B's log from `pos` on. False if refused.
    fn append(&self, s: &mut State, epoch: u8, pos: u8, e: u8) -> bool {
        if epoch < s.b_fence {
            if self.r.fence {
                return false;
            }
            s.zombie = true;
        }
        let p = pos as usize;
        s.b_log[p] = e;
        s.b_log[p + 1..].fill(0);
        s.b_len = pos + 1;
        true
    }

    /// B's seq `k` holds A's committed event `k`.
    fn holds_a(s: &State, k: usize) -> bool {
        k < s.a_committed as usize && s.b_log[k] == copy(k, s.a_log[k])
    }

    /// `fork_resume`: what attempt `at` does with B as it found it: Some(true) done, Some(false)
    /// copy on from B's length, None 409.
    fn resume(&self, s: &State, at: u8) -> Option<bool> {
        let (at, len) = (at as usize, s.b_len as usize);
        let done = len > at && s.b_log[at] == FORK | at as u8;
        if !self.r.check_prefix {
            return Some(done);
        }
        let prefix = |n| (0..n).all(|k| Self::holds_a(s, k));
        if done && prefix(at) {
            Some(true)
        } else if len <= at && prefix(len) {
            Some(false)
        } else {
            None
        }
    }
}

impl Model for Fork {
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
            let k = s.a_len as usize;
            ns.a_log[k] = s.a_epoch;
            ns.a_written[k] |= 1 << (s.a_epoch - 1);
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
        let readable = if r.committed_only {
            s.a_committed
        } else {
            s.a_len
        };
        for c in 0..self.copiers {
            let cp = s.copiers[c];
            match cp.phase {
                // Start(c): attempts start in turn (a retry follows its request)
                0 if c == 0 || s.copiers[c - 1].phase != 0 => {
                    for at in 0..=readable {
                        let mut ns = *s;
                        ns.epochs += 1;
                        ns.b_fence = ns.epochs;
                        let w = &mut ns.copiers[c];
                        (w.epoch, w.at, w.pos) = (ns.epochs, at, s.b_len);
                        w.src = if r.resume_len { s.b_len } else { 0 };
                        w.phase = match self.resume(s, at) {
                            Some(true) => 2,
                            Some(false) => 1,
                            None => 3,
                        };
                        out.push(ns);
                    }
                }
                1 => {
                    let src = cp.src as usize;
                    // Copy(c)
                    let more = !r.stop_at || cp.src < cp.at;
                    if more && cp.src < readable && (cp.pos as usize) < B_LEN {
                        let vals = if r.hide_superseded {
                            1 << (s.a_log[src] - 1)
                        } else {
                            s.a_written[src]
                        };
                        for v in 1..=A_EPOCHS {
                            if vals & 1 << (v - 1) == 0 {
                                continue;
                            }
                            let mut ns = *s;
                            if self.append(&mut ns, cp.epoch, cp.pos, copy(src, v)) {
                                ns.copiers[c].pos += 1;
                                ns.copiers[c].src += 1;
                            } else {
                                ns.copiers[c].phase = 3;
                            }
                            out.push(ns);
                        }
                    }
                    // Finish(c)
                    let there = if r.stop_at {
                        cp.src == cp.at
                    } else {
                        cp.src >= cp.at
                    };
                    if there && (cp.pos as usize) < B_LEN {
                        let mut ns = *s;
                        let ok = self.append(&mut ns, cp.epoch, cp.pos, FORK | cp.at);
                        let w = &mut ns.copiers[c];
                        (w.phase, w.pos) = if ok { (2, w.pos + 1) } else { (3, w.pos) };
                        out.push(ns);
                    }
                }
                // Own(c)
                2 if (cp.pos as usize) < B_LEN => {
                    let mut ns = *s;
                    if self.append(&mut ns, cp.epoch, cp.pos, OWN) {
                        ns.copiers[c].pos += 1;
                    } else {
                        ns.copiers[c].phase = 3;
                    }
                    out.push(ns);
                }
                _ => {}
            }
        }
        if !self.claimant {
            return;
        }
        let (phase, epoch, pos) = s.claimant;
        // Claim
        if phase == 0 {
            let mut ns = *s;
            ns.epochs += 1;
            ns.b_fence = ns.epochs;
            ns.claimant = (1, ns.epochs, s.b_len);
            out.push(ns);
        }
        // Write
        if phase == 1 && (pos as usize) < B_LEN {
            let mut ns = *s;
            ns.claimant = if self.append(&mut ns, epoch, pos, FOREIGN) {
                (1, epoch, pos + 1)
            } else {
                (2, epoch, pos)
            };
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.zombie {
            return Err("Fenced");
        }
        for k in 0..s.b_len as usize {
            let e = s.b_log[k];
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
                if at != k || !(0..at).all(|j| Self::holds_a(s, j)) {
                    return Err("Provenance");
                }
            }
        }
        Ok(())
    }
}

fn run(r: Rules, copiers: usize, claimant: bool) -> CheckResult {
    check_safety(&Fork {
        r,
        copiers,
        claimant,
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
        spec: "Forks",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        // a request and two retries (each with any `at`), and another claimant of B
        case("fork/MC_fork", None, false, || run(ALL, COPIERS, true)),
        // at <= A's written length, and A's uncommitted event copied
        case(
            "fork/MC_fork_uncommitted",
            Some("CommittedOnly"),
            false,
            || run(off(|r| r.committed_only = false), 1, false),
        ),
        // A's owner 1 writes seq 0, owner 2 supersedes it and commits its own; a node still
        // holding 1's hands it over
        case(
            "fork/MC_fork_superseded",
            Some("NoSuperseded"),
            false,
            || run(off(|r| r.hide_superseded = false), 1, false),
        ),
        // A's seq `at` copied, and the fork event after it
        case("fork/MC_fork_past_at", Some("Provenance"), false, || {
            run(off(|r| r.stop_at = false), 1, false)
        }),
        // the request overtaken by its retry still appends
        case("fork/MC_fork_no_fence", Some("Fenced"), false, || {
            run(off(|r| r.fence = false), 2, false)
        }),
        // the retry copies A's seq 0 again at B's seq 1
        case("fork/MC_fork_restart", Some("PrefixIntact"), false, || {
            run(off(|r| r.resume_len = false), 2, false)
        }),
        // the claimant's event at B's seq 0, then the fork resumed over it
        case(
            "fork/MC_fork_blind_resume",
            Some("Provenance"),
            false,
            || run(off(|r| r.check_prefix = false), 1, true),
        ),
    ]
}
