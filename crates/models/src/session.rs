//! An OpenAI Agents SDK `Session` over an owned stream: processes of one
//! agent each read the session's history, claim its stream to add items to it, and pop the
//! last one, on an append-only log. Modelled before it is built (AGENTS.md, Formal verification
//! 5): the code is `Leader0Session` (`clients/python/leader0_agents.py`), each action below naming
//! what it is there, and its `model` test takes these steps against the SDK's fake door.
//!
//! The log is the owned stream as `owned_local.rs` proves it (entries in order, acknowledged once,
//! an older claim refused). Its entries are markers, each with an id: an item added, or a pop
//! of the last one (a clear is a reset of the same fold, and keeps the same rules). The history
//! is the log's fold.
//! - `Read(r)` (`get_items`, a turn's start): before its claim, a plain read, which fences no
//!   one (a transcript view, a request that only reads); after it, an owned read, refused to a
//!   fenced claim. The turn's items are computed from what it read.
//! - `Claim(r)` (`Leader0Session._claim`, at a first add or pop): process `r` takes the stream
//!   at a new epoch, which fences every older one, and reads the log from its start. A refused
//!   claim (`claim_check`) leaves the session dead: the caller takes a new one.
//! - `Sync(r)` (`Leader0Session._sync`, an owned read from the end it knows): it folds the log's
//!   new entries into the history it holds; after a lost answer, it looks for its entry's id.
//! - `Add(r)` and `Pop(r)` (`add_items`, `pop_item`: `_append`): the entry is sent, with the
//!   end the process read (`expect_seq`), and the process waits for the answer. A pop returns
//!   the last item of the history it holds (none, and nothing sent, if it holds none).
//! - `Land(m)`: a sent entry reaches the log: refused (fenced: its process stops; or not at the
//!   end it expected), or stored, and its process answered.
//! - `Drop(m)`: a sent entry is lost before the log.
//! - `GiveUp(r)` (a client timeout, a connection cut, a 503): the process stops waiting, its
//!   entry maybe stored, maybe still on its way.
//!
//! Invariants: `PopReturnsRemoved` (the item a pop returns is the one the log's fold removes at
//! that pop; none only from an empty history), `FencedZombie` (no entry is stored from a claim
//! older than the newest), `TurnOnCurrentHistory` (no process adds to a history another wrote
//! to since its turn read it: two processes never interleave silently) and `NoDuplicateAdd` (no
//! item is added twice).
//!
//! The history a process holds is the log as it read it: each operation reads the log's new
//! entries first (`_sync`), and nothing is taken from an append's answer.
//!
//! Its rules, a switch each:
//! - `fence`: an entry of an older claim than the newest is refused (owned streams').
//! - `claim_check`: a claim after a plain read is refused (`SeqMismatch`) unless the log still
//!   ends at the entry the read ended at.
//! - `recheck`: a process whose answer was lost reads the log and looks for its entry's id
//!   (off: the call fails, and the caller sends the same items again).
//! - `expect_seq`: an entry is stored only at the end it was sent with, and one not found is
//!   sent again, the same id at the same end, until it is answered or found (off: the call
//!   fails, and the caller sends the items again; the first may still land).
//!
//! What the model says: each is needed (and `PopReturnsRemoved` holds by the reads: the first
//! design's `catch_up` switch, off, read the log once and applied its appends' answers).
//! `fence` off fails `FencedZombie`. `claim_check` off fails `TurnOnCurrentHistory`: a process
//! reads, another adds, and the first claims and adds its turn on the history it did not see
//! (the first design claimed at every first operation, a read's included, and
//! fenced a live writer mid-turn from a transcript view). `recheck` off and `expect_seq` off
//! each fail `PopReturnsRemoved` (a pop lost, or landing late, removes a second item) and, adds
//! only (`MC_session_adds_*`), `NoDuplicateAdd` (each: no ids at first; then an entry that landed
//! after the recheck had looked, while the second design said `Leader0-Expect-Seq` was not
//! needed, its model storing an entry at once). Within one process the operations go one at a
//! time (a lock): no rule here.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Processes of the agent.
const PROCESSES: usize = 2;
/// Claims at most (a first each, and a new session after a refusal).
const CLAIMS: u8 = 3;
/// Entries the log holds at most.
const LEN: usize = 4;
/// Items added at most (each distinct: 1..=ITEMS).
const ITEMS: u8 = 2;
/// Entries sent at most (each with its id: 1..=SENDS), and on the wire at once.
const SENDS: u8 = 5;
const WIRE: usize = 2;
/// A pop's entry.
const POP: u8 = u8::MAX;
/// No turn read yet.
const NONE: u8 = u8::MAX;

/// The history `log` folds to: its items, and how many.
fn fold(log: &[u8]) -> ([u8; LEN], usize) {
    let (mut items, mut n) = ([0; LEN], 0usize);
    for &e in log {
        if e == POP {
            n = n.saturating_sub(1);
        } else {
            items[n] = e;
            n += 1;
        }
    }
    (items, n)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Process {
    /// Its claim's epoch (0: none yet).
    epoch: u8,
    /// The history it holds, and the log's end when it read it.
    items: [u8; LEN],
    n: u8,
    end: u8,
    /// It read the log since its claim and its last append.
    synced: bool,
    /// The log's length when its turn read it, and when a read before its claim did.
    turn: u8,
    read: u8,
    /// Its entry in flight: the entry, its id, the end it was sent with; waiting for the
    /// answer, or given up (0: none).
    entry: u8,
    id: u8,
    expect: u8,
    waiting: bool,
    lost: bool,
    /// An item whose add failed, which the caller sends again (0: none).
    retry: u8,
    /// Refused: this session object stops.
    dead: bool,
}

impl Default for Process {
    fn default() -> Self {
        Process {
            epoch: 0,
            items: [0; LEN],
            n: 0,
            end: 0,
            synced: false,
            turn: NONE,
            read: NONE,
            entry: 0,
            id: 0,
            expect: 0,
            waiting: false,
            lost: false,
            retry: 0,
            dead: false,
        }
    }
}

/// An entry on its way to the log (`by` 0: none).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Msg {
    entry: u8,
    id: u8,
    expect: u8,
    epoch: u8,
    by: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    log: [u8; LEN],
    /// Each entry's id, and its process + 1.
    ids: [u8; LEN],
    by: [u8; LEN],
    len: u8,
    wire: [Msg; WIRE],
    /// The newest claim's epoch, claims made, items added, entries sent.
    fence: u8,
    claims: u8,
    added: u8,
    sent: u8,
    procs: [Process; PROCESSES],
    wrong_pop: bool,
    zombie: bool,
    stale_turn: bool,
    duplicate: bool,
}

struct Session {
    fence: bool,
    claim_check: bool,
    recheck: bool,
    expect_seq: bool,
    /// Pops are sent (off: adds only, so a config shows `NoDuplicateAdd`).
    pops: bool,
}

impl Session {
    /// Puts process `r`'s entry on the wire (its id `id`, the end it expects), if there is
    /// room: it waits for the answer.
    fn send(&self, s: &mut State, r: usize, entry: u8, id: u8) -> bool {
        let Some(slot) = s.wire.iter().position(|m| m.by == 0) else {
            return false;
        };
        let p = &mut s.procs[r];
        s.wire[slot] = Msg {
            entry,
            id,
            expect: p.end,
            epoch: p.epoch,
            by: r as u8 + 1,
        };
        (p.entry, p.id, p.expect, p.waiting, p.lost) = (entry, id, p.end, true, false);
        true
    }

    /// The caller is told the call failed: an add it sends again.
    fn failed(p: &mut Process) {
        if p.entry != POP {
            p.retry = p.entry;
        }
        (p.entry, p.waiting, p.lost, p.synced) = (0, false, false, false);
    }
}

impl Model for Session {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let (items, n) = fold(&s.log[..s.len as usize]);
        // Land(m) and Drop(m)
        for (i, m) in s.wire.iter().enumerate().filter(|(_, m)| m.by != 0) {
            let mut dropped = *s;
            dropped.wire[i] = Msg::default();
            out.push(dropped);
            let mut ns = dropped;
            let r = m.by as usize - 1;
            let answered = ns.procs[r].waiting && ns.procs[r].id == m.id;
            if self.fence && m.epoch < s.fence {
                if answered {
                    ns.procs[r].dead = true;
                }
            } else if (self.expect_seq && m.expect != s.len) || s.len as usize == LEN {
                // (refused: `SeqMismatch`, its process reads the log and looks for its id)
                if answered {
                    let p = &mut ns.procs[r];
                    (p.waiting, p.lost, p.synced) = (false, true, false);
                }
            } else {
                ns.zombie |= m.epoch < s.fence;
                ns.duplicate |= m.entry != POP && s.log[..s.len as usize].contains(&m.entry);
                let at = s.len as usize;
                (ns.log[at], ns.ids[at], ns.by[at]) = (m.entry, m.id, m.by);
                ns.len += 1;
                if answered {
                    let p = &mut ns.procs[r];
                    (p.entry, p.waiting, p.synced, p.retry) = (0, false, false, 0);
                }
            }
            out.push(ns);
        }
        for r in 0..PROCESSES {
            let p = s.procs[r];
            let fenced = self.fence && p.epoch != 0 && p.epoch < s.fence;
            // a new session object after a refusal
            if p.dead && s.claims < CLAIMS {
                let mut ns = *s;
                ns.procs[r] = Process::default();
                out.push(ns);
            }
            if p.dead {
                continue;
            }
            // GiveUp(r)
            if p.waiting {
                let mut ns = *s;
                let w = &mut ns.procs[r];
                if self.recheck {
                    (w.waiting, w.lost, w.synced) = (false, true, false);
                } else {
                    Session::failed(w);
                }
                out.push(ns);
                continue;
            }
            // Read(r): a plain read before its claim, an owned one after
            if p.epoch == 0 || (p.synced && !p.lost) {
                let mut ns = *s;
                let w = &mut ns.procs[r];
                if fenced {
                    w.dead = true;
                } else {
                    (w.items, w.n, w.end, w.turn) = (items, n as u8, s.len, s.len);
                    if p.epoch == 0 {
                        w.read = s.len;
                    }
                }
                out.push(ns);
            }
            // Claim(r): at its first add or pop
            if p.epoch == 0 {
                if s.claims < CLAIMS {
                    let mut ns = *s;
                    ns.claims += 1;
                    ns.fence = ns.claims;
                    let w = &mut ns.procs[r];
                    if self.claim_check && p.read != NONE && p.read != s.len {
                        w.dead = true;
                    } else {
                        (w.epoch, w.synced) = (ns.claims, false);
                    }
                    out.push(ns);
                }
                continue;
            }
            // Sync(r): an owned read, refused to a fenced claim; after a lost answer, it looks
            // for its entry's id, and sends it again (`expect_seq`) or fails the call
            if !p.synced {
                let mut ns = *s;
                let w = &mut ns.procs[r];
                if fenced {
                    w.dead = true;
                    out.push(ns);
                    continue;
                }
                (w.items, w.n, w.end, w.synced) = (items, n as u8, s.len, true);
                if p.lost {
                    if s.ids[..s.len as usize].contains(&p.id) {
                        (w.entry, w.lost, w.retry) = (0, false, 0);
                    } else if self.expect_seq {
                        // (the same id at the same end: a copy still on its way can no longer
                        // land beside it)
                        w.end = p.expect;
                        if !self.send(&mut ns, r, p.entry, p.id) {
                            continue; // (no room on the wire: it waits)
                        }
                    } else {
                        Session::failed(w);
                    }
                }
                out.push(ns);
                continue;
            }
            if p.lost {
                continue;
            }
            // Add(r): its turn's item (or the one the caller sends again)
            if p.turn != NONE && (p.retry != 0 || s.added < ITEMS) && s.sent < SENDS {
                let mut ns = *s;
                let item = if p.retry != 0 {
                    p.retry
                } else {
                    ns.added += 1;
                    ns.added
                };
                let others = (p.turn..s.len).any(|i| s.by[i as usize] != r as u8 + 1);
                ns.stale_turn |= !fenced && others;
                ns.sent += 1;
                let id = ns.sent;
                ns.procs[r].retry = 0;
                if self.send(&mut ns, r, item, id) {
                    out.push(ns);
                }
            }
            // Pop(r): the last item it holds, and a pop sent; none if it holds none. Checked
            // for the newest claim: an older one's pop is refused when it lands (or, holding
            // none, returns none as of its read)
            if !self.pops {
                continue;
            }
            let mut ns = *s;
            if p.epoch == s.fence {
                ns.wrong_pop = if p.n == 0 {
                    n != 0
                } else {
                    n == 0 || items[n - 1] != p.items[p.n as usize - 1]
                };
            }
            if p.n == 0 {
                ns.procs[r].synced = false;
                out.push(ns);
                continue;
            }
            if s.sent < SENDS {
                ns.sent += 1;
                let id = ns.sent;
                if self.send(&mut ns, r, POP, id) {
                    out.push(ns);
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.wrong_pop {
            return Err("PopReturnsRemoved");
        }
        if s.zombie {
            return Err("FencedZombie");
        }
        if s.stale_turn {
            return Err("TurnOnCurrentHistory");
        }
        if s.duplicate {
            return Err("NoDuplicateAdd");
        }
        Ok(())
    }
}

fn run(fence: bool, claim_check: bool, recheck: bool, expect_seq: bool) -> CheckResult {
    check_safety(&Session {
        fence,
        claim_check,
        recheck,
        expect_seq,
        pops: true,
    })
}

/// Adds only: what a lost answer does to them.
fn adds(recheck: bool, expect_seq: bool) -> CheckResult {
    check_safety(&Session {
        fence: true,
        claim_check: true,
        recheck,
        expect_seq,
        pops: false,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Session",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("session/MC_session", None, || run(true, true, true, true)),
        // with no epochs, a process a newer claim superseded appends on the newer one's history
        case("session/MC_session_no_fence", Some("FencedZombie"), || {
            run(false, true, true, true)
        }),
        // a process reads its turn, another adds, and the first claims and adds on a history
        // it did not see
        case(
            "session/MC_session_no_claim_check",
            Some("TurnOnCurrentHistory"),
            || run(true, false, true, true),
        ),
        // a pop stored with its answer lost fails the call, and the next pop returns the item
        // before the one the log removed; adds only, the caller adds the items again
        case(
            "session/MC_session_no_recheck",
            Some("PopReturnsRemoved"),
            || run(true, true, false, true),
        ),
        case(
            "session/MC_session_adds_no_recheck",
            Some("NoDuplicateAdd"),
            || adds(false, true),
        ),
        // an entry given up on, not found by the recheck, lands after it: a pop removes a second
        // item; adds only, the caller has added the items again
        case(
            "session/MC_session_no_expect_seq",
            Some("PopReturnsRemoved"),
            || run(true, true, true, false),
        ),
        case(
            "session/MC_session_adds_no_expect_seq",
            Some("NoDuplicateAdd"),
            || adds(true, false),
        ),
        case("session/MC_session_adds", None, || adds(true, true)),
    ]
}

#[cfg(test)]
mod tests {
    /// Why: `leader0-models pr` runs the configs and `cargo test` does not: these take a few ms,
    /// so a mutant of the model that changes what a config finds, or the states it reaches,
    /// fails a test.
    #[test]
    fn the_session_cases_find_what_they_expect() {
        assert_eq!(super::cases().len(), 8);
        for c in super::cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if c.name == "session/MC_session" {
                assert_eq!(r.distinct, 3864230, "{}: the states it reaches", c.name);
            }
        }
    }

    /// Why: no config fails `PopReturnsRemoved` (each operation reads the log first), so its
    /// check is tested here: a pop of the newest claim from a history that is not the log's
    /// (its last item another, or the log's history empty) is caught.
    #[test]
    fn a_pop_from_a_history_that_is_not_the_logs_is_caught() {
        use super::*;
        let m = Session {
            fence: true,
            claim_check: true,
            recheck: true,
            expect_seq: true,
            pops: true,
        };
        for (log, held) in [(&[1u8, 2][..], 1u8), (&[1, POP][..], 1)] {
            let mut s = State {
                len: log.len() as u8,
                fence: 1,
                claims: 1,
                added: 2,
                ..Default::default()
            };
            s.log[..log.len()].copy_from_slice(log);
            s.procs[0].epoch = 1;
            s.procs[0].synced = true;
            s.procs[0].items[0] = held;
            s.procs[0].n = 1;
            let mut out = vec![];
            m.next(&s, &mut out);
            assert!(out.iter().any(|n| n.wrong_pop), "{log:?}");
        }
    }
}
