//! A LangGraph checkpointer over one stream a thread: checkpoints, the writes of the tasks run
//! on them, and now and then a record of the state the log says so far, which a process opens
//! the thread from. The code is the Python SDK's `Leader0Saver`
//! (`clients/python/src/leader0_client/langgraph.py`), over the Durable Streams door's appends
//! that expect an end (`stream_state.rs`).
//!
//! Two processes run one thread. Each reads the thread, then puts checkpoints on the one it read
//! or put last; a big one goes in two parts. The writes of a checkpoint may come before it. An
//! answer may be lost, stored or not, and a process may be killed anywhere and open again.
//!
//! Actions:
//! - `Open` (`_Thread.sync` of a thread not held): the state from the latest state record and
//!   what follows it.
//! - `Put`, `Writes` (`Leader0Saver.put`, `put_writes`): judged against the state held.
//! - `Send` (`_Thread.commit`): stored only if the log ends where the state held does, with a
//!   state record in front if one is due; else the process reads on and judges again.
//! - `Lose`: the answer does not come, and the append is sent again.
//! - `Crash`.
//!
//! Invariants: `OneChild` (an exclusive saver stores one checkpoint on each: of two runners one
//! is refused), `StoredNotRefused` (a put that is stored is not told a conflict), `StoredOnce`,
//! and `SameAnswer` (what a process that opens from the latest state record says of the latest
//! checkpoint, and of any, is what the whole log says, or that it does not know and reads it).
//! Rules, a switch each, every one of which off fails:
//! - `expect`: an append says where the state held ends. Off: one sent again after a lost answer
//!   is stored twice, and a process stores on a state that is not the log's.
//! - `judge_again`: a put is judged again once the process read on. Off: it is stored after
//!   another's on the same checkpoint.
//! - `judge_rest`: so is the rest of a put whose first part was found stored. Off: the same.
//! - `newer`: a put whose id is not above the latest one's is refused. Off: the latest stays the
//!   latest, and another put goes on from it too (ids are times, and clocks differ).
//! - `by_id`: an append whose answer was lost is looked for by its id. Off: the runner is
//!   refused for its own checkpoint.
//! - `keep_early`: a state record holds the writes whose checkpoint has not come. Off: the
//!   checkpoint reads without them.
//! - `keep_parts`: it holds the parts of a record not whole yet. Off: the record is lost to it.
//! - `floor`: a checkpoint no newer than those a state record left out is not answered from it.
//!   Off: it reads without the writes that came before.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Checkpoint ids are 1 to this, in any order of putting.
const IDS: u8 = 3;
const LOG: usize = 5;
/// Appends begun, by both.
const APPENDS: u8 = 3;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum Rec {
    /// The first of the two parts of the put `tag`.
    Part(u8),
    /// A checkpoint and its parent (0: none), by the append `tag`; `parts`: its first part is
    /// another record.
    Put {
        tag: u8,
        id: u8,
        parent: u8,
        parts: bool,
    },
    /// Writes of a task of checkpoint `id`.
    Writes {
        tag: u8,
        id: u8,
    },
    State(Fold),
}

/// What a process holds of a thread (`_Thread`).
#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Fold {
    puts: Vec<(u8, u8)>,
    writes: Vec<u8>,
    open: Vec<u8>,
    /// It came from a state record, which left out checkpoints up to this one.
    floor: u8,
    partial: bool,
}

impl Fold {
    fn latest(&self) -> u8 {
        self.puts.iter().map(|p| p.0).max().unwrap_or(0)
    }

    fn holds(&self, id: u8) -> bool {
        self.puts.iter().any(|p| p.0 == id)
    }

    /// What it says of checkpoint `id`: Err: it does not know. None: there is none.
    fn get(&self, id: u8) -> Result<Option<(u8, usize)>, ()> {
        match self.puts.iter().find(|p| p.0 == id) {
            Some(p) => Ok(Some((
                p.1,
                self.writes.iter().filter(|w| **w == id).count(),
            ))),
            None if self.partial => Err(()),
            None => Ok(None),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Sending {
    recs: Vec<Rec>,
    /// An answer to it was lost.
    lost: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Proc {
    held: Option<(Fold, u8)>,
    /// The checkpoint it goes on from.
    at: u8,
    sending: Option<Sending>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    log: Vec<Rec>,
    procs: [Proc; 2],
    tags: u8,
    faults: u8,
    refused_stored: bool,
}

#[derive(Clone, Copy)]
struct Saver {
    /// The saver's `exclusive`: a checkpoint goes on the latest alone. Else on any.
    exclusive: bool,
    expect: bool,
    judge_again: bool,
    judge_rest: bool,
    newer: bool,
    by_id: bool,
    keep_early: bool,
    keep_parts: bool,
    floor: bool,
    max_faults: u8,
}

impl Saver {
    fn apply(&self, f: &mut Fold, r: &Rec) {
        match r {
            Rec::Part(tag) => f.open.push(*tag),
            Rec::Put {
                tag,
                id,
                parent,
                parts,
            } => {
                if *parts {
                    let Some(i) = f.open.iter().position(|t| t == tag) else {
                        return;
                    };
                    f.open.remove(i);
                }
                if !(self.floor && f.partial && *id <= f.floor) && !f.holds(*id) {
                    f.puts.push((*id, *parent));
                }
            }
            Rec::Writes { id, .. } => f.writes.push(*id),
            Rec::State(s) => *f = s.clone(),
        }
    }

    /// The state record of `f`: the latest checkpoint, and what may still be asked of it.
    fn compact(&self, f: &Fold) -> Fold {
        let floor = f.latest();
        let early = |w: &u8| *w == floor || (self.keep_early && *w > floor);
        Fold {
            puts: f.puts.iter().copied().filter(|p| p.0 == floor).collect(),
            writes: f.writes.iter().copied().filter(early).collect(),
            open: match self.keep_parts {
                true => f.open.clone(),
                false => vec![],
            },
            floor,
            partial: true,
        }
    }

    fn read(&self, log: &[Rec], from: usize, mut f: Fold) -> Fold {
        for r in &log[from..] {
            self.apply(&mut f, r);
        }
        f
    }

    fn open(&self, log: &[Rec]) -> Fold {
        let from = log.iter().rposition(|r| matches!(r, Rec::State(_)));
        self.read(log, from.unwrap_or(0), Fold::default())
    }

    /// Process `i` sends: it reads on and judges again while the log ends past its state.
    fn send(&self, s: &State, i: usize, state_first: bool) -> Option<State> {
        let mut ns = s.clone();
        let p = &mut ns.procs[i];
        let (fold, end) = p.held.clone()?;
        let sending = p.sending.as_mut()?;
        if self.expect && (end as usize) < s.log.len() {
            // (409: the log goes on; what it holds past the state held is read)
            let mine = self.by_id && s.log[end as usize..].contains(&sending.recs[0]);
            let read = self.read(&s.log, end as usize, fold);
            let last = sending.recs.last().expect("a record").clone();
            if mine {
                let rec = sending.recs[0].clone();
                self.done(p, &rec);
            }
            // (what is left of it, once a part of it was found, too)
            let judged = p.sending.is_some() && (self.judge_rest || !mine);
            if let Rec::Put { id, parent, .. } = last
                && self.exclusive
                && self.judge_again
                && judged
                && (read.latest() != parent || (self.newer && id <= parent))
            {
                // (the conflict: the runner is told, and stops)
                ns.refused_stored |= read.holds(id) && s.log.contains(&last);
                *p = Proc::default();
                return Some(ns);
            }
            p.held = Some((read, s.log.len() as u8));
            return Some(ns);
        }
        let mut f = fold;
        if state_first {
            f = self.compact(&f);
            ns.log.push(Rec::State(f.clone()));
        }
        let rec = sending.recs[0].clone();
        self.apply(&mut f, &rec);
        ns.log.push(rec.clone());
        p.held = Some((f, end + 1 + u8::from(state_first)));
        self.done(p, &rec);
        Some(ns)
    }

    /// The append of `rec` is known to be stored.
    fn done(&self, p: &mut Proc, rec: &Rec) {
        if let Rec::Put { id, .. } = rec {
            p.at = *id;
        }
        let sending = p.sending.as_mut().expect("sending");
        sending.recs.remove(0);
        sending.lost = false;
        if sending.recs.is_empty() {
            p.sending = None;
        }
    }
}

impl Model for Saver {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            procs: Default::default(),
            tags: 0,
            faults: 0,
            refused_stored: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let room = s.log.len() < LOG;
        for i in 0..2 {
            let p = &s.procs[i];
            let Some((fold, _)) = &p.held else {
                // Open
                let mut ns = s.clone();
                let f = self.open(&s.log);
                ns.procs[i].at = f.latest();
                ns.procs[i].held = Some((f, s.log.len() as u8));
                out.push(ns);
                continue;
            };
            if p.sending.is_none() && room && s.tags < APPENDS {
                let tag = s.tags;
                let mut begin = |recs: Vec<Rec>| {
                    let mut ns = s.clone();
                    ns.tags += 1;
                    ns.procs[i].sending = Some(Sending { recs, lost: false });
                    out.push(ns);
                };
                for id in 1..=IDS {
                    // Writes: of the checkpoint it is at, or of one that has not come
                    if id == p.at || !fold.holds(id) {
                        begin(vec![Rec::Writes { tag, id }]);
                    }
                    // Put: an exclusive saver's on the latest it knows of, with a newer id
                    let judged = (id > p.at || !self.newer) && fold.latest() == p.at;
                    if fold.holds(id) || (self.exclusive && !judged) {
                        continue;
                    }
                    for parts in [false, true] {
                        let put = Rec::Put {
                            tag,
                            id,
                            parent: p.at,
                            parts,
                        };
                        let part = parts.then_some(Rec::Part(tag));
                        begin(part.into_iter().chain([put]).collect());
                    }
                }
            }
            if let Some(sending) = &p.sending
                && (room || (p.held.as_ref().expect("held").1 as usize) < s.log.len())
            {
                for state_first in [false, true] {
                    if !state_first || s.log.len() + 1 < LOG {
                        out.extend(self.send(s, i, state_first));
                    }
                }
                // Lose: stored or not, the process does not hear, and holds what it held
                if s.faults < self.max_faults && !sending.lost {
                    let at_end = p.held.as_ref().expect("held").1 as usize == s.log.len();
                    let mut ns = s.clone();
                    ns.faults += 1;
                    if at_end || !self.expect {
                        ns.log.push(sending.recs[0].clone());
                    }
                    ns.procs[i].sending.as_mut().expect("sending").lost = true;
                    out.push(ns);
                }
            }
            // Crash
            if s.faults < self.max_faults && p.sending.is_some() {
                let mut ns = s.clone();
                ns.faults += 1;
                ns.procs[i] = Proc::default();
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.refused_stored {
            return Err("StoredNotRefused");
        }
        let puts = |f: &dyn Fn(u8, u8) -> bool| {
            let of = |r: &Rec| matches!(r, Rec::Put { id, parent, .. } if f(*id, *parent));
            s.log.iter().filter(|r| of(r)).count()
        };
        if self.exclusive && (0..IDS).any(|p| puts(&|_, parent| parent == p) > 1) {
            return Err("OneChild");
        }
        for (n, r) in s.log.iter().enumerate() {
            if !matches!(r, Rec::State(_)) && s.log[..n].contains(r) {
                return Err("StoredOnce");
            }
        }
        let log: Vec<Rec> = (s.log.iter().filter(|r| !matches!(r, Rec::State(_))))
            .cloned()
            .collect();
        let (whole, opened) = (self.open(&log), self.open(&s.log));
        // (what was read whole knows of every checkpoint, there or not)
        let same = |id| {
            whole.get(id).is_ok() && (opened.get(id).is_err() || opened.get(id) == whole.get(id))
        };
        if opened.latest() != whole.latest() || !(1..=IDS).all(same) {
            return Err("SameAnswer");
        }
        Ok(())
    }
}

/// Every rule on, but the one `off` turns off.
fn run(off: fn(&mut Saver)) -> CheckResult {
    let mut m = Saver {
        exclusive: true,
        expect: true,
        judge_again: true,
        judge_rest: true,
        newer: true,
        by_id: true,
        keep_early: true,
        keep_parts: true,
        floor: true,
        max_faults: 1,
    };
    off(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "CheckpointSaver",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("checkpoint_saver/MC_saver", None, || run(|_| ())),
        case("checkpoint_saver/MC_saver_shared", None, || {
            run(|m| m.exclusive = false)
        }),
        case(
            "checkpoint_saver/MC_saver_no_expect",
            Some("StoredOnce"),
            || run(|m| m.expect = false),
        ),
        case(
            "checkpoint_saver/MC_saver_judged_once",
            Some("OneChild"),
            || run(|m| m.judge_again = false),
        ),
        case(
            "checkpoint_saver/MC_saver_rest_not_judged",
            Some("OneChild"),
            || run(|m| m.judge_rest = false),
        ),
        case("checkpoint_saver/MC_saver_any_id", Some("OneChild"), || {
            run(|m| m.newer = false)
        }),
        case(
            "checkpoint_saver/MC_saver_no_id",
            Some("StoredNotRefused"),
            || run(|m| m.by_id = false),
        ),
        case(
            "checkpoint_saver/MC_saver_early_writes_lost",
            Some("SameAnswer"),
            || run(|m| m.keep_early = false),
        ),
        case(
            "checkpoint_saver/MC_saver_parts_lost",
            Some("SameAnswer"),
            || run(|m| m.keep_parts = false),
        ),
        case(
            "checkpoint_saver/MC_saver_no_floor",
            Some("SameAnswer"),
            || run(|m| (m.exclusive, m.floor) = (false, false)),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        // (each with the states it explored: a change to a step or an invariant that leaves
        // the verdicts as they were still moves these)
        let want = [
            ("checkpoint_saver/MC_saver", 780496),
            ("checkpoint_saver/MC_saver_shared", 1652715),
            ("checkpoint_saver/MC_saver_no_expect", 689),
            ("checkpoint_saver/MC_saver_judged_once", 105337),
            ("checkpoint_saver/MC_saver_rest_not_judged", 290375),
            ("checkpoint_saver/MC_saver_any_id", 379957),
            ("checkpoint_saver/MC_saver_no_id", 845),
            ("checkpoint_saver/MC_saver_early_writes_lost", 3086),
            ("checkpoint_saver/MC_saver_parts_lost", 948),
            ("checkpoint_saver/MC_saver_no_floor", 98066),
        ];
        for (c, (name, distinct)) in cases().iter().zip(want) {
            let r = (c.run)();
            assert_eq!((c.name, r.violated, r.distinct), (name, c.expect, distinct));
        }
    }
}
