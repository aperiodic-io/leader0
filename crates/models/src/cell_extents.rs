//! Context extents on the cell: a class with `extents` stores each event of a writer log as what it
//! adds to the events before it (`leader0_wire::codec`): a chain, whose first event is its root (its
//! arena's start), and every other event names how far back its root is. An event is rebuilt from
//! its root on, so the batches of that chain are all there or the event is not served. The old
//! engine kept this by rules of its own (`ExtentsTrim`, crates/models/src/extents.rs:
//! `WholeArenas`, `HoldArena`, `CloseIdle`); this model is where the cell's version runs: the one
//! leader's log of ops. Modelled before it is built (AGENTS.md, Formal verification 5).
//!
//! What retention does on a cell is a stream's floor in time: `Limits` says, by the stream's name,
//! none accepted before `from_ms` is read (`table::Keep`), as the leader puts it in a `Drop`
//! (`Core::retain`), which every node applies alike. For a class of extents the leader puts a
//! floor that takes whole arenas (`Retain` is that choice), and the table refuses, as it applies a
//! batch, one that continues an arena whose root it no longer shows (`Append`, rule `orphan`).
//!
//! The model has a stream of two writer logs, `E` events each, a clock and an age; a floor `f`,
//! every event accepted at `f` or later is shown. Actions:
//! - `Tick`: the clock moves on.
//! - `Append(w, how)`: log `w` is written to at the clock's time: a root (a new arena), the next of
//!   its arena, or one that carries a dedup id (`Keyed`), which the broker may take for one it has
//!   dropped already and store nothing of, though the writer's chain goes on as if it did.
//! - `Retain`: the leader puts a floor in the log: the age's, lowered to where the arena of each
//!   log's first event that it keeps starts (`Core::arena_floor`), and never lower than the last.
//!
//! Invariant `Whole`: of every event shown, the events from its root to it are all stored and
//! shown, so that it can be rebuilt.
//!
//! The rules:
//! - `whole`: the floor is lowered to the roots of what it keeps: off, an event may stand without
//!   its root.
//! - `settles`: the floor is lowered again for the events that the lowered floor shows: off, one log's
//!   root shows an event of another log whose root is below it.
//! - `orphan`: a batch that continues an arena whose root is not shown is refused: off, a writer
//!   that was away for longer than the age goes on with an event that cannot be rebuilt.
//! - `no_keys`: a batch with a dedup id is refused: off, one the broker drops leaves a hole in a chain.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Events in a log, and logs in the stream.
const E: usize = 3;
const W: usize = 2;
/// The clock runs to this.
const NOW: u8 = 5;
/// What the class keeps, in ticks.
const AGE: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Ev {
    /// Not written yet.
    Free,
    /// Taken for one that is there already: not stored, though the writer counted it.
    Dropped,
    /// Stored, accepted at `t`, of the chain that begins at event `root`.
    Stored { t: u8, root: u8 },
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    now: u8,
    logs: [[Ev; E]; W],
    /// Every event accepted before it is not shown.
    floor: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum How {
    Root,
    Next,
    Keyed,
}

struct Extents {
    whole: bool,
    orphan: bool,
    no_keys: bool,
    settles: bool,
}

const RULES: Extents = Extents {
    whole: true,
    orphan: true,
    no_keys: true,
    settles: true,
};

impl State {
    fn shown(&self, e: Ev) -> bool {
        matches!(e, Ev::Stored { t, .. } if t >= self.floor)
    }

    /// The events a log has written, in order, with the root that the next of its chain names.
    fn len(&self, w: usize) -> usize {
        self.logs[w].iter().take_while(|e| **e != Ev::Free).count()
    }

    /// The root of the chain that log `w` is writing: its last root, whether stored or not.
    fn chain(&self, w: usize) -> Option<u8> {
        let l = self.len(w);
        (0..l).rev().find_map(|i| match self.logs[w][i] {
            Ev::Stored { root, .. } if root as usize == i => Some(root),
            _ => None,
        })
    }
}

impl Extents {
    /// `Core::arena_floor`: the floor that the leader puts at `now`. Lowering it to a log's root
    /// shows what the other logs have from there on, and of those events the roots may be lower
    /// still (rule `settles`): it goes down till no event it shows lacks its root.
    fn floor(&self, s: &State) -> u8 {
        let mut f = s.now.saturating_sub(AGE);
        if self.whole {
            loop {
                let was = f;
                for l in &s.logs {
                    let first = l
                        .iter()
                        .find(|e| matches!(e, Ev::Stored { t, .. } if *t >= f));
                    let root = match first {
                        Some(Ev::Stored { root, .. }) => l[*root as usize],
                        _ => continue,
                    };
                    if let Ev::Stored { t, .. } = root {
                        f = f.min(t);
                    }
                }
                if !self.settles || f == was {
                    break;
                }
            }
        }
        // (a floor never falls: what it took is gone)
        f.max(s.floor)
    }
}

impl Model for Extents {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            now: 0,
            logs: [[Ev::Free; E]; W],
            floor: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.now < NOW {
            out.push(State {
                now: s.now + 1,
                ..*s
            });
        }
        for w in 0..W {
            let at = s.len(w);
            if at == E {
                continue;
            }
            for how in [How::Root, How::Next, How::Keyed] {
                let mut ns = *s;
                let root = match (how, s.chain(w)) {
                    (How::Root, _) => at as u8,
                    // (the first event of a log is a root)
                    (_, None) => at as u8,
                    (_, Some(r)) => r,
                };
                let continues = root as usize != at;
                if continues && self.orphan {
                    // (`Table::apply`: the root of an arena that is shown is, or the batch is refused)
                    if !s.shown(s.logs[w][root as usize]) {
                        continue;
                    }
                }
                if how == How::Keyed {
                    if self.no_keys {
                        continue;
                    }
                    ns.logs[w][at] = Ev::Dropped;
                } else {
                    ns.logs[w][at] = Ev::Stored { t: s.now, root };
                }
                out.push(ns);
            }
        }
        let f = self.floor(s);
        if f != s.floor {
            out.push(State { floor: f, ..*s });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        for l in &s.logs {
            for (i, e) in l.iter().enumerate() {
                let Ev::Stored { root, .. } = *e else {
                    continue;
                };
                if !s.shown(*e) {
                    continue;
                }
                // (a root's first event is itself; one that names a root after it is not an event of the codec)
                if !(root as usize..=i).all(|j| s.shown(l[j])) {
                    return Err("Whole");
                }
            }
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_extents/", $name),
            spec: "CellExtents",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_extents", None, false, RULES;
        "MC_extents_not_whole", Some("Whole"), false, Extents { whole: false, ..RULES };
        "MC_extents_once", Some("Whole"), false, Extents { settles: false, ..RULES };
        "MC_extents_orphan", Some("Whole"), false, Extents { orphan: false, ..RULES };
        "MC_extents_keyed", Some("Whole"), false, Extents { no_keys: false, ..RULES };
    }
}

/// Why: the model's floor is a rule of the code (`Core::arena_floor`), so what it does at a given
/// state is worth being said: a log whose first event the age keeps is read from its root, which
/// lowers the stream's floor, and a floor that was higher stays.
#[test]
fn the_floor_is_lowered_to_the_root_of_what_the_age_keeps() {
    let mut s = State {
        now: 5,
        logs: [[Ev::Free; E]; W],
        floor: 0,
    };
    // log 0: a root at 1, then events at 2 and 4; the age keeps from 3: event 2 (at 4) is the first
    s.logs[0][0] = Ev::Stored { t: 1, root: 0 };
    s.logs[0][1] = Ev::Stored { t: 2, root: 0 };
    s.logs[0][2] = Ev::Stored { t: 4, root: 0 };
    assert_eq!(RULES.floor(&s), 1);
    assert_eq!(
        Extents {
            whole: false,
            ..RULES
        }
        .floor(&s),
        3
    );
    s.floor = 2;
    assert_eq!(RULES.floor(&s), 2, "a floor never falls");
}

/// Why: a floor lowered to one log's root shows what the other logs have from there on (the counterexample
/// of `MC_extents_once`): log 0's event at 1 has its root at 0, below the floor that log 1's root at 1 made.
#[test]
fn the_floor_is_lowered_for_what_it_shows_of_other_logs() {
    let mut s = State {
        now: 4,
        logs: [[Ev::Free; E]; W],
        floor: 0,
    };
    s.logs[0][0] = Ev::Stored { t: 0, root: 0 };
    s.logs[0][1] = Ev::Stored { t: 1, root: 0 };
    s.logs[1][0] = Ev::Stored { t: 1, root: 0 };
    s.logs[1][1] = Ev::Stored { t: 4, root: 0 };
    assert_eq!(RULES.floor(&s), 0);
    assert_eq!(
        Extents {
            settles: false,
            ..RULES
        }
        .floor(&s),
        1
    );
}

/// Why: a log that wrote after its arena was taken is refused, and a root is not: the model's
/// `orphan` rule is about the first alone.
#[test]
fn a_root_is_taken_where_its_arena_was_not() {
    let mut s = State {
        now: 5,
        logs: [[Ev::Free; E]; W],
        floor: 3,
    };
    s.logs[0][0] = Ev::Stored { t: 1, root: 0 };
    let mut out = vec![];
    RULES.next(&s, &mut out);
    let w0: Vec<_> = out.iter().filter(|n| n.logs[0][1] != Ev::Free).collect();
    assert_eq!(w0.len(), 1, "{w0:?}");
    assert_eq!(w0[0].logs[0][1], Ev::Stored { t: 5, root: 1 });
}
