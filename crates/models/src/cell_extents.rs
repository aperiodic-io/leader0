//! Context extents on the cell: a class with `extents` stores each event of a writer log as what it
//! adds to the events before it (`leader0_wire::codec`): a chain, whose first event is its root (its
//! arena's start), and every other event names how far back its root is. An event is rebuilt from
//! its root on, so the batches of that chain are all there or the event is not served. The old
//! engine kept this by rules of its own (`ExtentsTrim`, crates/models/src/extents.rs:
//! `WholeArenas`, `HoldArena`, `CloseIdle`); this model is where the cell's version runs: the one
//! leader's log of ops. Modelled before it is built (AGENTS.md, Formal verification 5).
//!
//! What retention does on a cell is a stream's floor in time: none accepted before it is read. The
//! leader puts a request for one in a `Drop` (`Core::retain`: the age's, or a byte cut's, which
//! may be any time up to now), and every node applies the `Drop` alike, after the entries that
//! were queued before it. The table makes the stream's floor of the request as it applies it
//! (`Table::drop`, rule `at_apply`): the request lowered to where the arenas of what it shows
//! start, and no lower than the stream's last. It cannot be made where the leader decides: a batch
//! ordered between the two may continue an arena whose root the request would take, and passes
//! `orphan` against the table as it was. A batch that continues an arena whose root the table no
//! longer shows is refused as it is applied (`orphan`).
//!
//! The model has a stream of two writer logs, `E` events each, a clock and an age; a floor `f`,
//! every event accepted at `f` or later is shown. Actions:
//! - `Tick`: the clock moves on.
//! - `Append(w, how)`: log `w` is written to at the clock's time: a root (a new arena), the next of
//!   its arena, or one that carries a dedup id (`Keyed`), which the broker may take for one it has
//!   dropped already and store nothing of, though the writer's chain goes on as if it did.
//! - `Decide(f0)`: the leader, with no `Drop` under way, puts one in its log, of a request `f0`:
//!   the age's, or any later time, which is what a byte cut (`Limits::halved`, a class's
//!   `retention_bytes`) asks for. (Without `at_apply`, of that request lowered by what it sees.)
//! - `Apply`: the `Drop` is applied, with whatever was ordered before it.
//! - `Lose`: a leader that put one in the log dies before it is committed: it is not applied. One
//!   that the next leader inherits is `Apply`'s.
//!
//! Not modelled, for what holds: a retry of a batch (a duplicate of one that is shown is answered
//! as one, and of one that is not it is refused, as one whose root is gone is: it stores nothing,
//! so it can make no orphan); how the floor is carried (it is the stream's own, held by its row in
//! the table: the `Drop` says one request for a class, whose streams the table lowers each, so a
//! stream made between decide and apply has no floor but the request, which is no higher than the
//! time of what it has); and a class with `retention_bytes`, which the config refuses beside `extents`
//! (old engine: `kept_by_age`), the byte cuts being the cell's own, above.
//!
//! Invariant `Whole`: of every event shown, the events from its root to it are all stored and
//! shown, so that it can be rebuilt.
//!
//! The rules:
//! - `whole`: the floor is lowered to the roots of what it keeps: off, an event may stand without
//!   its root (a byte cut's request included).
//! - `at_apply`: the floor is made as the `Drop` is applied: off, as it is decided, and the batches
//!   between the two are not seen.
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
    /// A `Drop` that is in the log and not applied: its request.
    pending: Option<u8>,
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
    at_apply: bool,
}

const RULES: Extents = Extents {
    whole: true,
    orphan: true,
    no_keys: true,
    settles: true,
    at_apply: true,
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
    /// `Table::drop`: the floor of a request `f` that the stream has `s`. Lowering it to a log's root
    /// shows what the other logs have from there on, and of those events the roots may be lower
    /// still (rule `settles`): it goes down till no event it shows lacks its root.
    fn settle(&self, s: &State, mut f: u8) -> u8 {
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
            pending: None,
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
        match s.pending {
            None => {
                let cut = s.now.saturating_sub(AGE);
                for f0 in cut..=s.now {
                    let req = if self.at_apply {
                        f0
                    } else {
                        self.settle(s, f0)
                    };
                    out.push(State {
                        pending: Some(req),
                        ..*s
                    });
                }
            }
            Some(req) => {
                let f = if self.at_apply {
                    self.settle(s, req)
                } else {
                    req
                };
                out.push(State {
                    floor: f.max(s.floor),
                    pending: None,
                    ..*s
                });
                // (a leader that dies with it uncommitted)
                out.push(State {
                    pending: None,
                    ..*s
                });
            }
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
        "MC_extents_at_decide", Some("Whole"), false, Extents { at_apply: false, ..RULES };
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
        pending: None,
    };
    // log 0: a root at 1, then events at 2 and 4; the age keeps from 3: event 2 (at 4) is the first
    s.logs[0][0] = Ev::Stored { t: 1, root: 0 };
    s.logs[0][1] = Ev::Stored { t: 2, root: 0 };
    s.logs[0][2] = Ev::Stored { t: 4, root: 0 };
    assert_eq!(RULES.settle(&s, s.now.saturating_sub(AGE)), 1);
    assert_eq!(
        Extents {
            whole: false,
            ..RULES
        }
        .settle(&s, s.now.saturating_sub(AGE)),
        3
    );
    s.floor = 2;
    assert_eq!(
        RULES.settle(&s, s.now.saturating_sub(AGE)),
        2,
        "a floor never falls"
    );
}

/// Why: a floor lowered to one log's root shows what the other logs have from there on (the counterexample
/// of `MC_extents_once`): log 0's event at 1 has its root at 0, below the floor that log 1's root at 1 made.
#[test]
fn the_floor_is_lowered_for_what_it_shows_of_other_logs() {
    let mut s = State {
        now: 4,
        logs: [[Ev::Free; E]; W],
        floor: 0,
        pending: None,
    };
    s.logs[0][0] = Ev::Stored { t: 0, root: 0 };
    s.logs[0][1] = Ev::Stored { t: 1, root: 0 };
    s.logs[1][0] = Ev::Stored { t: 1, root: 0 };
    s.logs[1][1] = Ev::Stored { t: 4, root: 0 };
    assert_eq!(RULES.settle(&s, s.now.saturating_sub(AGE)), 0);
    assert_eq!(
        Extents {
            settles: false,
            ..RULES
        }
        .settle(&s, s.now.saturating_sub(AGE)),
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
        pending: None,
    };
    s.logs[0][0] = Ev::Stored { t: 1, root: 0 };
    let mut out = vec![];
    RULES.next(&s, &mut out);
    let w0: Vec<_> = out.iter().filter(|n| n.logs[0][1] != Ev::Free).collect();
    assert_eq!(w0.len(), 1, "{w0:?}");
    assert_eq!(w0[0].logs[0][1], Ev::Stored { t: 5, root: 1 });
}
