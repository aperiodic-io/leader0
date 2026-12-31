//! Context extents on the cell: a class with `extents` stores each event of a writer log as what it
//! adds to the events before it (`leader0_wire::codec`): a chain, whose first event is its root (its
//! arena's start), and every other event names how far back its root is. An event is rebuilt from
//! its root on, so the batches of that chain are all there or the event is not served. The old
//! engine kept this by rules of its own (`ExtentsTrim`, crates/models/src/extents.rs:
//! `WholeArenas`, `HoldArena`, `CloseIdle`); this model is where the cell's version runs: the one
//! leader's log of ops. Modelled before it is built (AGENTS.md, Formal verification 5).
//!
//! The design is the simplest that keeps arenas whole, and its floors are each writer log's own:
//! - What a `Drop` carries is one request `req`, a time (`Limits`' `from_ms` of the class, which a
//!   snapshot has already): the age's, or any later time that a byte cut asks for. It never falls.
//! - A log holds what only its own appends change (`Log::roots`, the accept times of its arenas'
//!   roots, those it may still need; `Log::floor`), so no row is set by a `Drop`, a snapshot of the
//!   rows that entries touch holds all of it, and nodes that applied the same entries hold the same.
//! - What a log shows is its floor `floor(w)`, derived whenever it is asked: its own `floor` or,
//!   if higher, the time of its last root before `req` (the arena that holds its first event
//!   at or after `req` starts there, or later); and all of it, `req`, if its newest event is before `req`
//!   (rule `idle`: nothing of the log is wanted). A log's floor is its own, so one log's arena never holds
//!   back another's: nothing chains, and the cost of a floor is one look at a log's roots.
//! - A batch that continues an arena whose root the log no longer shows is refused (`orphan`), as it
//!   is applied, after the answers of a batch that was taken already (`Table::plain`: Duplicate,
//!   Taken): a retry of one that was stored is answered, whether it is shown or not, and stores nothing.
//! - A log that was idle (its newest event before `req`) and is written again takes `req` for its
//!   own `floor` (rule `sticky`): what it hid does not come back with its new root.
//!
//! The model has a stream of two writer logs, `E` events each, a clock and an age. Actions:
//! - `Tick`: the clock moves on.
//! - `Append(w, how)`: log `w` is written to at the clock's time: a root (a new arena), the next of
//!   its arena, or one that carries a dedup id (`Keyed`), which the broker may take for one it has
//!   dropped already and store nothing of, though the writer's chain goes on as if it did.
//! - `Decide(f0)`: the leader, with no `Drop` under way, puts one in its log, of a request `f0`: the age's,
//!   or any later time up to now.
//! - `Apply`: the `Drop` is applied, after whatever was ordered before it: `req` is the higher.
//! - `Lose`: a leader that put one in the log dies before it is committed: it is not applied.
//!
//! Invariants: `Whole` (of every event shown, the events from its root to it are all stored and
//! shown, so that it can be rebuilt), `Rises` (a log's floor never falls: what is hidden is not
//! shown again), `Takes` (a log whose newest event is before `req` shows nothing).
//!
//! The rules, each off failing:
//! - `lowers`: a log's floor is lowered to its last root before `req`: off, an event may stand without
//!   its root.
//! - `idle`: a log with nothing at or after `req` shows nothing: off, its last arena stays for ever.
//! - `sticky`: see above: off, a log written again after it was idle shows what it hid.
//! - `orphan`: a batch that continues an arena whose root is not shown is refused: off (it fails `Rises`, as
//!   the root comes back to be shown with a later one, and `Whole` besides), a writer
//!   that was away for longer than the age goes on with an event that cannot be rebuilt.
//! - `no_keys`: a batch with a dedup id is refused: off, one the broker drops leaves a hole in a chain.
//!
//! Not modelled: a batch ordered before a `Drop` and one after are both ruled by the floor as it is
//! derived when they are applied, so the order is not a state; `Limits::halved` and a class's
//! `retention_bytes` take what a byte cut's request says, never more (the config refuses
//! `retention_bytes` beside `extents`, as the old engine's `kept_by_age` does).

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
    /// Each log's own floor: what its appends set.
    own: [u8; W],
    /// What the `Drop`s applied ask for.
    req: u8,
    /// A `Drop` that is in the log and not applied: its request.
    pending: Option<u8>,
    /// The highest floor each log had: it never falls.
    high: [u8; W],
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum How {
    Root,
    Next,
    Keyed,
}

struct Extents {
    lowers: bool,
    idle: bool,
    sticky: bool,
    orphan: bool,
    no_keys: bool,
}

const RULES: Extents = Extents {
    lowers: true,
    idle: true,
    sticky: true,
    orphan: true,
    no_keys: true,
};

impl State {
    fn newest(&self, w: usize) -> Option<u8> {
        self.logs[w]
            .iter()
            .filter_map(|e| match e {
                Ev::Stored { t, .. } => Some(*t),
                _ => None,
            })
            .max()
    }

    /// The events a log has written.
    fn len(&self, w: usize) -> usize {
        self.logs[w].iter().take_while(|e| **e != Ev::Free).count()
    }

    /// The root of the chain that log `w` is writing: its last root.
    fn chain(&self, w: usize) -> Option<u8> {
        (0..self.len(w)).rev().find_map(|i| match self.logs[w][i] {
            Ev::Stored { root, .. } if root as usize == i => Some(root),
            _ => None,
        })
    }
}

impl Extents {
    /// `Log::floor` (`Sees`): what log `w` shows, from what its appends set and the request.
    fn floor(&self, s: &State, w: usize) -> u8 {
        let mut f = s.req;
        if let Some(newest) = s.newest(w)
            && self.lowers
            && !(self.idle && newest < s.req)
        {
            // (its last root before the request: the arena that has its first event at or
            // after it starts there, or at a later root)
            let root = s.logs[w]
                .iter()
                .enumerate()
                .rev()
                .find_map(|(i, e)| match e {
                    Ev::Stored { t, root } if *root as usize == i && *t < s.req => Some(*t),
                    _ => None,
                });
            f = root.unwrap_or(f);
        }
        f.max(s.own[w])
    }

    fn shown(&self, s: &State, w: usize, e: Ev) -> bool {
        matches!(e, Ev::Stored { t, .. } if t >= self.floor(s, w))
    }
}

impl Model for Extents {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            now: 0,
            logs: [[Ev::Free; E]; W],
            own: [0; W],
            req: 0,
            pending: None,
            high: [0; W],
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let from = out.len();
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
                    (How::Root, _) | (_, None) => at as u8,
                    (_, Some(r)) => r,
                };
                let continues = root as usize != at;
                if continues && self.orphan && !self.shown(s, w, s.logs[w][root as usize]) {
                    continue;
                }
                if how == How::Keyed {
                    if self.no_keys {
                        continue;
                    }
                    ns.logs[w][at] = Ev::Dropped;
                } else {
                    ns.logs[w][at] = Ev::Stored { t: s.now, root };
                    // (a log that was idle: its new root does not bring back what it hid)
                    let idle = s.newest(w).is_some_and(|n| n < s.req);
                    if self.sticky && idle && !continues {
                        ns.own[w] = ns.own[w].max(s.req);
                    }
                }
                out.push(ns);
            }
        }
        match s.pending {
            None => {
                for f0 in s.now.saturating_sub(AGE)..=s.now {
                    out.push(State {
                        pending: Some(f0),
                        ..*s
                    });
                }
            }
            Some(p) => {
                out.push(State {
                    req: s.req.max(p),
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
        let mut high = s.high;
        for (w, h) in high.iter_mut().enumerate() {
            *h = (*h).max(self.floor(s, w));
        }
        out[from..].iter_mut().for_each(|n| n.high = high);
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        for (w, l) in s.logs.iter().enumerate() {
            if self.floor(s, w) < s.high[w] {
                return Err("Rises");
            }
            if s.newest(w).is_some_and(|n| n < s.req) && l.iter().any(|e| self.shown(s, w, *e)) {
                return Err("Takes");
            }
            for (i, e) in l.iter().enumerate() {
                let Ev::Stored { root, .. } = *e else {
                    continue;
                };
                if self.shown(s, w, *e) && !(root as usize..=i).all(|j| self.shown(s, w, l[j])) {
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
        "MC_extents_not_lowered", Some("Whole"), false, Extents { lowers: false, ..RULES };
        "MC_extents_idle_kept", Some("Takes"), false, Extents { idle: false, ..RULES };
        "MC_extents_not_sticky", Some("Rises"), false, Extents { sticky: false, ..RULES };
        "MC_extents_orphan", Some("Rises"), false, Extents { orphan: false, ..RULES };
        "MC_extents_keyed", Some("Whole"), false, Extents { no_keys: false, ..RULES };
    }
}

/// Why: a log's floor is a rule of the code (`Log::floor`), so what it does at a given state is worth
/// being said: from the last root before the request, whatever the other log has; all of the log,
/// if nothing of it is at or after the request; and never below what the log took for its own.
#[test]
fn a_log_s_floor_is_its_last_root_before_the_request() {
    let mut s = State {
        now: 5,
        logs: [[Ev::Free; E]; W],
        own: [0; W],
        req: 3,
        pending: None,
        high: [0; W],
    };
    // log 0: a root at 1, then events at 2 and 4; the request keeps from 3: event 2 (at 4) is the first
    s.logs[0][0] = Ev::Stored { t: 1, root: 0 };
    s.logs[0][1] = Ev::Stored { t: 2, root: 0 };
    s.logs[0][2] = Ev::Stored { t: 4, root: 0 };
    // log 1: an arena at 0, all before the request: nothing of it is shown
    s.logs[1][0] = Ev::Stored { t: 0, root: 0 };
    assert_eq!((RULES.floor(&s, 0), RULES.floor(&s, 1)), (1, 3));
    assert_eq!(
        Extents {
            lowers: false,
            ..RULES
        }
        .floor(&s, 0),
        3
    );
    s.own[0] = 2;
    assert_eq!(RULES.floor(&s, 0), 2);
}

/// Why: a log that was idle and writes again is refused for what continues its arena, and takes a root:
/// the model's `orphan` and `sticky` are about the first alone.
#[test]
fn a_root_is_taken_where_its_arena_was_not() {
    let mut s = State {
        now: 5,
        logs: [[Ev::Free; E]; W],
        own: [0; W],
        req: 3,
        pending: None,
        high: [0; W],
    };
    s.logs[0][0] = Ev::Stored { t: 1, root: 0 };
    let mut out = vec![];
    RULES.next(&s, &mut out);
    let w0: Vec<_> = out.iter().filter(|n| n.logs[0][1] != Ev::Free).collect();
    assert_eq!(w0.len(), 1, "{w0:?}");
    assert_eq!(w0[0].logs[0][1], Ev::Stored { t: 5, root: 1 });
    assert_eq!(w0[0].own[0], 3, "what it hid stays hidden");
}
