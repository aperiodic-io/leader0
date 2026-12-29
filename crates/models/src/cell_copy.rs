//! `leader0-node copy` into a cell, as today's copier sends it (`leader0_cluster::import::copy`):
//! the code is `crates/cell/src/carry.rs` (`Table::carry` applies each request's op).
//!
//! One writer's log of one stream. The source takes the writer's batches, and its retention takes
//! the oldest. A run of the copy suspends the prefix in the target under its token, reads the
//! source, and sends each batch it read (`Import::Take`), then what is gone below them
//! (`Import::Settle`): the batches first, so that in the target they wait at a gap till the
//! Settle comes. Each request is applied by an entry of the target's log at any time later, more
//! than once, or never, also after its run died and another began. The operator resumes the prefix
//! at any time, the Settle not come yet too. The last run, begun once the source is closed to
//! writes, has all its requests applied before it is resumed.
//!
//! - `token`: a request is applied only under the suspension it names (`Table::gated`). Off: a dead
//!   run's request changes the target after it was resumed (`Quiet`).
//! - `waits`: a copy's batch past a gap waits while its stream is under a suspension, unbounded by
//!   `HELD_MAX` and not forgotten (`Table::forget`). Off: one that the copier was told is taken is
//!   gone before the Settle lets it show (`Lost`).
//! - `settles`: the Settle moves the log to where the source's begins, and what waited shows
//!   (`Table::settle`). Off: the copy's batches wait at a gap nobody fills (`Lost`).
//! - `lets_go`: once the stream is resumed, what waits is forgotten when it is due, as a client's
//!   is. Off: a copy whose run ended before its Settle leaves batches waiting for ever (`Waits`).
//! - `once`: a batch that is there is not stored again (`Table::take_copied`). Off: `Once`.
//!
//! A copy may also run with no token into a target that is under no suspension (`bare`: every run
//! so; copy.feature, "A stream whose beginning retention took…"). Its batches past a gap
//! wait as a client's do, and patience passes at any time after one began to wait:
//! - `patience`: a copy's batches that wait hold retention back while the newest of their
//!   stream's came within patience (`PATIENCE_MS`, `Table::copied_from`): a copy that goes on
//!   sending keeps them all; a client's holds nothing back, as before. (One
//!   writer here: the code keeps them by stream, so a copy of many writers' logs keeps them too.) Off: retention forgets them before
//!   the Settle comes, which came in time (`Lost`).
//! - `lets_go`, here: once patience passed, what waits is forgotten. Off: a copy whose Settle never
//!   comes leaves batches waiting for ever (`Waits`). A Settle that comes after patience passed
//!   may find what it would show gone (`slow`): the model does not say that the copier notices.
//!
//! (Under a copy's run's suspension, `waits` keeps a copy's batches alone: the leader reads each one's entry
//! for its op, `Table::by_copy`; a client's from before the suspension goes when retention comes to it.)

use crate::checker::{Case, CheckResult, Model, check_safety};

const LONG: u8 = 3;
const RUNS: u8 = 2;

/// What a run read of the source as it began.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Read {
    trim: u8,
    len: u8,
    closed: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    /// The source: its batches, from `trim` on, and whether it takes no more.
    len: u8,
    trim: u8,
    closed: bool,
    /// Each run's read; the newest is `run` (0: none began).
    reads: [Read; RUNS as usize],
    run: u8,
    /// Which of the newest run's requests were applied: a batch a bit, then the Settle.
    done: u8,
    /// The target's log: where it goes on, what waits past a gap, what readers see, and how often
    /// each batch was stored.
    next: u8,
    held: u8,
    shown: u8,
    stored: [u8; LONG as usize],
    /// The prefix was resumed since the newest run began; and the time since then is due.
    resumed: bool,
    due: bool,
    /// A request changed the target while it was under no run of its own.
    late: bool,
    /// Patience passed before all of the newest run's requests were applied.
    slow: bool,
}

struct Copy {
    token: bool,
    waits: bool,
    settles: bool,
    lets_go: bool,
    once: bool,
    bare: bool,
    patience: bool,
}

const COPY: Copy = Copy {
    token: true,
    waits: true,
    settles: true,
    lets_go: true,
    once: true,
    bare: false,
    patience: true,
};

const BARE: Copy = Copy { bare: true, ..COPY };

const SETTLE: u8 = 1 << LONG;

impl Copy {
    /// Lets go of the batches `of` that wait: they are not stored any more.
    fn forget(s: &mut State, of: u8) {
        for b in (0..LONG).filter(|b| (s.held & of) >> b & 1 == 1) {
            s.stored[b as usize] -= 1;
        }
        s.held &= !of;
    }

    /// Shows what waits from `next` on.
    fn go_on(s: &mut State) {
        Self::forget(s, (1u8 << s.next) - 1);
        while s.next < LONG && s.held >> s.next & 1 == 1 {
            (s.held, s.shown) = (s.held & !(1 << s.next), s.shown | 1 << s.next);
            s.next += 1;
        }
    }

    /// Request `what` (a batch, or `SETTLE`) of run `r` (1-based), applied.
    fn apply(&self, s: &State, r: u8, what: u8, out: &mut Vec<State>) {
        let read = s.reads[r as usize - 1];
        // (with no token: taken while the stream is under no suspension, which it never is)
        let current = self.bare || r == s.run && !s.resumed;
        if self.token && !current {
            return; // (refused, and its copier told so)
        }
        let mut ns = *s;
        ns.late |= !current;
        if r == s.run {
            ns.done |= match what {
                SETTLE => SETTLE,
                b => 1 << b,
            };
        }
        if what == SETTLE {
            if self.settles {
                ns.next = ns.next.max(read.trim);
            }
            Self::go_on(&mut ns);
        } else {
            let b = what;
            let there = b < s.next || s.held >> b & 1 == 1;
            if !(there && self.once) {
                ns.stored[b as usize] += 1;
                match b == s.next {
                    true => {
                        ns.shown |= 1 << b;
                        ns.next += 1;
                        Self::go_on(&mut ns);
                    }
                    false if b > s.next => {
                        ns.held |= 1 << b;
                        // (patience begins anew for it)
                        ns.due &= !self.bare;
                    }
                    false => {}
                }
            }
        }
        out.push(ns);
    }
}

impl Model for Copy {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // The source: a batch, retention, closed to writes
        if !s.closed && s.len < LONG {
            out.push(State {
                len: s.len + 1,
                ..*s
            });
        }
        if s.trim < s.len {
            out.push(State {
                trim: s.trim + 1,
                ..*s
            });
        }
        if !s.closed {
            out.push(State { closed: true, ..*s });
        }
        // A run begins: the prefix is suspended under its token, and the source read
        if s.run < RUNS {
            let mut ns = *s;
            ns.reads[s.run as usize] = Read {
                trim: s.trim,
                len: s.len,
                closed: s.closed,
            };
            (ns.run, ns.done, ns.resumed, ns.due) = (s.run + 1, 0, false, false);
            ns.slow = false;
            out.push(ns);
        }
        // The operator resumes the prefix; and the time is due since
        if s.run > 0 && !s.resumed && !self.bare {
            out.push(State {
                resumed: true,
                ..*s
            });
        }
        if s.resumed && !s.due {
            let mut ns = State { due: true, ..*s };
            if self.lets_go {
                let held = ns.held;
                Self::forget(&mut ns, held);
            }
            out.push(ns);
        }
        // With no token: patience passes for what waits
        if self.bare && s.held != 0 && !s.due {
            let mut ns = State { due: true, ..*s };
            // (a batch waits only while its run's Settle is still to come: that run is slow)
            ns.slow = true;
            if self.lets_go {
                let held = ns.held;
                Self::forget(&mut ns, held);
            }
            out.push(ns);
        }
        // Forget: what waits at a gap and is due, while it is under the copy's suspension too, or
        // with no token before patience passed
        let early = match self.bare {
            true => !self.patience,
            false => !self.waits && !s.resumed,
        };
        if early && s.held != 0 {
            let mut ns = *s;
            Self::forget(&mut ns, s.held);
            out.push(ns);
        }
        // A request of a run is applied: the batches it read, and the Settle once its batches are
        // answered (the copier's order); a dead run's, any of them
        for r in 1..=s.run {
            let read = s.reads[r as usize - 1];
            for b in read.trim..read.len {
                self.apply(s, r, b, out);
            }
            let all = ((1u8 << read.len) - 1) & !((1u8 << read.trim) - 1);
            if r < s.run || s.done & all == all {
                self.apply(s, r, SETTLE, out);
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.late {
            return Err("Quiet");
        }
        if s.stored.iter().any(|&n| n > 1) {
            return Err("Once");
        }
        if (s.resumed || self.bare) && s.due && s.held != 0 {
            return Err("Waits");
        }
        // (the last run, once all it sent is applied: what the source had then, readers see)
        if s.run > 0 {
            let read = s.reads[s.run as usize - 1];
            let all = ((1u8 << read.len) - 1) & !((1u8 << read.trim) - 1);
            if read.closed && !s.slow && s.done == all | SETTLE && s.shown & all != all {
                return Err("Lost");
            }
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_copy/", $name),
            spec: "CellCopy",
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
        "MC_copy", None, false, COPY;
        "MC_copy_any_token", Some("Quiet"), false, Copy { token: false, ..COPY };
        "MC_copy_forgets", Some("Lost"), false, Copy { waits: false, ..COPY };
        "MC_copy_unsettled", Some("Lost"), false, Copy { settles: false, ..COPY };
        "MC_copy_waits_on", Some("Waits"), false, Copy { lets_go: false, ..COPY };
        "MC_copy_twice", Some("Once"), false, Copy { once: false, ..COPY };
        "MC_copy_bare", None, false, BARE;
        "MC_copy_bare_forgets", Some("Lost"), false, Copy { patience: false, ..BARE };
        "MC_copy_bare_waits_on", Some("Waits"), false, Copy { lets_go: false, ..BARE };
    }
}
