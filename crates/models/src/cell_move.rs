//! A tenant moved between two cells that each have one replicated log (`crates/cell`; `mv` there
//! is the cell's half, `mover` the mover's; docs/proposals/cell.md). What `TenantMove`
//! (`cells.rs`) asks every node of a cluster for, the log answers here: a cell's step is one entry,
//! so whatever came before it is stored and whatever comes after is refused, and no node has to be
//! waited for.
//!
//! The tenant has one stream. Clients write to it in either cell, whatever they were told, and send
//! again what was stored. A run of the mover may die between any two steps, and any command it sent
//! may arrive late, or a second time: that is also a cell's leader dying with the command in hand.
//! Runs go on, or give the move up; the tenant may move back. One node of a cell (`lag`) is behind
//! what the cell has decided, by any amount; the copy and readers may meet it. Retention takes a cell's
//! oldest batches at any moment, between two pages of the copy too (the target's own as it is copied to
//! is left out: its places are its own).
//!
//! `OneCell`: one cell at most takes the tenant's writes. `OneOrder`: a cell that serves the tenant
//! has exactly what was acknowledged and not deleted, each once and in the order it was
//! acknowledged in, but for the first of them, if retention took those. `Prefix`: a node behind shows what the tenant once was, and `SaysNone`: never
//! that it has nothing, for the reason that it has not heard of it. `DeletedStays`: a write
//! that was deleted is not taken again. `Freed`: with no move recorded and no run, the cell that the
//! directory names serves the tenant.
//!
//! - `own_token`: a run's token is a new version of the directory (off: a run that finds a move
//!   recorded goes by the version it finds).
//! - `source_token`, `target_token`: a cell refuses a command of a lower token than it has seen.
//! - `fence`: the tenant's writes are refused in the source before the last of it is read.
//! - `after_fence`: what the source has in the end is read on a node that has applied the fence.
//! - `whole`: the target takes the stream's row only once its copy is as far as the row says (so the
//!   batches may be read on any node, one behind too).
//! - `in_turn`: it passes over a batch that is not past its copy's place (off: a command that comes
//!   twice is stored twice).
//! - `row_rules`: the row replaces what the target has (off: what was deleted meanwhile stays).
//! - `anew`: a page that begins past what retention took since the page before has the copy begin again from
//!   there (off: the stream has a hole).
//! - `numbers`: the row has each writer's next number, with what retention took counted (off: such a batch,
//!   sent again, is stored after the newer ones).
//! - `floor`: the row has the stream's floor, below which deleted epochs are refused.
//! - `same_source`: a copy goes on only from the same stay in the source that it was begun from, or
//!   it is begun anew (off: places in another log are taken for this one's).
//! - `close`: the source serves no more reads, by an entry of its log, before the target opens. That
//!   entry is also what a run that gives the move up goes by.
//! - `asks_if_closed`: a source that is closed is opened again only by a run that the target has
//!   told it is not open, and whose token it has.
//! - `closed_stays`, `open_stays`: a command that comes again does not take a cell back: a fence
//!   opens no closed source to readers, and a hold empties no open target.
//! - `asks_if_none`: a node that has never heard of what it is asked for asks its cell's leader before it
//!   says so (off: one that is behind says that the tenant, just moved here, has nothing).
//! - `retired_first`: a cell that the tenant left takes it again only once it was retired there (off: what
//!   it still has is taken for a copy).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Batches there are, and records a cell may come to hold with a rule off.
const MOST: usize = 4;

/// Batches in their order, each with its place in its cell's log.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Recs {
    n: u8,
    id: [u8; MOST],
    at: [u8; MOST],
}

impl Recs {
    fn push(&mut self, id: u8, at: u8) {
        if (self.n as usize) < MOST {
            (self.id[self.n as usize], self.at[self.n as usize]) = (id, at);
            self.n += 1;
        }
    }
    fn ids(&self) -> &[u8] {
        &self.id[..self.n as usize]
    }
    fn keep(self, ids: &[u8]) -> Recs {
        let mut out = Recs::default();
        for i in (0..self.n as usize).filter(|&i| ids.contains(&self.id[i])) {
            out.push(self.id[i], self.at[i]);
        }
        out
    }
    /// The first record past `at`.
    fn past(&self, at: u8) -> Option<(u8, u8)> {
        let mut all = (0..self.n as usize).map(|i| (self.id[i], self.at[i]));
        all.find(|r| r.1 > at)
    }
}

/// `mv::Phase`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Phase {
    /// The tenant was never here.
    Never,
    Serves,
    /// It reads, and does not write.
    Fenced,
    Closed,
    /// Being copied to.
    Import,
    /// It left, and what it had is deleted.
    Gone,
}
use Phase::*;

/// A cell as an entry of its log left it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Cell {
    phase: Phase,
    token: u8,
    /// The token under which it began to serve the tenant: which stay this is.
    born: u8,
    /// The stay in the source that it copies, and how far.
    src: u8,
    from: u8,
    whole: bool,
    recs: Recs,
    /// The place of the newest batch, there or not (`mv::newest`); through which retention took
    /// them, and which it took, by bits (what their writers' next numbers say).
    newest: u8,
    oldest: u8,
    gone: u8,
    /// The last place given out.
    place: u8,
    floor: bool,
}

const EMPTY: Cell = Cell {
    phase: Never,
    token: 0,
    born: 0,
    src: 0,
    from: 0,
    whole: false,
    recs: Recs {
        n: 0,
        id: [0; MOST],
        at: [0; MOST],
    },
    newest: 0,
    oldest: 0,
    gone: 0,
    place: 0,
    floor: false,
};

/// `mv::Move` and `mv::Import`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Op {
    Hold {
        src: u8,
    },
    Import {
        from: u8,
        id: u8,
        to: u8,
        anew: bool,
    },
    Row {
        recs: Recs,
        newest: u8,
        gone: u8,
        floor: bool,
    },
    Open,
    Fence,
    Close,
    Lift {
        sure: bool,
    },
    Retire,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Sent {
    cell: u8,
    token: u8,
    op: Op,
}

/// A run's next step (`mover::run`, `mover::back`, `mover::retire`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Step {
    Hold,
    /// The copy, while the tenant writes.
    Copy,
    Fence,
    /// The last of it, and the row.
    Last,
    Close,
    Open,
    Cut,
    // a run that gives the move up
    Lift,
    Ask,
    LiftSure,
    Clean,
    Forget,
    // the command after a move
    Retire,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    cell: [Cell; 2],
    /// A node that is behind, of the cell the model says.
    lag: Cell,
    /// The directory: the tenant's cell, whether it is being moved to the other, the version.
    home: u8,
    moving: bool,
    version: u8,
    run: Option<(u8, Step)>,
    /// Commands that may arrive yet.
    late: [Option<Sent>; 2],
    /// What was acknowledged and not deleted, in its order; and what that was before the delete.
    now: Recs,
    before: Recs,
    deleted: bool,
    /// A deleted write was taken again.
    back: bool,
    /// What retention took of `now` and `before`, by bits, and how often it ran.
    taken: u8,
    drops: u8,
}

struct CellMove {
    tokens: u8,
    writes: u8,
    drops: u8,
    slots: usize,
    /// The cell with a node behind.
    lag: usize,
    /// Begun with the target holding what a move given up left there, from an earlier stay.
    leftover: bool,
    own_token: bool,
    source_token: bool,
    target_token: bool,
    fence: bool,
    after_fence: bool,
    whole: bool,
    in_turn: bool,
    row_rules: bool,
    anew: bool,
    numbers: bool,
    floor: bool,
    same_source: bool,
    close: bool,
    asks_if_closed: bool,
    closed_stays: bool,
    open_stays: bool,
    retired_first: bool,
    asks_if_none: bool,
}

const ALL: CellMove = CellMove {
    tokens: 3,
    writes: 2,
    drops: 0,
    slots: 1,
    lag: 0,
    leftover: false,
    own_token: true,
    source_token: true,
    target_token: true,
    fence: true,
    after_fence: true,
    whole: true,
    in_turn: true,
    row_rules: true,
    anew: true,
    numbers: true,
    floor: true,
    same_source: true,
    close: true,
    asks_if_closed: true,
    closed_stays: true,
    open_stays: true,
    retired_first: true,
    asks_if_none: true,
};

impl CellMove {
    /// A cell's log has the command (`Marks::apply`).
    fn land(&self, c: &mut Cell, m: Sent) {
        let source = matches!(m.op, Op::Fence | Op::Close | Op::Lift { .. } | Op::Retire);
        let checks = if source {
            self.source_token
        } else {
            self.target_token
        };
        if checks && m.token < c.token {
            return;
        }
        let token = c.token.max(m.token);
        match m.op {
            Op::Hold { src } => {
                let goes_on = c.phase == Import && (c.src == src || !self.same_source);
                let takes = match c.phase {
                    Never | Import | Gone => true,
                    Closed => !self.retired_first,
                    Serves => !self.open_stays,
                    Fenced => false,
                };
                // (one that serves has the token too: no older run's command does anything there)
                if c.phase == Serves {
                    c.token = token;
                }
                if !takes {
                    return;
                }
                let kept = c.phase == Closed || c.phase == Serves;
                let was = *c;
                *c = Cell {
                    phase: Import,
                    token,
                    src,
                    place: was.place,
                    ..EMPTY
                };
                if goes_on || kept {
                    (c.recs, c.from, c.floor) = (was.recs, was.from, was.floor);
                    (c.newest, c.gone) = (was.newest, was.gone);
                    // (the row is given anew under each token, and a hold that comes twice takes
                    // nothing back)
                    c.whole = was.whole && was.token == token;
                }
            }
            Op::Import { from, id, to, anew } => {
                if c.phase != Import || c.whole || (self.target_token && m.token != c.token) {
                    return;
                }
                if from > c.from || (self.in_turn && from != c.from) {
                    return;
                }
                if anew && self.anew {
                    c.recs = Recs::default();
                }
                if id > 0 {
                    c.place += 1;
                    c.recs.push(id, c.place);
                    c.newest = c.place;
                }
                c.from = c.from.max(to);
            }
            Op::Row {
                recs,
                newest,
                gone,
                floor,
            } => {
                let takes = c.phase == Import && !c.whole;
                let takes = takes && (m.token == c.token || !self.target_token);
                if !takes || (self.whole && c.from < newest) {
                    return;
                }
                if self.row_rules {
                    let left = |&i: &u8| recs.ids().contains(&i) || gone >> i & 1 == 1;
                    let ids: Vec<u8> = c.recs.ids().iter().copied().filter(left).collect();
                    c.recs = c.recs.keep(&ids);
                }
                // (what was written once and is not here: gone before it was copied)
                if self.numbers {
                    let once = recs.ids().iter().fold(gone, |m, i| m | 1 << i);
                    c.gone = c.recs.ids().iter().fold(once, |m, i| m & !(1 << i));
                }
                c.floor = floor && self.floor;
                c.whole = true;
            }
            Op::Open => {
                if c.phase == Import && c.whole && (m.token == c.token || !self.target_token) {
                    c.phase = Serves;
                    (c.born, c.src, c.from, c.whole) = (m.token, 0, 0, false);
                }
            }
            Op::Fence => match c.phase {
                Serves | Fenced => (c.phase, c.token) = (Fenced, token),
                Closed if self.closed_stays => c.token = token,
                Closed => (c.phase, c.token) = (Fenced, token),
                _ => {}
            },
            Op::Close => {
                if c.phase == Fenced || (c.phase == Serves && !self.fence) {
                    (c.phase, c.token) = (Closed, token);
                }
            }
            Op::Lift { sure } => match c.phase {
                Serves | Fenced => (c.phase, c.token) = (Serves, token),
                Closed if sure || !self.asks_if_closed => (c.phase, c.token) = (Serves, token),
                _ => {}
            },
            Op::Retire => {
                if matches!(c.phase, Closed | Import | Gone) {
                    *c = Cell {
                        phase: Gone,
                        token,
                        place: c.place,
                        ..EMPTY
                    };
                }
            }
        }
    }

    /// The run sends `op`, and goes on by what `then` makes of the cell's answer. Or it is not
    /// answered, and the command may arrive yet: the run sends it again, or dies.
    fn send(
        &self,
        s: &State,
        cell: u8,
        op: Op,
        out: &mut Vec<State>,
        then: impl Fn(&Cell) -> Option<Step>,
    ) {
        let (token, _) = s.run.expect("a run sends");
        let m = Sent { cell, token, op };
        let kept = |s: &State| {
            let at = (0..self.slots).find(|&i| s.late[i].is_none())?;
            let mut ns = *s;
            ns.late[at] = Some(m);
            ns.late.sort_by_key(|m| m.is_none());
            Some(ns)
        };
        out.extend(kept(s));
        let mut ns = *s;
        self.land(&mut ns.cell[cell as usize], m);
        ns.run = then(&ns.cell[cell as usize]).map(|step| (token, step));
        out.push(ns);
        out.extend(kept(&ns));
    }

    fn step(&self, s: &State, step: Step, out: &mut Vec<State>) {
        let (from, to) = (s.home, 1 - s.home);
        let (source, target) = (s.cell[from as usize], s.cell[to as usize]);
        let hold = Op::Hold { src: source.born };
        match step {
            Step::Hold => self.send(s, to, hold, out, |c| match c.phase {
                Serves => Some(Step::Cut),
                Import => Some(Step::Copy),
                _ => None,
            }),
            Step::Copy | Step::Last => {
                let mut nodes = vec![source];
                if from as usize == self.lag {
                    nodes.push(s.lag);
                }
                // (by any node: one behind has fewer)
                for n in &nodes {
                    let page = match n.recs.past(target.from) {
                        Some((id, at)) => (id, at),
                        None if n.newest > target.from => (0, n.newest),
                        None => continue,
                    };
                    let from = target.from;
                    let op = Op::Import {
                        from,
                        id: page.0,
                        to: page.1,
                        anew: from > 0 && n.oldest > from,
                    };
                    self.send(s, to, op, out, |_| Some(step));
                }
                if step == Step::Copy {
                    let (token, _) = s.run.expect("it runs");
                    let next = if self.fence { Step::Fence } else { Step::Last };
                    out.push(State {
                        run: Some((token, next)),
                        ..*s
                    });
                    return;
                }
                nodes.truncate(if self.after_fence { 1 } else { 2 });
                for n in nodes {
                    let op = Op::Row {
                        recs: n.recs,
                        newest: n.newest,
                        gone: n.gone,
                        floor: n.floor,
                    };
                    self.send(s, to, op, out, |c| match c.whole {
                        true if self.close => Some(Step::Close),
                        true => Some(Step::Open),
                        false => Some(Step::Last),
                    });
                }
            }
            Step::Fence => self.send(s, from, Op::Fence, out, |c| match c.phase {
                Fenced | Closed => Some(Step::Last),
                _ => None,
            }),
            Step::Close => self.send(s, from, Op::Close, out, |c| match c.phase {
                Closed => Some(Step::Open),
                _ => None,
            }),
            Step::Open => self.send(s, to, Op::Open, out, |c| match c.phase {
                Serves => Some(Step::Cut),
                _ => None,
            }),
            Step::Lift => self.send(s, from, Op::Lift { sure: false }, out, |c| match c.phase {
                Closed => Some(Step::Ask),
                _ => Some(Step::Clean),
            }),
            // (the target is open: the move only goes forward, and the operator is told so)
            Step::Ask => self.send(s, to, hold, out, |c| match c.phase {
                Serves => None,
                _ => Some(Step::LiftSure),
            }),
            Step::LiftSure => {
                self.send(s, from, Op::Lift { sure: true }, out, |_| Some(Step::Clean))
            }
            // (or not: the target may be down)
            Step::Clean => {
                self.send(s, to, Op::Retire, out, |_| Some(Step::Forget));
                let (token, _) = s.run.expect("it runs");
                out.push(State {
                    run: Some((token, Step::Forget)),
                    ..*s
                });
            }
            Step::Retire => self.send(s, to, Op::Retire, out, |_| None),
            Step::Cut | Step::Forget => out.push(State {
                home: if step == Step::Cut { to } else { from },
                moving: false,
                run: None,
                ..*s
            }),
        }
    }
}

impl Model for CellMove {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State {
            cell: [
                Cell {
                    phase: Serves,
                    ..EMPTY
                },
                EMPTY,
            ],
            lag: EMPTY,
            home: 0,
            moving: false,
            version: 0,
            run: None,
            late: [None; 2],
            now: Recs::default(),
            before: Recs::default(),
            deleted: false,
            back: false,
            taken: 0,
            drops: 0,
        };
        if self.leftover {
            // write 1 was at place 1 here when it was copied; the tenant left, and came back
            s.now.push(1, 0);
            let mut there = Recs::default();
            there.push(1, 1);
            let mut here = Recs::default();
            here.push(1, 2);
            s.cell[0] = Cell {
                born: 2,
                token: 2,
                recs: here,
                newest: 2,
                place: 2,
                ..s.cell[0]
            };
            s.cell[1] = Cell {
                phase: Import,
                token: 1,
                from: 1,
                recs: there,
                newest: 1,
                place: 1,
                ..EMPTY
            };
            s.version = 2;
        }
        s.lag = s.cell[self.lag];
        vec![s]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // a run begins, by the lock on the tenant: a move, one to give it up, the old cell's end
        if s.run.is_none() {
            let left = s.cell[1 - s.home as usize].phase == Closed;
            let begins: &[Step] = match s.moving {
                true => &[Step::Hold, Step::Lift],
                false if left => &[Step::Retire, Step::Hold],
                false => &[Step::Hold],
            };
            for &step in begins {
                let version = s.version + (self.own_token || !s.moving) as u8;
                if version <= self.tokens + 2 * self.leftover as u8 {
                    out.push(State {
                        version,
                        moving: step != Step::Retire,
                        run: Some((version, step)),
                        ..*s
                    });
                }
            }
        }
        if let Some((_, step)) = s.run {
            self.step(s, step, out);
            // Die: what it had sent may be on its way (`send`)
            out.push(State { run: None, ..*s });
        }
        // a command arrives late, or again
        for i in 0..2 {
            if let Some(m) = s.late[i] {
                let mut ns = *s;
                ns.late[i] = None;
                ns.late.sort_by_key(|m| m.is_none());
                self.land(&mut ns.cell[m.cell as usize], m);
                out.push(ns);
            }
        }
        // the node behind applies up to now
        if s.lag != s.cell[self.lag] {
            out.push(State {
                lag: s.cell[self.lag],
                ..*s
            });
        }
        // Drop(c): retention takes the cell's oldest batch
        for c in (0..2).filter(|&c| !matches!(s.cell[c].phase, Import)) {
            let r = s.cell[c].recs;
            if s.drops < self.drops && r.n > 0 {
                let mut ns = *s;
                let t = &mut ns.cell[c];
                t.recs = r.keep(&r.ids()[1..]);
                t.oldest = r.at[0];
                t.gone |= 1 << r.id[0];
                ns.taken |= 1 << r.id[0];
                ns.drops += 1;
                out.push(ns);
            }
        }
        for c in (0..2).filter(|&c| s.cell[c].phase == Serves) {
            // Write(id): new, or sent again. The cell knows the ones it has, and refuses those below
            // its floor
            for id in 1..=self.writes {
                let has = s.cell[c].recs.ids().contains(&id) || s.cell[c].gone >> id & 1 == 1;
                if has || s.cell[c].floor {
                    continue;
                }
                let mut ns = *s;
                let t = &mut ns.cell[c];
                t.place += 1;
                t.recs.push(id, t.place);
                t.newest = t.place;
                ns.now.push(id, 0);
                ns.back |= s.deleted && s.before.ids().contains(&id);
                out.push(ns);
            }
            if !s.deleted && s.now.n > 0 {
                let mut ns = *s;
                let t = &mut ns.cell[c];
                (t.recs, t.floor, t.newest, t.gone) = (Recs::default(), true, 0, 0);
                (ns.before, ns.now, ns.deleted) = (s.now, Recs::default(), true);
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.back {
            return Err("DeletedStays");
        }
        if s.cell.iter().filter(|c| c.phase == Serves).count() > 1 {
            return Err("OneCell");
        }
        let reads = |c: &Cell| matches!(c.phase, Serves | Fenced);
        // `ids` after some of its first, which retention took
        let left = |ids: &[u8]| {
            let taken = ids.iter().take_while(|&i| s.taken >> i & 1 == 1).count();
            (0..=taken).map(|k| ids[k..].to_vec()).collect::<Vec<_>>()
        };
        for c in s.cell.iter().filter(|c| reads(c)) {
            if !left(s.now.ids()).iter().any(|l| l == c.recs.ids()) {
                return Err("OneOrder");
            }
        }
        let was = |of: &Recs| (left(of.ids()).iter()).any(|l| l.starts_with(s.lag.recs.ids()));
        if reads(&s.lag) && !was(&s.now) && !was(&s.before) {
            return Err("Prefix");
        }
        // (a front sends readers there once the cell serves the tenant)
        let sent = s.cell[self.lag].phase == Serves && s.now.n > 0;
        if s.lag.phase == Never && sent && !self.asks_if_none {
            return Err("SaysNone");
        }
        if !s.moving && s.run.is_none() && s.cell[s.home as usize].phase != Serves {
            return Err("Freed");
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    const fn case(
        name: &'static str,
        expect: Option<&'static str>,
        run: fn() -> CheckResult,
    ) -> Case {
        Case {
            name,
            spec: "CellMove",
            source_file: file!(),
            expect,
            nightly: false,
            run,
        }
    }
    macro_rules! off {
        ($name:literal, $inv:literal, $($rule:ident: $v:expr),+) => {
            case(concat!("cell_move/MC_", $name), Some($inv), || {
                check_safety(&CellMove { $($rule: $v,)+ ..ALL })
            })
        };
    }
    vec![
        case("cell_move/MC_move", None, || check_safety(&ALL)),
        case("cell_move/MC_move_target_behind", None, || {
            check_safety(&CellMove { lag: 1, ..ALL })
        }),
        case("cell_move/MC_move_two_late", None, || {
            check_safety(&CellMove {
                slots: 2,
                writes: 1,
                ..ALL
            })
        }),
        case("cell_move/MC_move_and_back", None, || {
            check_safety(&CellMove {
                tokens: 4,
                writes: 1,
                ..ALL
            })
        }),
        case("cell_move/MC_move_leftover", None, || {
            check_safety(&CellMove {
                leftover: true,
                ..ALL
            })
        }),
        Case {
            nightly: true,
            ..case("cell_move/MC_move_big", None, || {
                check_safety(&CellMove {
                    tokens: 4,
                    slots: 2,
                    ..ALL
                })
            })
        },
        case("cell_move/MC_move_retention", None, || {
            check_safety(&CellMove {
                tokens: 2,
                writes: 3,
                drops: 2,
                ..ALL
            })
        }),
        off!("hole", "OneOrder", anew: false, writes: 3, drops: 2),
        off!("taken_again", "OneOrder", numbers: false, writes: 3, drops: 2),
        off!("rerun_token", "Freed", own_token: false),
        off!("source_any_token", "Freed", source_token: false),
        off!("target_any_token", "OneOrder", target_token: false),
        off!("unfenced", "OneOrder", fence: false),
        off!("row_of_a_node_behind", "OneOrder", after_fence: false),
        off!("row_before_its_batches", "OneOrder", whole: false),
        off!("import_twice", "OneOrder", in_turn: false),
        off!("row_adds_only", "OneOrder", row_rules: false),
        off!("no_floor", "DeletedStays", floor: false),
        off!("any_source", "OneOrder", same_source: false, leftover: true),
        off!("not_closed", "OneOrder", close: false),
        off!("lifted_unasked", "OneCell", asks_if_closed: false),
        off!("fence_reopens", "OneOrder", closed_stays: false),
        off!("hold_empties", "Freed", open_stays: false),
        off!("none_from_a_node_behind", "SaysNone", asks_if_none: false, lag: 1),
        off!("back_before_retired", "OneOrder", retired_first: false),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The steps that only a large case takes: what each finds, and over how many states.
    #[test]
    fn retention_and_a_row_that_was_there_have_the_states_they_had() {
        let small = |tokens, writes, drops| CellMove {
            tokens,
            writes,
            drops,
            ..ALL
        };
        let left = CellMove {
            leftover: true,
            ..small(2, 1, 1)
        };
        let got = [small(2, 2, 1), small(2, 2, 2), small(1, 3, 2), left].map(|m| {
            let r = check_safety(&m);
            (r.violated, r.distinct)
        });
        let want = [318_386, 639_052, 469_010, 37_168].map(|n| (None, n));
        assert_eq!(got, want);
    }
}
