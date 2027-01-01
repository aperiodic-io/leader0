//! A whole cell restored from its archive: every stream there is, by the mover's own path, as a
//! tenant whose one prefix is empty (`mv` in crates/cell; docs/proposals/cell.md). The copy
//! itself is `CellMove`'s, and so are its rules. New here is that the prefix is everybody's: a
//! command that empties the tenant empties the cell.
//!
//! Clients write whenever the cell lets them, and another tenant may be moved here. A run of the
//! restore may die between any two steps, and a command it sent may arrive late or twice. The operator
//! goes on with it, gives it up, or asks for either again, on the same disks.
//!
//! `WipesNothing`: what the cell acknowledged to a client, and what it has of another tenant, stays.
//! `BlocksNone`: once the restore is over, done or given up, another tenant can be moved here.
//! `Whole`: a cell that serves again after it has all of the archive. `Frees`: one that gave it up, and
//! was told that that is done, takes clients, whatever arrives after.
//!
//! - `empty`: the hold is refused by a cell that has anything.
//! - `as_applied`: by what it has when its log comes to the hold (off: when it was asked).
//! - `each`: a hold after one that was given up is no different (off: `Gone` is taken for empty).
//! - `others`: another tenant's mark is something (off: only streams are).
//! - `bars`: while it is copied, the cell takes no client's write and no other tenant.
//! - `lets_go`: and once it is over the empty prefix is nobody's (off: every name is still the restore's).
//! - `retires_once`: giving it up a second time does nothing (off: it empties the cell again).
//! - `gives_up_first`: one that is given up before its hold came leaves its mark all the same (off: the hold
//!   comes later, and bars a cell that nobody restores).
//! - `token`: a command of a lower token than the cell has seen is refused.
//!
//! That it opens only with all of the archive (`CellMove`'s `whole`) is an invariant here and no rule: a run
//! opens the cell after its last copy, and `token` refuses the open of an earlier run.

use crate::checker::{Case, CheckResult, Model, check_safety};

const ARCHIVE: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Phase {
    /// Nothing was ever restored here.
    #[default]
    Never,
    Import,
    Serves,
    Gone,
}
use Phase::*;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Op {
    /// `was_empty`: as the cell answered before it was sent.
    Hold {
        was_empty: bool,
    },
    Copy(u8),
    Open,
    /// Opens, and marks another tenant, which the restore left out, in the same entry.
    OpenBut,
    Retire,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Step {
    Ask,
    Send(Op),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    phase: Phase,
    token: u8,
    /// How much of the archive is here.
    copied: u8,
    /// Clients' batches here, by bit, and those acknowledged.
    has: u8,
    acked: u8,
    /// Another tenant: its mark is here (1), and streams of it too (2).
    other: u8,
    version: u8,
    run: Option<(u8, Step)>,
    late: [Option<(u8, Op)>; 2],
    /// The operator was told that it is given up, and began nothing since.
    given_up: bool,
    wiped: bool,
    blocked: bool,
}

struct Restore {
    tokens: u8,
    writes: u8,
    slots: usize,
    empty: bool,
    as_applied: bool,
    each: bool,
    others: bool,
    bars: bool,
    lets_go: bool,
    retires_once: bool,
    gives_up_first: bool,
    token: bool,
}

const ALL: Restore = Restore {
    tokens: 3,
    writes: 1,
    slots: 1,
    empty: true,
    as_applied: true,
    each: true,
    others: true,
    bars: true,
    lets_go: true,
    retires_once: true,
    gives_up_first: true,
    token: true,
};

impl Restore {
    fn is_empty(&self, s: &State) -> bool {
        s.has == 0 && s.copied == 0 && (s.other == 0 || (s.other == 1 && !self.others))
    }

    fn wipe(s: &mut State) {
        s.wiped |= s.other > 0;
        (s.has, s.copied, s.other) = (0, 0, 0);
    }

    /// The cell's log has the command (`Table::step`).
    fn land(&self, s: &mut State, (token, op): (u8, Op)) {
        if self.token && token < s.token {
            return;
        }
        let same = token == s.token || !self.token;
        match (op, s.phase) {
            (Op::Hold { was_empty }, Never | Gone) => {
                let empty = match self.as_applied {
                    true => self.is_empty(s),
                    false => was_empty,
                };
                let asked = s.phase == Never || self.each;
                if self.empty && asked && !empty {
                    return;
                }
                Self::wipe(s);
                s.phase = Import;
            }
            (Op::Hold { .. }, Import | Serves) => {}
            (Op::Copy(n), Import) if same && n == s.copied + 1 => s.copied = n,
            (Op::Open, Import) if same => s.phase = Serves,
            (Op::OpenBut, Import) if same => (s.phase, s.other) = (Serves, s.other.max(1)),
            (Op::Retire, Import) => {
                Self::wipe(s);
                s.phase = Gone;
            }
            (Op::Retire, Never) if self.gives_up_first => s.phase = Gone,
            (Op::Retire, Gone) if !self.retires_once => Self::wipe(s),
            (Op::Retire, Gone) => {}
            _ => return,
        }
        s.token = s.token.max(token);
    }

    /// What the run does next, by the cell's answer.
    fn then(&self, s: &State, op: Op) -> Option<Step> {
        match (op, s.phase) {
            (Op::Retire, _) => None,
            (_, Import) if s.copied < ARCHIVE => Some(Step::Send(Op::Copy(s.copied + 1))),
            (_, Import) => Some(Step::Send(Op::Open)),
            _ => None,
        }
    }
}

impl Model for Restore {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // the operator restores the cell, goes on with that, or gives it up
        if s.run.is_none() && s.version < self.tokens {
            for step in [Step::Ask, Step::Send(Op::Retire)] {
                out.push(State {
                    version: s.version + 1,
                    run: Some((s.version + 1, step)),
                    given_up: false,
                    ..*s
                });
            }
        }
        if let Some((token, step)) = s.run {
            out.push(State { run: None, ..*s }); // (it dies)
            match step {
                Step::Ask => out.push(State {
                    run: Some((
                        token,
                        Step::Send(Op::Hold {
                            was_empty: self.is_empty(s),
                        }),
                    )),
                    ..*s
                }),
                Step::Send(op) => {
                    let kept = |s: &State| {
                        let at = (0..self.slots).find(|&i| s.late[i].is_none())?;
                        let mut ns = *s;
                        ns.late[at] = Some((token, op));
                        Some(ns)
                    };
                    out.extend(kept(s));
                    let mut ns = *s;
                    self.land(&mut ns, (token, op));
                    ns.run = self.then(&ns, op).map(|step| (token, step));
                    ns.given_up = op == Op::Retire && matches!(ns.phase, Gone | Never);
                    out.push(ns);
                    out.extend(kept(&ns));
                    // (the run may have a tenant to leave out)
                    if op == Op::Open {
                        let mut ns = *s;
                        self.land(&mut ns, (token, Op::OpenBut));
                        ns.run = None;
                        out.push(ns);
                    }
                }
            }
        }
        // a command arrives late, or again
        for i in 0..self.slots {
            if let Some(m) = s.late[i] {
                let mut ns = *s;
                ns.late[i] = None;
                self.land(&mut ns, m);
                out.push(ns);
            }
        }
        let open = s.phase != Import || !self.bars;
        // Write: a client's
        for b in (0..self.writes).filter(|b| open && s.acked >> b & 1 == 0) {
            out.push(State {
                has: s.has | 1 << b,
                acked: s.acked | 1 << b,
                ..*s
            });
        }
        // Move: another tenant is held here, and then copied
        if open && s.other < 2 {
            let over = matches!(s.phase, Serves | Gone);
            out.push(match over && !self.lets_go {
                true => State {
                    blocked: true,
                    ..*s
                },
                false => State {
                    other: s.other + 1,
                    ..*s
                },
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.wiped || s.acked & !s.has != 0 {
            return Err("WipesNothing");
        }
        if s.blocked {
            return Err("BlocksNone");
        }
        if s.phase == Serves && s.copied < ARCHIVE {
            return Err("Whole");
        }
        if s.given_up && s.phase == Import {
            return Err("Frees");
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_restore/", $name),
            spec: "CellRestore",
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
        "MC_restore", None, false, Restore { slots: 2, writes: 2, ..ALL };
        "Nightly_restore", None, true, Restore { slots: 2, writes: 3, tokens: 5, ..ALL };
        "MC_restore_over_streams", Some("WipesNothing"), false, Restore { empty: false, ..ALL };
        "MC_restore_asked_before", Some("WipesNothing"), false, Restore { as_applied: false, ..ALL };
        "MC_restore_gone_is_empty", Some("WipesNothing"), false, Restore { each: false, ..ALL };
        "MC_restore_streams_alone", Some("WipesNothing"), false, Restore { others: false, ..ALL };
        "MC_restore_unbarred", Some("WipesNothing"), false, Restore { bars: false, ..ALL };
        "MC_restore_keeps_the_prefix", Some("BlocksNone"), false, Restore { lets_go: false, ..ALL };
        "MC_restore_retired_twice", Some("WipesNothing"), false, Restore { retires_once: false, ..ALL };
        "MC_restore_hold_after_the_end", Some("Frees"), false, Restore { gives_up_first: false, ..ALL };
        "MC_restore_any_token", Some("Frees"), false, Restore { token: false, ..ALL };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No rule's config reaches these two: the invariant, and what `WipesNothing` watches.
    #[test]
    fn a_cell_that_serves_a_part_of_the_archive_is_not_whole() {
        let s = State {
            phase: Serves,
            copied: ARCHIVE - 1,
            ..State::default()
        };
        assert_eq!(ALL.check_inv(&s, false), Err("Whole"));
    }

    #[test]
    fn every_batch_a_client_writes_is_acknowledged() {
        let mut out = vec![];
        Restore { writes: 2, ..ALL }.next(&State::default(), &mut out);
        let written: Vec<_> = out.iter().filter(|s| s.has != 0).collect();
        assert_eq!(written.len(), 2);
        assert!(written.iter().all(|s| s.acked == s.has));
    }
}
