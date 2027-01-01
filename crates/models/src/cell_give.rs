//! The tenants of a lost cell, their keys and classes, given to the one that its archive is restored
//! into (`give` in crates/cell/src/restore.rs). The streams are `CellRestore`'s; these are commands
//! about tenants (`State::restore_commands` of the edition), sent after the streams and before the
//! cell opens.
//!
//! The archive has two tenants. The first has a class, a live key and a revoked one, and is more
//! than one command holds: its create goes with its class, its keys after. An operator may leave the
//! second out, as another cell has it. A run holds the cell first (`Table::step`), which is refused where
//! there is a tenant, and empties a cell that a run of the other choice held. It dies between any two
//! steps and is run again, with that choice made otherwise too. A command that it sent may come once more, later: after the cell opened,
//! and after an operator has changed there what it says. But none of one run comes in the next: a cell
//! lets go of a command after some seconds. Somebody may make either tenant in the cell while it is
//! copied; what they make between the count and the open is as made after it (the entry that opens the cell
//! marks who was left out).
//!
//! `Has`: a cell opens with each tenant as the archive has it, but for those left out. `Out`: and with
//! none of those. `Stays`: what an operator does there afterwards stays. `Ends`: a run after one that
//! died is not refused for what that one did.
//!
//! - `before_open`: they are given before the cell opens (off: after, and a run that dies between leaves
//!   an open cell with none, that a run again finds restored).
//! - `wipes`: a hold of the other choice empties the cell of tenants too.
//! - `takes_there`: what is there already is taken as given.
//! - `same`: if a live key of it and its class are the archive's (off: any tenant of that name will do).
//! - `counted`: before it opens, the cell is to list those tenants and no others, each with as many keys.
//! - `class_with_create`: a class is sent with its tenant's create and never alone.
//! - `holds`: what was suspended is, in the entry that opens the cell (off: a restore lets in whom it was to
//!   keep out). Not in an entry before it: a run again could not give a tenant that is held.

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Key {
    #[default]
    None,
    /// The archive's.
    Live,
    /// Another of that name.
    Other,
    Revoked,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Tenant {
    here: bool,
    deleted: bool,
    /// 0: none, 1: the archive's, 2: an operator's of after.
    class: u8,
    live: Key,
    gone: Key,
    /// Suspended, and resumed since.
    held: bool,
    lifted: bool,
}

/// The first is as the archive has it; the second has its live key only.
const WHOLE: [Tenant; 2] = [
    Tenant {
        here: true,
        deleted: false,
        class: 1,
        live: Key::Live,
        gone: Key::Revoked,
        held: true,
        lifted: false,
    },
    Tenant {
        here: true,
        deleted: false,
        class: 0,
        live: Key::Live,
        gone: Key::None,
        held: false,
        lifted: false,
    },
];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Said {
    /// The first tenant with its class; the second with its key.
    Create(u8),
    /// The class alone, as it is sent where the tenant is there.
    Class,
    /// Of the first: the revoked one, issued and revoked in one command, and then the live one.
    Gone,
    Live,
}
use Said::*;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Step {
    Hold,
    Give(Said),
    Check,
    Open,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    tenants: [Tenant; 2],
    open: bool,
    /// Whether the run leaves out the second tenant, and what it does next.
    run: Option<(bool, Step)>,
    runs: u8,
    late: Option<Said>,
    /// The choice of the run that holds it.
    held: Option<bool>,
    foreign: bool,
    /// What an operator did after: revoked the live key, set a class, deleted the first tenant.
    revoked: bool,
    classed: bool,
    deleted: bool,
    broke: Option<&'static str>,
}

struct Give {
    runs: u8,
    before_open: bool,
    wipes: bool,
    takes_there: bool,
    same: bool,
    counted: bool,
    class_with_create: bool,
    holds: bool,
}

const ALL: Give = Give {
    runs: 3,
    before_open: true,
    wipes: true,
    takes_there: true,
    same: true,
    counted: true,
    class_with_create: true,
    holds: true,
};

/// `State::apply` of the tenancy: whether it was taken, or is refused for what is there.
fn apply(t: &mut [Tenant; 2], c: Said) -> bool {
    let i = matches!(c, Create(1)) as usize;
    let t = &mut t[i];
    match c {
        Create(_) if t.here || t.deleted => return false,
        Create(_) => {
            t.here = true;
            match i {
                0 => t.class = 1,
                _ => t.live = Key::Live,
            }
        }
        _ if !t.here => return false,
        Class => t.class = 1,
        Gone if t.gone == Key::None => t.gone = Key::Revoked,
        Gone => return false,
        Live if t.live == Key::None => t.live = Key::Live,
        // (the same key issued again is issued)
        Live => return t.live == Key::Live,
    }
    true
}

impl Give {
    fn first(&self) -> Step {
        match self.before_open {
            true => Step::Give(Create(0)),
            false => Step::Open,
        }
    }

    fn after(&self, c: Said, out: bool) -> Option<Step> {
        let done = match self.before_open {
            true => Some(Step::Check),
            false => None,
        };
        match c {
            Create(0) => Some(Step::Give(Gone)),
            Class => Some(Step::Give(Gone)),
            Gone => Some(Step::Give(Live)),
            Live if !out => Some(Step::Give(Create(1))),
            _ => done,
        }
    }

    /// The cell opens: is it what it is to be?
    fn opens(&self, s: &mut State, out: bool) {
        s.open = true;
        // (`Step::OpenBut` carries it)
        s.tenants[0].held |= self.holds;
        let is = |i: usize| s.tenants[i] == WHOLE[i];
        if !is(0) || !out && !is(1) {
            s.broke = Some("Has");
        } else if out && s.tenants[1].here {
            s.broke = Some("Out");
        }
    }
}

fn keys(t: &Tenant) -> u8 {
    let live = |k| matches!(k, Key::Live | Key::Other) as u8;
    live(t.live) + live(t.gone)
}

impl Model for Give {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.broke.is_some() {
            return;
        }
        let mut put = |f: &dyn Fn(&mut State)| {
            let mut ns = *s;
            f(&mut ns);
            out.push(ns);
        };
        // an operator runs it; one that finds the cell open is done
        if s.run.is_none() && !s.open && s.runs < self.runs {
            for leaves in [false, true] {
                put(&|n| (n.run, n.runs, n.late) = (Some((leaves, Step::Hold)), s.runs + 1, None));
            }
        }
        if let Some((leaves, step)) = s.run {
            put(&|n| n.run = None); // (it dies)
            match step {
                Step::Hold => put(&|n| {
                    let empty = n.tenants == [Tenant::default(); 2];
                    n.run = (s.held.is_some() || empty).then_some((leaves, self.first()));
                    if s.held == Some(!leaves) && self.wipes {
                        n.tenants = Default::default();
                    }
                    if n.run.is_some() {
                        n.held = Some(leaves);
                    }
                }),
                Step::Give(c) => {
                    let then = |n: &mut State| {
                        let there = !apply(&mut n.tenants, c);
                        n.run = self.after(c, leaves).map(|step| (leaves, step));
                        if there && !self.takes_there {
                            n.run = None;
                            if !s.foreign && s.runs > 1 {
                                n.broke = Some("Ends");
                            }
                        } else if there && c == Create(0) && !self.class_with_create {
                            n.run = Some((leaves, Step::Give(Class)));
                        }
                    };
                    put(&then);
                    put(&|n| {
                        then(n);
                        n.late = Some(c);
                    });
                }
                Step::Check => put(&|n| {
                    let as_many = |i: usize| match i == 1 && leaves {
                        true => !n.tenants[i].here,
                        false => n.tenants[i].here && keys(&n.tenants[i]) == keys(&WHOLE[i]),
                    };
                    let same = |i: usize| {
                        let (t, w) = (&n.tenants[i], &WHOLE[i]);
                        i == 1 && leaves || (t.live, t.class) == (w.live, w.class)
                    };
                    let ok = (!self.counted || as_many(0) && as_many(1))
                        && (!self.same || same(0) && same(1));
                    n.run = ok.then_some((leaves, Step::Open));
                    if !ok && !s.foreign {
                        n.broke = Some("Ends");
                    }
                }),
                Step::Open => put(&|n| {
                    n.run = None;
                    match self.before_open {
                        true => self.opens(n, leaves),
                        false => {
                            n.open = true;
                            n.run = Some((leaves, Step::Give(Create(0))));
                        }
                    }
                }),
            }
        }
        if let Some(c) = s.late {
            put(&|n| {
                n.late = None;
                apply(&mut n.tenants, c);
            });
        }
        // somebody makes a tenant here, with a key of the same name
        let closed = !s.open && !matches!(s.run, Some((_, Step::Open)));
        for i in (0..2).filter(|&i| closed && !s.foreign && !s.tenants[i].here) {
            put(&|n| {
                n.foreign = true;
                n.tenants[i] = Tenant {
                    here: true,
                    live: Key::Other,
                    ..Tenant::default()
                };
            });
            put(&|n| (n.foreign, n.tenants[i].here) = (true, true));
        }
        // the operator goes on with the open cell
        if s.open && s.run.is_none() && s.tenants[0].held {
            put(&|n| (n.tenants[0].held, n.tenants[0].lifted) = (false, true));
        }
        if s.open && s.run.is_none() && s.tenants[0].here {
            if s.tenants[0].live == Key::Live {
                put(&|n| (n.tenants[0].live, n.revoked) = (Key::Revoked, true));
            }
            put(&|n| (n.tenants[0].class, n.classed) = (2, true));
            put(&|n| {
                n.tenants[0] = Tenant {
                    deleted: true,
                    ..Tenant::default()
                };
                n.deleted = true;
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(why) = s.broke {
            return Err(why);
        }
        if s.open && s.run.is_none() && s.runs > 0 && !s.deleted && !s.tenants[0].here {
            return Err("Has");
        }
        let t = &s.tenants[0];
        let undone = s.revoked && t.live != Key::Revoked || s.classed && t.class != 2;
        if s.deleted && t.here || !s.deleted && undone || t.lifted && t.held {
            return Err("Stays");
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_give/", $name),
            spec: "CellGive",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_give", None, ALL;
        "MC_give_after_it_opened", Some("Has"), Give { before_open: false, ..ALL };
        "MC_give_unwiped", Some("Ends"), Give { wipes: false, ..ALL };
        "MC_give_refused_again", Some("Ends"), Give { takes_there: false, ..ALL };
        "MC_give_any_tenant", Some("Has"), Give { same: false, ..ALL };
        "MC_give_uncounted", Some("Out"), Give { counted: false, ..ALL };
        "MC_give_class_alone", Some("Stays"), Give { class_with_create: false, ..ALL };
        "MC_give_not_suspended", Some("Has"), Give { holds: false, ..ALL };
    }
}

#[cfg(test)]
mod model {
    use super::*;

    /// Why: a command said again is answered as the cell answers it, or a run again is not one.
    #[test]
    fn a_key_is_revoked_once_and_issued_again_only_while_live() {
        let mut t = <[Tenant; 2]>::default();
        assert!(apply(&mut t, Create(0)));
        assert!(apply(&mut t, Gone));
        assert!(!apply(&mut t, Gone));
        assert!(apply(&mut t, Live));
        assert!(apply(&mut t, Live));
    }
}
