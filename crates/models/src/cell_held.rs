//! A tenant's suspension through its move between two cells (docs/proposals/cell.md). A move is
//! `CellMove`'s; here is only what an operator suspends and lifts (`Command::Suspend`), in either cell
//! at any time, and what the mover takes of it to the target (`carry` in crates/cell/src/mover.rs).
//!
//! A cell holds a tenant by its own prefix (`own`, with the run's token, kept when lifted) and by a
//! shorter one that covers others too (`broad`). The tenant moves and moves back; a run that dies
//! starts from the top, and may be given up.
//!
//! `Held`: the cell that serves the tenant holds it as the last suspend or resume that any cell took
//! said, and no move lets go of one by a shorter prefix.
//!
//! - `fenced`: a cell takes none while the tenant is fenced in it (off: taken after the mover read).
//! - `imports`: none while the tenant is copied to it (off: said to be suspended, and writing in the source).
//! - `gone`: none once the tenant left it (off: said to be suspended, and writing where it went).
//! - `carries`: the mover sets it in the target before the target opens.
//! - `lifted`: what was lifted is carried too (off: a move back finds the old cell suspending).
//! - `after_fence`: the mover reads it after the fence (off: one taken in between is lost).
//! - `broader`: no tenant moves while a shorter prefix holds it (off: it opens free in the target).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Phase {
    #[default]
    Never,
    Serves,
    Import,
    Fenced,
    Gone,
}
use Phase::*;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Cell {
    phase: Phase,
    /// The token of the run that last said, and the level it left.
    own: Option<(u8, u8)>,
    broad: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    cells: [Cell; 2],
    /// The mover's: the target, what its phase was, and what it read to take there (`Some(None)`:
    /// read, and there is nothing to take), and whether the target has it.
    run: Option<(usize, Phase)>,
    read: Option<Option<(u8, u8)>>,
    set: bool,
    runs: u8,
    said: u8,
    asked: u8,
    broke: bool,
}

struct Held {
    fenced: bool,
    imports: bool,
    gone: bool,
    carries: bool,
    lifted: bool,
    after_fence: bool,
    broader: bool,
}

const ALL: Held = Held {
    fenced: true,
    imports: true,
    gone: true,
    carries: true,
    lifted: true,
    after_fence: true,
    broader: true,
};

const SAYS: u8 = 3;
const RUNS: u8 = 4;

impl Held {
    fn takes(&self, p: Phase) -> bool {
        match p {
            Never => false,
            Serves => true,
            Fenced => !self.fenced,
            Import => !self.imports,
            Gone => !self.gone,
        }
    }
}

impl Model for Held {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State::default();
        s.cells[0].phase = Serves;
        vec![s]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.broke {
            return;
        }
        let mut put = |f: &dyn Fn(&mut State)| {
            let mut ns = *s;
            f(&mut ns);
            out.push(ns);
        };
        // an operator suspends or resumes, of either cell
        for i in (0..2).filter(|_| s.said < SAYS) {
            let c = s.cells[i];
            if self.takes(c.phase) {
                for level in 0..3 {
                    put(&|n| {
                        n.said += 1;
                        n.cells[i].own = Some((n.said, level));
                        n.asked = level;
                    });
                }
            }
            // (a shorter prefix: a cell takes it unless the tenant is on its way there or from there,
            // as it takes its own; after the tenant left, it is the others')
            if matches!(c.phase, Serves | Gone) {
                put(&|n| n.cells[i].broad = !c.broad);
            }
        }
        let serving = (0..2).find(|&i| s.cells[i].phase == Serves);
        if let Some(src) = serving.filter(|_| s.run.is_none() && s.runs < RUNS) {
            let dst = 1 - src;
            put(&|n| {
                n.run = Some((dst, s.cells[dst].phase));
                n.cells[dst].phase = Import;
                (n.runs, n.read, n.set) = (s.runs + 1, None, false);
            });
        }
        let Some((dst, was)) = s.run else { return };
        let src = 1 - dst;
        let fenced = s.cells[src].phase == Fenced;
        // (it is given up: the source serves, and the copy goes)
        put(&|n| {
            n.run = None;
            n.cells[src].phase = Serves;
            n.cells[dst].phase = was;
        });
        if !fenced {
            put(&|n| n.cells[src].phase = Fenced);
        }
        if s.read.is_none() && (fenced || !self.after_fence) {
            put(&|n| {
                let own = s.cells[src].own;
                n.read = Some(own.filter(|o| self.carries && (self.lifted || o.1 > 0)));
            });
        }
        if let Some(read) = s.read.filter(|_| !s.set) {
            put(&|n| {
                // (`Tenants::carry`: the source's word, whatever the target had)
                if read.is_some() {
                    n.cells[dst].own = read;
                }
                n.set = true;
            });
        }
        if fenced && s.set && !(self.broader && s.cells[src].broad) {
            put(&|n| {
                n.run = None;
                n.cells[src].phase = Gone;
                n.cells[dst].phase = Serves;
                n.broke = s.cells[src].broad && !s.cells[dst].broad;
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let held = |c: &Cell| c.phase != Serves || c.own.map_or(0, |o| o.1) == s.asked;
        match !s.broke && s.cells.iter().all(held) {
            true => Ok(()),
            false => Err("Held"),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_held/", $name),
            spec: "CellHeld",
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
        "MC_held", None, ALL;
        "MC_held_said_while_fenced", Some("Held"), Held { fenced: false, ..ALL };
        "MC_held_said_while_copied", Some("Held"), Held { imports: false, ..ALL };
        "MC_held_said_after_it_left", Some("Held"), Held { gone: false, ..ALL };
        "MC_held_not_carried", Some("Held"), Held { carries: false, ..ALL };
        "MC_held_lifts_not_carried", Some("Held"), Held { lifted: false, ..ALL };
        "MC_held_read_before_the_fence", Some("Held"), Held { after_fence: false, ..ALL };
        "MC_held_moved_under_a_shorter_prefix", Some("Held"), Held { broader: false, ..ALL };
    }
}

#[cfg(test)]
mod model {
    use super::*;

    /// Why: a cell that never had the tenant says nothing of it, or `Held` is asked of a suspension
    /// that was not of this tenant.
    #[test]
    fn a_cell_takes_a_suspension_of_a_tenant_it_serves_only() {
        let all = [Never, Serves, Import, Fenced, Gone];
        assert_eq!(
            all.map(|p| ALL.takes(p)),
            [false, true, false, false, false]
        );
    }
}
