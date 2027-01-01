//! `CellRetire`: when the copy that a tenant's move left behind may be deleted, the target being a
//! cell that can lose every disk and be made again from its archive (`mover::retire`,
//! `mover::reopen`, `restore::restore`). `CellMove` has the move itself; here it is one step.
//!
//! What the tenant had when it last moved is never gone: the cell it left has it, or the cell it
//! went to, or that cell's archive. A tenant is served by one cell.
//!
//! The rules, each a switch:
//! - `uploaded`: the source is retired only once the target's archive has what the target has.
//! - `whole`: of a restored cell, which has no mark of the tenant, only once the restore that was
//!   run by the directory found it whole in the archive (off: an empty cell will do).
//! - `same_stay`: whole is what the archive has of this stay, not of an earlier one.
//! - `fenced`: the source is opened again only if the target says that it does not serve.
//! - `atomic`: a restored cell opens and marks what it left out in one entry.
//! - `same_archive`: a run again says that a tenant is whole only of the archive that filled the cell.

use crate::checker::{Case, CheckResult, Model, check_safety};

const MOST_DATA: u8 = 3;
const MOST_STAYS: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Cell {
    #[default]
    Nothing,
    /// Open, as of the stay the move began; 0: a restored cell's, by the mark it has for all.
    Serves {
        stay: u8,
        data: u8,
    },
    Closed {
        data: u8,
    },
    /// Restored without it.
    Fenced,
    /// Open, by a restore that left it out and was cut off before it marked so (which only one that
    /// opens first and marks after can be): no client is sent here till a restore is done.
    Opened,
    Lost,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    cell: [Cell; 2],
    /// Each cell's archive: the newest it has of the tenant open there, and of which stay.
    archive: [Option<(u8, u8)>; 2],
    home: u8,
    /// The cell it left has not been retired, and the stay that the move began.
    left: bool,
    stay: u8,
    /// The directory: a restore found it whole.
    whole: bool,
    /// What it had when it last moved.
    need: u8,
    /// Another cell serves it, though the directory has it here: a move that was not ended.
    elsewhere: bool,
}

struct CellRetire {
    uploaded: bool,
    whole: bool,
    same_stay: bool,
    fenced: bool,
    atomic: bool,
    same_archive: bool,
}

const ALL: CellRetire = CellRetire {
    uploaded: true,
    whole: true,
    same_stay: true,
    fenced: true,
    atomic: true,
    same_archive: true,
};

impl Model for CellRetire {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State::default();
        s.cell[0] = Cell::Serves { stay: 0, data: 0 };
        vec![s]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let (home, other) = (s.home as usize, 1 - s.home as usize);
        match s.cell[home] {
            Cell::Serves { stay, data } => {
                if data < MOST_DATA {
                    let mut ns = *s;
                    let data = data + 1;
                    ns.cell[home] = Cell::Serves { stay, data };
                    out.push(ns);
                }
                // upload
                let mut ns = *s;
                let had = s.archive[home];
                if had.is_none_or(|(_, d)| d <= data) {
                    ns.archive[home] = Some((stay, data));
                    out.push(ns);
                }
                // move
                if !s.left && s.stay < MOST_STAYS {
                    let mut ns = *s;
                    ns.stay += 1;
                    ns.cell[other] = Cell::Serves {
                        stay: ns.stay,
                        data,
                    };
                    ns.cell[home] = Cell::Closed { data };
                    (ns.home, ns.left, ns.whole, ns.need) = (other as u8, true, false, data);
                    out.push(ns);
                }
                // retire
                let open = stay != 0 || s.whole || !self.whole;
                // (all that the cell has applied now, its `Open` too)
                let stored = s.archive[home] == Some((stay, data)) || !self.uploaded;
                if s.left && open && stored {
                    let mut ns = *s;
                    (ns.cell[other], ns.left) = (Cell::Nothing, false);
                    out.push(ns);
                }
                // lose its disks
                let mut ns = *s;
                ns.cell[home] = Cell::Lost;
                out.push(ns);
            }
            // restore, by the directory or without
            Cell::Lost => {
                for by_directory in [true, false] {
                    // (only the directory says that a move brought it, and by which stay; and a
                    // restored cell has no mark of the tenant in what it stores)
                    let had = s.archive[home].filter(|&(stay, _)| {
                        !by_directory
                            || !s.left
                            || (stay != 0 && (stay == s.stay || !self.same_stay))
                    });
                    let mut ns = *s;
                    ns.cell[home] = match had {
                        _ if s.elsewhere => Cell::Fenced,
                        Some((_, data)) => Cell::Serves { stay: 0, data },
                        None if by_directory && s.left => Cell::Fenced,
                        None => Cell::Serves { stay: 0, data: 0 },
                    };
                    ns.whole = by_directory && s.left && had.is_some() && !s.elsewhere;
                    out.push(ns);
                    if !self.atomic && ns.cell[home] == Cell::Fenced {
                        ns.cell[home] = Cell::Opened;
                        out.push(ns);
                    }
                }
                // (it was being moved, and its target serves it)
                if !s.left && !s.elsewhere {
                    out.push(State {
                        elsewhere: true,
                        ..*s
                    });
                }
            }
            // run again, leaving out the same or not
            Cell::Opened => {
                let mut ns = *s;
                ns.cell[home] = Cell::Fenced;
                out.push(ns);
                // (leaving out less)
                ns.cell[home] = Cell::Serves { stay: 0, data: 0 };
                out.push(ns);
            }
            _ => {}
        }
        // run again by the directory, of the same archive: the cell was filled without it, and has
        // of the tenant what that archive has, by the stay the directory says
        if let Cell::Serves { stay: 0, data } = s.cell[home]
            && s.left
            && s.archive[home] == Some((s.stay, data))
        {
            out.push(State { whole: true, ..*s });
        }
        // run again by the directory, of another archive, which has the tenant whole: of a cell
        // that was filled without it
        if !self.same_archive && s.left && s.cell[home] == (Cell::Serves { stay: 0, data: 0 }) {
            out.push(State { whole: true, ..*s });
        }
        // reopen
        let serves = matches!(s.cell[home], Cell::Serves { .. });
        if let Cell::Closed { data } = s.cell[other]
            && s.left
            && (s.cell[home] == Cell::Fenced || (serves && !self.fenced))
        {
            let mut ns = *s;
            ns.cell[other] = Cell::Serves { stay: 0, data };
            // (one copy again, as before any move: what its cell loses unstored is lost)
            (ns.home, ns.left, ns.need) = (other as u8, false, 0);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let serves = |c: &&Cell| matches!(c, Cell::Serves { .. });
        if s.cell.iter().filter(serves).count() > 1
            || (s.elsewhere && matches!(s.cell[s.home as usize], Cell::Serves { .. }))
        {
            return Err("OneCell");
        }
        // (what a cell that was restored without its archive serves is none of it: the source's)
        let has = |c: &Cell| match *c {
            Cell::Serves { data, .. } | Cell::Closed { data } => data >= s.need,
            _ => false,
        };
        let kept = s.need == 0
            || s.cell.iter().any(has)
            || s.archive.iter().flatten().any(|a| a.1 >= s.need);
        if !kept {
            return Err("Kept");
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
            spec: "CellRetire",
            source_file: file!(),
            expect,
            nightly: false,
            run,
        }
    }
    macro_rules! off {
        ($name:literal, $inv:literal, $rule:ident) => {
            case(concat!("cell_retire/MC_", $name), Some($inv), || {
                check_safety(&CellRetire {
                    $rule: false,
                    ..ALL
                })
            })
        };
    }
    vec![
        case("cell_retire/MC_retire", None, || check_safety(&ALL)),
        off!("retired_before_uploaded", "Kept", uploaded),
        off!("retired_for_an_empty_cell", "Kept", whole),
        off!("an_earlier_stay_for_whole", "Kept", same_stay),
        off!("reopened_while_served", "OneCell", fenced),
        off!("opened_before_marked", "OneCell", atomic),
        off!("whole_of_another_archive", "Kept", same_archive),
    ]
}
