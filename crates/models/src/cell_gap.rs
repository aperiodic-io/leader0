//! A producer that runs across a cell's being made again from an older disk (`leader0-node form`):
//! what it was told is stored went with the other disks, so it never sends it again, and what it
//! sends next lies past a gap that nothing fills. The code is `Table::plain` in crates/cell, by
//! what `core::form_alone` puts in the log (`Kind::Again`).
//!
//! A producer's epoch is its clock when it began (every SDK's): one from before the command may lack
//! something here, one from after it lacks nothing.
//!
//! `AckIsRead`: whatever is acknowledged since the command is read some day: all that is missing
//! below it is the producer's still to send. `HoldsNew`: a producer that began since is refused
//! nothing for its batches' coming out of order.
//!   - `refuses`: a batch past a gap is refused if its epoch may be from before the command. The
//!     producer is told, and goes on in a new epoch from 0 (off: it is held, and acknowledged).
//!   - `held_too`: so is one that the disk already holds past the gap, sent again (off: it is a
//!     duplicate, and acknowledged).
//!   - `for_good`: that holds also after the log took a batch in turn since (off: the oldest was
//!     still to be sent, and the ones after it were acknowledged and went).
//!   - `by_epoch`: and for those epochs alone.
//!   - `travels`: a cell that the stream is moved to, or restored in, knows it too (`mv::Page::again`; off: the
//!     target takes the stream for one that nothing is missing of).

use crate::checker::{Case, CheckResult, Model, check_safety};

const EPOCHS: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    /// The producer's epoch, how many batches of it were sent, and those with no answer, by bit.
    epoch: u8,
    sent: u8,
    waits: u8,
    /// What the cell has of each epoch, by bit, and a copy of it: a disk that fell behind, or a backup.
    has: [u8; EPOCHS],
    copy: [u8; EPOCHS],
    /// The command was given. What was acknowledged since, and the epochs that took one in turn since.
    again: bool,
    acked: [u8; EPOCHS],
    turn: u8,
    /// It is in another cell since, which does not know of the command.
    forgot: bool,
    broke: bool,
}

struct Gap {
    batches: u8,
    window: u32,
    refuses: bool,
    held_too: bool,
    for_good: bool,
    by_epoch: bool,
    travels: bool,
}

const GAP: Gap = Gap {
    batches: 5,
    window: 3,
    refuses: true,
    held_too: true,
    for_good: true,
    by_epoch: true,
    travels: true,
};

impl Model for Gap {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let e = s.epoch as usize;
        // Send: the window has room
        if s.sent < self.batches && s.waits.count_ones() < self.window {
            let mut ns = *s;
            ns.waits |= 1 << s.sent;
            ns.sent += 1;
            out.push(ns);
        }
        // Copy, and Form: the cell is what the copy has
        if !s.again {
            out.push(State { copy: s.has, ..*s });
            out.push(State {
                has: s.copy,
                again: true,
                ..*s
            });
        }
        // Move: with all that the cell has
        if s.again && !self.travels {
            out.push(State { forgot: true, ..*s });
        }
        // Take(b): the batches in flight come in any order, and again if the answer was lost
        for b in (0..s.sent).filter(|b| s.waits >> b & 1 == 1) {
            let mut ns = *s;
            let below = (1u8 << b) - 1;
            let (gap, had) = (s.has[e] & below != below, s.has[e] >> b & 1 == 1);
            let old = e == 0 || !self.by_epoch;
            let turned = s.turn >> e & 1 == 1 && !self.for_good;
            let had = had && !self.held_too;
            if gap && !had && s.again && !s.forgot && self.refuses && old && !turned {
                // (it tells its caller so, and goes on past the epoch: `Producer.finish`)
                ns.broke = e > 0;
                if e + 1 < EPOCHS {
                    (ns.epoch, ns.sent, ns.waits) = (s.epoch + 1, 0, 0);
                    out.push(ns);
                }
                continue;
            }
            ns.has[e] |= 1 << b;
            if s.again {
                ns.acked[e] |= 1 << b;
                ns.turn |= (!gap as u8) << e;
            }
            out.push(ns); // (stored, and its answer lost)
            ns.waits &= !(1 << b);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.broke {
            return Err("HoldsNew");
        }
        for e in 0..EPOCHS {
            let comes = match e == s.epoch as usize {
                true => s.waits,
                false => 0,
            };
            let top = 8 - s.acked[e].leading_zeros();
            let below = ((1u16 << top) - 1) as u8;
            if below & !(s.has[e] | comes) != 0 {
                return Err("AckIsRead");
            }
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_gap/", $name),
            spec: "CellGap",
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
        "MC_gap", None, false, GAP;
        "Nightly_gap", None, true, Gap { batches: 7, window: 4, ..GAP };
        "MC_gap_held", Some("AckIsRead"), false, Gap { refuses: false, ..GAP };
        "MC_gap_held_before", Some("AckIsRead"), false, Gap { held_too: false, ..GAP };
        "MC_gap_till_in_turn", Some("AckIsRead"), false, Gap { for_good: false, ..GAP };
        "MC_gap_every_epoch", Some("HoldsNew"), false, Gap { by_epoch: false, ..GAP };
        "MC_gap_moved", Some("AckIsRead"), false, Gap { travels: false, ..GAP };
    }
}
