//! What a class's limits take while the cell's archive is behind (`crates/cell/src/table.rs`:
//! `Left::drop`, `Left::limited_to`, `Sees::has`; `Core::retain` says the limits). The table is made
//! by the log alone, so there is one of it here, whichever node leads.
//!
//! A limit hides all of a stream that it applies to: how much, and by what, is `CellKeep`'s. What
//! the log drops of its segments, and what is in the bucket, is `CellBucket`'s. An operator gives the
//! class a limit, takes it away, and turns the archive on and off.
//!
//! `Owed`: a batch that is not stored yet is hidden from no reader, nor so from the run that is to
//! store it, but one from before the entry that said that there is an archive, on a cell that had
//! limits by then. `Rests`: what the leader said last it does not say again: an idle cell logs nothing.
//!   - `stored_first`: what is not stored is past no limit (`Sees::has`).
//!   - `always_said`: a drop says that there is an archive though no class has a limit (off: the limit
//!     that comes next is taken for the first with an archive, and hides what is owed).
//!   - `if_limited`: what was before the archive may be hidden only if there were limits by then
//!     (`Left::drop`: `before`).
//!   - `once`: and that is settled by the first drop that says so (`was`).
//!   - `as_table`: the leader says it as the table has it (off: they differ for ever).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// Entries so far, which of them are batches, by bit, and how far they are stored.
    len: u8,
    batches: u16,
    stored: u8,
    /// Every batch before it is under a limit (`Left::limits`): `ON`, the later ones too.
    edge: u8,
    /// `Limits::taken` of the last drop, as the table has it.
    taken: Option<u8>,
    /// The config: the class has a limit, there is an archive; and changes of it so far.
    limit: bool,
    archive: bool,
    changes: u8,
    /// There was no archive at the last drop, by the config; and the entries that were under a limit then.
    none: bool,
    before: u8,
    broke: bool,
}

const ON: u8 = u8::MAX;

struct Owed {
    entries: u8,
    changes: u8,
    stored_first: bool,
    always_said: bool,
    if_limited: bool,
    once: bool,
    as_table: bool,
}

const OWED: Owed = Owed {
    entries: 7,
    changes: 5,
    stored_first: true,
    always_said: true,
    if_limited: true,
    once: true,
    as_table: true,
};

impl Owed {
    /// What the leader would say now, if that is not what the last drop said (`Core::retain`).
    fn says(&self, s: &State) -> Option<(bool, Option<u8>)> {
        let archive = s.archive && (self.always_said || s.limit);
        let of = if self.as_table { s.taken } else { None };
        let says = (s.limit, archive.then(|| of.unwrap_or(0)));
        (says != (s.edge == ON, s.taken)).then_some(says)
    }

    fn hidden(&self, s: &State, idx: u8) -> bool {
        let to = s.taken.map_or(u8::MAX, |t| t.max(s.stored));
        idx < s.edge && (idx <= to || !self.stored_first)
    }
}

impl Model for Owed {
    type State = State;

    fn init(&self) -> Vec<State> {
        let of = |(limit, archive)| State {
            limit,
            archive,
            none: !archive,
            ..State::default()
        };
        [(false, false), (false, true), (true, false), (true, true)]
            .map(of)
            .into()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.len < self.entries {
            // Write
            out.push(State {
                len: s.len + 1,
                batches: s.batches | 1 << (s.len + 1),
                ..*s
            });
            // Drop: of what it says of the limits, and no segment
            if let Some((limit, taken)) = self.says(s) {
                let idx = s.len + 1;
                let limited = s.edge > 0;
                let before = if limited || !self.if_limited {
                    idx - 1
                } else {
                    0
                };
                let was = s.taken.filter(|_| self.once);
                let mut ns = State {
                    len: idx,
                    edge: match (limit, s.edge) {
                        (true, _) => ON,
                        (false, ON) => idx,
                        (false, e) => e,
                    },
                    taken: taken.map(|_| was.unwrap_or(before)),
                    ..*s
                };
                if s.archive && s.none && limited {
                    ns.before = idx - 1;
                }
                ns.none = !s.archive;
                ns.broke = self.says(&ns).is_some();
                out.push(ns);
            }
        }
        // Stored
        if s.archive && s.stored < s.len {
            out.push(State {
                stored: s.len,
                ..*s
            });
        }
        // The operator changes the config
        if s.changes < self.changes {
            let changes = s.changes + 1;
            out.push(State {
                limit: !s.limit,
                changes,
                ..*s
            });
            out.push(State {
                archive: !s.archive,
                changes,
                ..*s
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.broke {
            return Err("Rests");
        }
        let owed = |&i: &u8| s.batches >> i & 1 == 1 && i > s.stored.max(s.before);
        let hides = (1..=s.len).filter(owed).any(|i| self.hidden(s, i));
        match !s.none && hides {
            true => Err("Owed"),
            false => Ok(()),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_owed/", $name),
            spec: "CellOwed",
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
        "MC_owed", None, false, OWED;
        "Nightly_owed", None, true, Owed { entries: 12, changes: 10, ..OWED };
        "MC_owed_hidden", Some("Owed"), false, Owed { stored_first: false, ..OWED };
        "MC_owed_unsaid", Some("Owed"), false, Owed { always_said: false, ..OWED };
        "MC_owed_no_limit_before", Some("Owed"), false, Owed { if_limited: false, ..OWED };
        "MC_owed_each_drop", Some("Owed"), false, Owed { once: false, ..OWED };
        "MC_owed_for_ever", Some("Rests"), false, Owed { as_table: false, ..OWED };
    }
}
