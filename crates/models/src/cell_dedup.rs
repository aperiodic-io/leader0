//! Which events a leader leaves out of an append because their dedup key was there before
//! (`Core::give`, `dedup::Keys` in crates/cell). It decides as it logs the batch, by the keys of what
//! it has *applied*; the log then carries the batch without them, so every node stores the same.
//!
//! One node, seen from its own log: it leads, another leads instead and writes over what was not
//! committed, and it leads again. It keeps the keys of all it applies, whoever leads. A key may go
//! from the index at any time (its window ends, a restart, a cap): the event is then stored twice,
//! which a consumer of the SDK sees through, so that is no step here.
//!
//! `NoLoss`: an event left out has a copy that readers see where the batch without it stands.
//!   - `applied_only`: the index has the keys of what was applied. (Off: of what was logged, which the
//!     next leader may write over.)
//!   - `shown_only`: and only of batches that readers see: one past a gap may never be read.
//!   - `forgets`: a delete takes the stream's keys.
//!   - `delete_first`: while the log has a delete that is not applied, nothing is left out.
//!   - `own_term`: nor does a new leader, till it has applied what the log had as it came to lead.

use crate::checker::{Case, CheckResult, Model, check_safety};

const LONG: usize = 6;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
enum Op {
    #[default]
    None,
    /// A batch of one event: its key, whether that is left out, and whether it is past a gap.
    Put { key: u8, out: bool, held: bool },
    /// What was past a gap is seen from here on.
    Fill,
    /// All that takes a copy: a delete, a move's step, a drop by retention, the archive's `Stored`.
    Delete,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    log: [Op; LONG],
    len: u8,
    commit: u8,
    applied: u8,
    leads: bool,
    /// How often it came to lead.
    terms: u8,
    /// Nothing is left out before the entry here is applied (`dedup::Keys::quiet`).
    quiet: u8,
    /// The keys it has, a bit each.
    keys: u8,
}

struct Dedup {
    log: u8,
    terms: u8,
    applied_only: bool,
    shown_only: bool,
    forgets: bool,
    delete_first: bool,
    own_term: bool,
}

const DEDUP: Dedup = Dedup {
    log: 5,
    terms: 2,
    applied_only: true,
    shown_only: true,
    forgets: true,
    delete_first: true,
    own_term: true,
};

/// The keys that readers see after `log`, a bit each.
fn shown(log: &[Op]) -> u8 {
    let (mut seen, mut held) = (0, 0);
    for op in log {
        match *op {
            Op::Put { out: true, .. } | Op::None => {}
            Op::Put { key, held: h, .. } => *(if h { &mut held } else { &mut seen }) |= 1 << key,
            Op::Fill => seen |= std::mem::take(&mut held),
            Op::Delete => (seen, held) = (0, 0),
        }
    }
    seen
}

impl State {
    fn put(&self, op: Op) -> State {
        let mut ns = *self;
        ns.log[self.len as usize] = op;
        ns.len += 1;
        ns
    }
}

impl Model for Dedup {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            leads: true,
            terms: 1,
            ..State::default()
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.len < self.log {
            // Append(key): by this node (`Core::give`), or by who leads meanwhile, which leaves out
            // nothing here (that it may is this same model, of that node)
            for key in 0..2 {
                for held in [false, true] {
                    let known = s.keys >> key & 1 == 1 && s.applied >= s.quiet;
                    let out_ = s.leads && known;
                    let mut ns = s.put(Op::Put {
                        key,
                        out: out_,
                        held,
                    });
                    if !self.applied_only && s.leads {
                        ns.keys |= 1 << key;
                    }
                    out.push(ns);
                }
            }
            out.push(s.put(Op::Fill));
            // Delete
            let mut ns = s.put(Op::Delete);
            if s.leads && self.delete_first {
                ns.quiet = ns.len;
            }
            out.push(ns);
        }
        // Commit
        if s.commit < s.len {
            let mut ns = *s;
            ns.commit += 1;
            out.push(ns);
        }
        // Apply (`Core::apply`)
        if s.applied < s.commit {
            let mut ns = *s;
            ns.applied += 1;
            let (was, op) = (
                shown(&s.log[..s.applied as usize]),
                s.log[s.applied as usize],
            );
            let new = shown(&s.log[..ns.applied as usize]) & !was;
            match op {
                Op::Delete if self.forgets => ns.keys = 0,
                Op::Put { key, out, .. } if !self.shown_only && !out => ns.keys |= 1 << key,
                _ => ns.keys |= new,
            }
            out.push(ns);
        }
        // Lose: another leads, whose log has less of this one's than was not committed
        if s.leads {
            for len in s.commit..=s.len {
                let mut ns = *s;
                ns.log[len as usize..].fill(Op::None);
                (ns.leads, ns.len, ns.quiet) = (false, len, 0);
                out.push(ns);
            }
        }
        // Lead (`Core::give`, `dedup::Keys::leads`)
        if !s.leads && s.terms < self.terms {
            let mut ns = *s;
            (ns.leads, ns.terms) = (true, s.terms + 1);
            ns.quiet = if self.own_term { s.len } else { 0 };
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let lost = |(at, op): (usize, &Op)| match *op {
            Op::Put { key, out: true, .. } => shown(&s.log[..at]) >> key & 1 == 0,
            _ => false,
        };
        match s.log.iter().enumerate().any(lost) {
            true => Err("NoLoss"),
            false => Ok(()),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_dedup/", $name),
            spec: "CellDedup",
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
        "MC_dedup", None, false, DEDUP;
        "Nightly_dedup", None, true, Dedup { log: 6, terms: 3, ..DEDUP };
        "MC_dedup_logged", Some("NoLoss"), false, Dedup { applied_only: false, ..DEDUP };
        "MC_dedup_held", Some("NoLoss"), false, Dedup { shown_only: false, ..DEDUP };
        "MC_dedup_kept", Some("NoLoss"), false, Dedup { forgets: false, ..DEDUP };
        "MC_dedup_delete_late", Some("NoLoss"), false, Dedup { delete_first: false, ..DEDUP };
        "MC_dedup_early", Some("NoLoss"), false, Dedup { own_term: false, ..DEDUP };
    }
}
