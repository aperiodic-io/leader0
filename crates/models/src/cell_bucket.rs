//! A cell's archive (`crates/cell/src/bucket.rs`): the leader puts in a bucket a run of its log,
//! from the first entry that is not stored to where its newest snapshot is, an op of the log says how
//! far that has come, retention takes from the disks only what that op covers, and a cell that lost
//! all its disks is made again from the bucket.
//!
//! An entry here is a client's batch, or a delete of all before it. A run is there whole or not at
//! all (its state names its packs, and is put last), and may be lost though that was not seen. Two
//! may be putting at once: the leader, and one that led and does not know that it no longer does.
//! That one knows less of what is stored, so its runs begin further back and may reach other entries,
//! and it may read what retention has since taken.
//!
//! What a restore gives: the runs, as far as they leave no entry out from the first, and the deletes
//! that the newest state among them names.
//!
//! One that dies as it puts a run's state may leave it torn, and that is told from no object damaged later.
//!
//! `Kept`: what retention took from the disks, a restore gives. `Stored`: so is what the log says
//! is in the bucket (what `/metrics` says). `Gone`: a restore gives no batch that was deleted as far
//! as it goes. `Lost`: and every other batch of that.
//!   - `stored_first`: retention drops no entry past what the log says is stored.
//!   - `confirm`: the engine logs a run as stored only once its objects read back.
//!   - `in_turn`: and only one that begins no later than the entry after what is stored.
//!   - `tombs`: a restore leaves out what the newest state it takes says is deleted.
//!   - `own_name`: each run's objects have names of their own, so none is written over.
//!   - `by_union`: a torn state stops no restore if other runs have its entries between them, for no two
//!     nodes end their segments alike (off: one run that has them all. `Restores`: what the log says is
//!     stored is given, whatever was torn).
//!   - `all_runs`: a restore takes the batches of every run, not of one that covers the entries.

use crate::checker::{Case, CheckResult, Model, check_safety};

const LOG: usize = 4;

/// The entries from `first` to `last`, and a bit for each batch of them that was read.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Run {
    first: u8,
    last: u8,
    batches: u8,
}

/// What one that stores a run has done: it read it, put it, read it back.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Put {
    run: Run,
    step: u8,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// A bit for each entry that is a delete.
    deletes: u8,
    len: u8,
    stored: u8,
    dropped: u8,
    leader: u8,
    turns: u8,
    lost: u8,
    puts: [Option<Put>; 2],
    /// The entries of a run whose state is torn.
    torn: Option<(u8, u8)>,
    /// What the bucket has, in order.
    runs: Vec<Run>,
}

struct Bucket {
    entries: u8,
    turns: u8,
    lost: u8,
    /// Whether a state may be torn.
    tears: bool,
    /// How many runs are put at the most.
    runs: usize,
    stored_first: bool,
    confirm: bool,
    in_turn: bool,
    tombs: bool,
    own_name: bool,
    all_runs: bool,
    by_union: bool,
}

const BUCKET: Bucket = Bucket {
    entries: 3,
    turns: 2,
    lost: 1,
    tears: false,
    runs: 3,
    stored_first: true,
    confirm: true,
    in_turn: true,
    tombs: true,
    own_name: true,
    all_runs: true,
    by_union: true,
};

fn bit(n: u8) -> u8 {
    1 << (n - 1)
}

impl State {
    /// Whether a batch at `n` is there as far as entry `to`.
    fn live(&self, n: u8, to: u8) -> bool {
        self.deletes & bit(n) == 0 && (n..to).all(|i| self.deletes & (1 << i) == 0)
    }

    /// How far a restore goes, and the batches it gives (a bit each).
    fn restore(&self, m: &Bucket) -> (u8, u8) {
        let (mut to, mut got) = (0, 0);
        // (the runs are in the order of their first entries)
        let mut best: Option<Run> = None;
        let mut rest = self.runs.iter().peekable();
        loop {
            while let Some(r) = rest.next_if(|r| r.first <= to + 1) {
                if m.all_runs {
                    got |= r.batches;
                }
                if r.last > to && best.is_none_or(|b| r.last > b.last) {
                    best = Some(*r);
                }
            }
            let Some(b) = best.take() else { break };
            to = b.last;
            got |= b.batches;
        }
        got &= (1u16 << to) as u8 - 1;
        if m.tombs {
            for d in (1..=to).filter(|&d| self.deletes & bit(d) != 0) {
                got &= !(bit(d) - 1);
            }
        }
        (to, got)
    }
}

impl Model for Bucket {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let mut step = |f: &dyn Fn(&mut State)| {
            let mut n = s.clone();
            f(&mut n);
            out.push(n);
        };
        // Write, Delete
        if s.len < self.entries {
            step(&|n| n.len += 1);
            step(&|n| {
                n.len += 1;
                n.deletes |= bit(n.len);
            });
        }
        // Lead
        if s.turns < self.turns {
            step(&|n| {
                n.turns += 1;
                n.leader ^= 1;
            });
        }
        // Drop
        let most = if self.stored_first { s.stored } else { s.len };
        if s.dropped < most {
            step(&|n| n.dropped += 1);
        }
        for i in 0..2 {
            let leads = s.leader as usize == i;
            // Begin: it reads a run, as its table and its disk are now
            let Some(p) = s.puts[i] else {
                if s.runs.len() >= self.runs {
                    continue;
                }
                // (who leads knows what is stored; who does not, maybe less)
                let knows = if leads { s.stored } else { 0 };
                for first in knows + 1..=s.len {
                    if self.in_turn && first > s.stored + 1 {
                        break;
                    }
                    for last in first..=s.len {
                        let batches = (first..=last)
                            .filter(|&n| s.live(n, s.len) && n > s.dropped)
                            .fold(0, |a, n| a | bit(n));
                        let run = Run {
                            first,
                            last,
                            batches,
                        };
                        step(&|n| n.puts[i] = Some(Put { run, step: 1 }));
                    }
                }
                continue;
            };
            let same = |r: &Run| (r.first, r.last) == (p.run.first, p.run.last);
            // Crash, or it gives up
            step(&|n| n.puts[i] = None);
            let next = |n: &mut State| {
                n.puts[i] = Some(Put {
                    step: p.step + 1,
                    ..p
                })
            };
            match p.step {
                // Put: there, or lost and not seen to be
                1 => {
                    if s.lost < self.lost {
                        step(&|n| {
                            n.lost += 1;
                            next(n);
                        });
                    }
                    if self.tears && s.torn.is_none() {
                        step(&|n| {
                            n.torn = Some((p.run.first, p.run.last));
                            n.puts[i] = None;
                        });
                    }
                    step(&|n| {
                        if !self.own_name {
                            n.runs.retain(|r| !same(r));
                        }
                        if let Err(at) = n.runs.binary_search(&p.run) {
                            n.runs.insert(at, p.run);
                        }
                        next(n);
                    });
                }
                // Confirm
                2 => {
                    let back = if self.own_name {
                        s.runs.contains(&p.run)
                    } else {
                        s.runs.iter().any(same)
                    };
                    if back || !self.confirm {
                        step(&next);
                    }
                }
                // Stored: the log takes it from who leads
                _ => {
                    if leads {
                        step(&|n| {
                            if !self.in_turn || p.run.first <= n.stored + 1 {
                                n.stored = n.stored.max(p.run.last);
                            }
                            n.puts[i] = None;
                        });
                    }
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let (to, got) = s.restore(self);
        if to < s.dropped {
            return Err("Kept");
        }
        if to < s.stored {
            return Err("Stored");
        }
        if let Some((first, last)) = s.torn {
            let one = (s.runs.iter()).any(|r| r.first <= first && r.last >= last);
            let refused = if self.by_union { to < last } else { !one };
            if refused && s.stored >= last {
                return Err("Restores");
            }
        }
        for n in 1..=to {
            let has = got & bit(n) != 0;
            if has && !s.live(n, to) {
                return Err("Gone");
            }
            if !has && s.live(n, s.len) {
                return Err("Lost");
            }
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_bucket/", $name),
            spec: "CellBucket",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    const _: () = assert!(LOG <= 8);
    cases! {
        "MC_bucket", None, false, BUCKET;
        "Nightly_bucket", None, true, Bucket { entries: LOG as u8, ..BUCKET };
        "MC_bucket_drops_first", Some("Kept"), false, Bucket { stored_first: false, ..BUCKET };
        "MC_bucket_unread", Some("Stored"), false, Bucket { confirm: false, ..BUCKET };
        "MC_bucket_skips", Some("Stored"), false, Bucket { in_turn: false, ..BUCKET };
        "MC_bucket_no_tombs", Some("Gone"), false, Bucket { tombs: false, ..BUCKET };
        "MC_bucket_overwrites", Some("Lost"), false, Bucket { own_name: false, ..BUCKET };
        "MC_bucket_one_run", Some("Lost"), false, Bucket { all_runs: false, ..BUCKET };
        "MC_bucket_torn", None, false, Bucket { tears: true, lost: 0, turns: 1, ..BUCKET };
        "MC_bucket_torn_one_run", Some("Restores"), false, Bucket { tears: true, lost: 0, turns: 1, by_union: false, ..BUCKET };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A rule that no case needs, or a step that a change drops, shows here without the runner:
    /// what each case finds, and how many states it goes through to.
    #[test]
    fn each_case_finds_what_it_is_for_over_the_states_it_has() {
        let got: Vec<_> = cases()
            .iter()
            .filter(|c| !c.nightly)
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let want = [
            ("cell_bucket/MC_bucket", None, 2_634_956),
            ("cell_bucket/MC_bucket_drops_first", Some("Kept"), 37),
            ("cell_bucket/MC_bucket_unread", Some("Stored"), 1511),
            ("cell_bucket/MC_bucket_skips", Some("Stored"), 6216),
            ("cell_bucket/MC_bucket_no_tombs", Some("Gone"), 3171),
            ("cell_bucket/MC_bucket_overwrites", Some("Lost"), 12_089),
            ("cell_bucket/MC_bucket_one_run", Some("Lost"), 11_942),
            ("cell_bucket/MC_bucket_torn", None, 3_475_460),
            (
                "cell_bucket/MC_bucket_torn_one_run",
                Some("Restores"),
                120_438,
            ),
        ];
        assert_eq!(got, want);
    }
}
