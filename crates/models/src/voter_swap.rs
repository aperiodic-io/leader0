//! `VoterSwap`: a voter of the control plane replaced with no operator, by the leader
//! (`crates/cluster/src/consensus.rs`: `Consensus::replace_voter`, `voter_to_replace`;
//! docs/ARCHITECTURE.md, "The control plane's voters"). Which change the leader makes, and when;
//! that a change of one voter is safe whoever asks for it, and at whatever moment a leader is
//! lost, is `Voters` (voters.rs), so here a change is one step on the committed set, made only
//! while a majority of the set as it is now is up.
//!
//! A voter is gone once it is down (unheard from for the grace) or the list leaves it out. The
//! leader promotes a learner and then demotes the voter gone, two changes, and may be deposed
//! between them, which forgets the second.
//!
//! One rule a switch each, and a config that turns it off and must fail (spec/README.md):
//! - `up_only`: only a learner that answers is promoted. Off, a dead one makes the set one
//!   that no majority is up of (`Available`).
//! - `promote_first`: the learner is promoted before the voter gone is demoted. Off, fewer
//!   voters than the set had, and a leader deposed then leaves them so (`Least`).
//! - `finish`: of an even set, a swap whose leader was deposed half way, the voter gone is
//!   demoted and no other learner promoted. Off, each leader deposed adds a voter (`Fixed`).
//! - `listed`: a voter that the list leaves out is replaced though it is up. Off, it stays a
//!   voter until it is stopped (`Heals`).
//!
//! Invariants: no change takes a set a majority of which is up to one it is not of
//! (`Available`); never fewer voters than at the start (`Least`), nor more than one over
//! (`Fixed`). Liveness (`Heals`): once faults stop, no voter is gone while a learner that is up
//! could take its place.
//!
//! Bounds: five nodes with three voters, or seven with five; two crashes, one return, one node
//! dropped from the list, two leaders deposed. A crash that leaves no majority up is not taken:
//! nothing the leader does heals that, and it is what the set is for.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// Sets of nodes, a bit each.
    voters: u8,
    up: u8,
    listed: u8,
    /// The leader, if there is one.
    leader: Option<u8>,
    /// The second change the leader has still to make: the voter set after it.
    then: Option<(u8, u8)>,
    crashes: u8,
    returns: u8,
    drops: u8,
    deposed: u8,
}

#[derive(Clone, Copy)]
struct Swap {
    nodes: u32,
    voters: u32,
    up_only: bool,
    promote_first: bool,
    finish: bool,
    listed: bool,
}

const RULES: Swap = Swap {
    nodes: 5,
    voters: 3,
    up_only: true,
    promote_first: true,
    finish: true,
    listed: true,
};
const FIVE: Swap = Swap {
    nodes: 7,
    voters: 5,
    ..RULES
};

const DECIDE: u64 = 1;
const SECOND: u64 = 1 << 1;
const ELECT: u64 = 1 << 2;

fn majority_up(voters: u8, up: u8) -> bool {
    (voters & up).count_ones() * 2 > voters.count_ones()
}

fn each(set: u8) -> impl Iterator<Item = u8> {
    (0..8).map(|n| 1 << n).filter(move |b| set & b != 0)
}

impl Swap {
    fn all(&self) -> u8 {
        ((1u16 << self.nodes) - 1) as u8
    }

    /// The voters gone, as the leader sees them.
    fn gone(&self, s: &State) -> u8 {
        s.voters & !(s.up & if self.listed { s.listed } else { self.all() })
    }

    /// The learners the leader may promote.
    fn spare(&self, s: &State) -> u8 {
        let up = if self.up_only { s.up } else { self.all() };
        self.all() & !s.voters & up & s.listed
    }

    fn steps(&self, s: &State, mut to: impl FnMut(State, u64)) {
        let live = majority_up(s.voters, s.up);
        if s.leader.is_some() && live {
            match s.then {
                // Second: the other change of the swap, once the first is committed.
                Some((add, remove)) => to(
                    State {
                        voters: (s.voters | add) & !remove,
                        then: None,
                        ..*s
                    },
                    SECOND,
                ),
                // Decide: `voter_to_replace`, and its first change.
                None => {
                    for x in each(self.gone(s)) {
                        if self.finish && s.voters.count_ones().is_multiple_of(2) {
                            to(
                                State {
                                    voters: s.voters & !x,
                                    ..*s
                                },
                                DECIDE,
                            );
                            continue;
                        }
                        for with in each(self.spare(s)) {
                            let (voters, then) = match self.promote_first {
                                true => (s.voters | with, (0, x)),
                                false => (s.voters & !x, (with, 0)),
                            };
                            to(
                                State {
                                    voters,
                                    then: Some(then),
                                    ..*s
                                },
                                DECIDE,
                            );
                        }
                    }
                }
            }
        }
        // Elect: a voter that is up leads, and knows nothing of a swap half made. One in
        // place of a leader that is up deposes it.
        let vacant = (s.leader).is_none_or(|l| s.voters & s.up & (1 << l) == 0);
        if live && (vacant || s.deposed < 2) {
            for b in each(s.voters & s.up) {
                let n = b.trailing_zeros() as u8;
                if s.leader != Some(n) {
                    let ns = State {
                        leader: Some(n),
                        then: None,
                        deposed: s.deposed + !vacant as u8,
                        ..*s
                    };
                    to(ns, if vacant { ELECT } else { 0 });
                }
            }
        }
        // Crash
        for b in each(s.up) {
            let up = s.up & !b;
            if s.crashes < 2 && majority_up(s.voters, up) {
                let lost = s.leader.is_some_and(|l| 1 << l == b);
                to(
                    State {
                        up,
                        crashes: s.crashes + 1,
                        leader: s.leader.filter(|_| !lost),
                        then: s.then.filter(|_| !lost),
                        ..*s
                    },
                    0,
                );
            }
        }
        // Return
        for b in each(self.all() & !s.up).filter(|_| s.returns < 1) {
            to(
                State {
                    up: s.up | b,
                    returns: s.returns + 1,
                    ..*s
                },
                0,
            );
        }
        // Drop: the operator's list, or a node replaced in it, leaves a node out.
        for b in each(s.listed).filter(|_| s.drops < 1) {
            to(
                State {
                    listed: s.listed & !b,
                    drops: s.drops + 1,
                    ..*s
                },
                0,
            );
        }
    }
}

impl Model for Swap {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            voters: ((1u16 << self.voters) - 1) as u8,
            up: self.all(),
            listed: self.all(),
            leader: None,
            then: None,
            crashes: 0,
            returns: 0,
            drops: 0,
            deposed: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let n = s.voters.count_ones();
        if n < self.voters {
            return Err("Least");
        }
        if n > self.voters + 1 {
            return Err("Fixed");
        }
        Ok(())
    }

    fn check_step(&self, s: &State, ns: &State) -> Result<(), &'static str> {
        let was = majority_up(s.voters, s.up);
        if s.voters != ns.voters && was && !majority_up(ns.voters, ns.up) {
            return Err("Available");
        }
        Ok(())
    }
}

impl FairModel for Swap {
    fn property_name(&self) -> &'static str {
        "Heals"
    }

    fn num_fair_actions(&self) -> usize {
        3
    }

    fn next_fair(&self, s: &State, out: &mut Vec<(State, u64)>) {
        self.steps(s, |ns, fair| out.push((ns, fair)));
    }

    fn goal(&self, s: &State) -> bool {
        // (what the rules see, whether or not a config has them on)
        let gone = s.voters & !(s.up & s.listed);
        gone == 0 || self.all() & !s.voters & s.up & s.listed == 0
    }
}

/// Both checkers: the liveness one follows no `check_step`.
fn run(m: Swap) -> CheckResult {
    let safe = check_safety(&m);
    match safe.violated {
        Some(_) => safe,
        None => check_liveness(&m),
    }
}

type Row = (&'static str, Option<&'static str>, fn() -> CheckResult);

const CASES: [Row; 6] = [
    ("voter_swap/MC_voter_swap", None, || run(RULES)),
    ("voter_swap/MC_voter_swap_five", None, || run(FIVE)),
    ("voter_swap/MC_voter_swap_down", Some("Available"), || {
        run(Swap {
            up_only: false,
            ..RULES
        })
    }),
    (
        "voter_swap/MC_voter_swap_demote_first",
        Some("Least"),
        || {
            run(Swap {
                promote_first: false,
                ..RULES
            })
        },
    ),
    ("voter_swap/MC_voter_swap_unfinished", Some("Fixed"), || {
        run(Swap {
            finish: false,
            ..RULES
        })
    }),
    ("voter_swap/MC_voter_swap_unlisted", Some("Heals"), || {
        run(Swap {
            listed: false,
            ..RULES
        })
    }),
];

pub fn cases() -> Vec<Case> {
    (CASES.iter())
        .map(|&(name, expect, run)| Case {
            name,
            spec: "VoterSwap",
            source_file: file!(),
            expect,
            nightly: false,
            run,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each config gives its outcome, over as many states as its steps make: a step or an
    /// invariant changed changes the count (the mutants of the model are killed here).
    #[test]
    fn each_config_gives_its_outcome_over_so_many_states() {
        let got: Vec<_> = (CASES.iter())
            .map(|c| {
                let r = (c.2)();
                assert_eq!(r.violated, c.1, "{}: {r:?}", c.0);
                r.distinct
            })
            .collect();
        assert_eq!(got, [16_011, 92_094, 400, 380, 2_990, 10_554]);
    }
}
