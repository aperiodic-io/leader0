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
//!   voters than the set had, and a leader deposed then leaves them so (`Floor`).
//! - `finish`: of an even set, a swap whose leader was deposed half way, the voter gone is
//!   demoted and no other learner promoted. Off, each leader deposed adds a voter (`Fixed`).
//! - `listed`: a voter that the list leaves out is replaced though it is up. Off, it stays a
//!   voter until it is stopped (`Heals`).
//! - `rejoin_first`: of the nodes gone, one that was rejoining (its directory lost, and dead
//!   before it held the log again) goes before a voter. Off, of three voters and one that
//!   rejoins, a voter gone is chosen for ever, whose demotion alone is refused (`Heals`).
//!
//! `on` is the setting (`replace_voters_after_ms`), a node each. Off on every node, the set is the
//! one the operator left (`Untouched`), and nothing heals it (`MC_voter_swap_off`). On at some
//! only, as while it is turned on or off node by node, a leader that has it off leaves a
//! swap half made: the invariants hold (`MC_voter_swap_mixed`), and only a leader that has it on heals.
//!
//! Invariants: no change takes a set a majority of which is up to one it is not of
//! (`Available`), nor leaves fewer than three voters that hold the log (`Floor`); never fewer
//! voters than at the start, those that rejoin counted (`Least`), nor more than one over
//! (`Fixed`). Liveness (`Heals`): once faults stop, no voter is gone while a learner that is up
//! could take its place.
//!
//! Bounds: five nodes with three voters, or seven with five; two crashes, one return, one node
//! dropped from the list, two leaders deposed, one directory lost. A crash that leaves no majority up is not taken:
//! nothing the leader does heals that, and it is what the set is for. Nor is one, between the two
//! changes of a swap (milliseconds), that leaves none of the set after it.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// Sets of nodes, a bit each.
    voters: u8,
    /// Voters whose directory was lost: learners until they hold the log again.
    rejoins: u8,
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
    wipes: u8,
}

#[derive(Clone, Copy)]
struct Swap {
    nodes: u32,
    voters: u32,
    up_only: bool,
    promote_first: bool,
    finish: bool,
    listed: bool,
    rejoin_first: bool,
    /// The nodes whose config has the replacement on: a leader that is not one of them makes none.
    on: u8,
}

const RULES: Swap = Swap {
    nodes: 5,
    voters: 3,
    up_only: true,
    promote_first: true,
    finish: true,
    listed: true,
    rejoin_first: true,
    on: 0xff,
};
const FIVE: Swap = Swap {
    nodes: 7,
    voters: 5,
    ..RULES
};

const DECIDE: u64 = 1;
const SECOND: u64 = 1 << 1;
const ELECT: u64 = 1 << 2;
const REJOIN: u64 = 1 << 3;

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
        (s.voters | s.rejoins) & !(s.up & if self.listed { s.listed } else { self.all() })
    }

    /// Those of them it may choose now: one down before one only left out, which counts towards
    /// the majority there is.
    fn first(&self, s: &State) -> u8 {
        let gone = self.gone(s);
        let down = gone & !s.up;
        match (self.rejoin_first, down & s.rejoins) {
            (true, dead) if dead != 0 => dead,
            (true, _) if down != 0 => down,
            (true, _) => gone,
            (false, _) => gone & gone.wrapping_neg(), // (the lowest id)
        }
    }

    /// The learners the leader may promote.
    fn spare(&self, s: &State) -> u8 {
        let up = if self.up_only { s.up } else { self.all() };
        self.all() & !s.voters & !s.rejoins & up & s.listed
    }

    fn steps(&self, s: &State, mut to: impl FnMut(State, u64)) {
        let live = majority_up(s.voters, s.up);
        let decides = s.leader.is_some_and(|l| self.on & (1 << l) != 0);
        if decides && live {
            match s.then {
                // Second: the other change of the swap, once the first is committed.
                Some((add, remove)) => to(
                    State {
                        voters: (s.voters | add) & !remove,
                        rejoins: s.rejoins & !remove,
                        then: None,
                        ..*s
                    },
                    SECOND,
                ),
                // Decide: `voter_to_replace`, and its first change.
                None => {
                    let all = (s.voters | s.rejoins).count_ones();
                    for x in each(self.first(s)) {
                        // (else it waits: the one that rejoins is a voter soon, or gone. The
                        // rule `promote_first` off, `Least` says it)
                        let even = self.finish && all.is_multiple_of(2);
                        let left = s.voters.count_ones() + !even as u32 - 1;
                        if self.promote_first && s.voters & x != 0 && left < 3 {
                            continue;
                        }
                        if even {
                            to(
                                State {
                                    voters: s.voters & !x,
                                    rejoins: s.rejoins & !x,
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
                            let rejoins = match self.promote_first {
                                true => s.rejoins,
                                false => s.rejoins & !x,
                            };
                            to(
                                State {
                                    voters,
                                    rejoins,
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
            let after = (s.then).map_or(s.voters, |(add, remove)| (s.voters | add) & !remove);
            if s.crashes < 2 && majority_up(s.voters, up) && majority_up(after, up) {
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
        // Wipe: a voter restarts with its directory lost. The leader makes it a learner that
        // rejoins, a change it does not make between the two of a swap (`changing`).
        for b in each(s.voters & s.up) {
            let lost = s.leader.is_some_and(|l| 1 << l == b);
            let kept = majority_up(s.voters & !b, s.up);
            if s.wipes < 1 && kept && (lost || s.then.is_none()) {
                to(
                    State {
                        voters: s.voters & !b,
                        rejoins: s.rejoins | b,
                        wipes: s.wipes + 1,
                        leader: s.leader.filter(|_| !lost),
                        then: None,
                        ..*s
                    },
                    0,
                );
            }
        }
        // Rejoin: it holds the log, and is a voter again.
        for b in each(s.rejoins & s.up) {
            if s.leader.is_some() && live && s.then.is_none() {
                to(
                    State {
                        voters: s.voters | b,
                        rejoins: s.rejoins & !b,
                        ..*s
                    },
                    REJOIN,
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
            rejoins: 0,
            wipes: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if self.on == 0 && s.voters | s.rejoins != ((1u16 << self.voters) - 1) as u8 {
            return Err("Untouched");
        }
        let n = (s.voters | s.rejoins).count_ones();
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
        let (had, has) = (s.voters.count_ones(), ns.voters.count_ones());
        if ns.wipes == s.wipes && has < had && has < 3 {
            return Err("Floor");
        }
        Ok(())
    }
}

impl FairModel for Swap {
    fn property_name(&self) -> &'static str {
        "Heals"
    }

    fn num_fair_actions(&self) -> usize {
        4
    }

    fn next_fair(&self, s: &State, out: &mut Vec<(State, u64)>) {
        self.steps(s, |ns, fair| out.push((ns, fair)));
    }

    fn goal(&self, s: &State) -> bool {
        // (what the rules see, whether or not a config has them on)
        let voters = s.voters | s.rejoins;
        let gone = voters & !(s.up & s.listed);
        gone == 0 || self.all() & !voters & s.up & s.listed == 0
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

const CASES: [Row; 9] = [
    ("voter_swap/MC_voter_swap", None, || run(RULES)),
    ("voter_swap/MC_voter_swap_five", None, || run(FIVE)),
    ("voter_swap/MC_voter_swap_mixed", None, || {
        check_safety(&Swap {
            on: 0b01010,
            ..RULES
        })
    }),
    ("voter_swap/MC_voter_swap_off", Some("Heals"), || {
        run(Swap { on: 0, ..RULES })
    }),
    ("voter_swap/MC_voter_swap_down", Some("Available"), || {
        run(Swap {
            up_only: false,
            ..RULES
        })
    }),
    (
        "voter_swap/MC_voter_swap_demote_first",
        Some("Floor"),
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
    (
        "voter_swap/MC_voter_swap_rejoin_last",
        Some("Heals"),
        || {
            run(Swap {
                rejoin_first: false,
                ..RULES
            })
        },
    ),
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
        assert_eq!(
            got,
            [
                65_832, 607_106, 44_918, 3_966, 611, 139, 5_708, 47_292, 65_548
            ]
        );
    }

    /// Why (mutants): what no config's outcome or count shows. A voter that rejoins and is gone
    /// goes before a dead voter; and one given up on with `promote_first` off is given up on.
    #[test]
    fn one_that_rejoins_and_is_gone_goes_first_and_goes_whole() {
        let s = FIVE.init()[0];
        let s = State {
            voters: 0b0_1111,
            rejoins: 0b1_0000,
            up: s.up & !0b1_0001,
            ..s
        };
        assert_eq!(FIVE.first(&s), 0b1_0000);
        let first = Swap {
            promote_first: false,
            ..RULES
        };
        let s = State {
            voters: 0b011,
            rejoins: 0b100,
            up: 0b1_1011,
            leader: Some(0),
            ..RULES.init()[0]
        };
        let mut made = vec![];
        first.steps(&s, |ns, fair| made.extend((fair == DECIDE).then_some(ns)));
        assert!(!made.is_empty() && made.iter().all(|n| n.rejoins == 0 && n.voters == 0b011));
    }
}
