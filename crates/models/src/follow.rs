//! `Follow`: a client moves its unanswered appends off a node that stops answering, or that was
//! cut off from the others, to the leader another node names
//! (`leader0_wire::client::follow`: `Asking`, its rule `leaves`, and `Follower::moves`; the same in
//! each SDK, clients/ARCHITECTURE.md R21).
//!
//! The nodes elect a leader, one a term. Each follows the leader it last heard of, or nobody, and
//! says so when asked (`ControlResp::Nodes::follows`). A batch is acknowledged by a node that
//! follows the cluster's leader, as long as both work. The client sends its batch to its home; an
//! append unanswered for a while (any step here: time is not modelled) makes it ask the home and
//! one other node, the others in turn. Faults, one of a kind at a time: a node freezes (it takes
//! requests and does nothing) or is cut off (it answers clients, hears of no election and
//! acknowledges nothing; a leader cut off goes on saying that it leads), and heals. An election may
//! also come with every node working (a leadership handed over). What the client's own timeout
//! does (a retry at the next node) is not modelled: `Ends` is without it.
//!
//! A node that works answers within the time the client gives it, so `silent` is a frozen node: that
//! a slow one is taken for it costs a second copy of the same bytes, never a wrong outcome
//! (client/MC_hedge). The attempts left behind are that model's too.
//! Two things the code is stricter in: a home that fell silent is not left for a leader of a term before the
//! one it named last, and what is sent to a node not connected yet waits for the dial (`Ends` is
//! of an append that was sent).
//!
//! Rules, each a switch, each with a config that turns it off and fails:
//! - `told`: a node says whom it follows (`ControlResp::Nodes::follows`). Off: `Ends`.
//! - `asks_home`: the home is asked too, and is left only by one of the next three. Off: `Once`.
//! - `silent`: a home that does not answer is left. Off: `Ends` (a frozen home).
//! - `newer`: a home that answers with an older term is left. Off: `Ends` (a leader cut off).
//! - `nobody`: a home that answers that it follows nobody is left. Off: `Ends` (a follower cut off).
//! - `by_term`: a home that answers is left for a leader of a newer term only (`newer`), not for any other
//!   name. Off: `Once` (a node behind names the leader of before).
//! - `heard`: a node left is no home again until it has said something since. Off: `Back` (a node
//!   behind sends the client back to the frozen node it came from).
//!
//! Invariants: `Once`, no second copy while the home works and follows the leader, asked or
//! answering; `Back`, no move to a node the client left and that has been frozen since; `Ends`, the
//! batch is acknowledged, once faults stop, with no timeout of the client's.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness};

const MAX: usize = 5;
/// Follows nobody.
const NOBODY: u8 = 7;

/// Whom a node follows, in which term.
type View = (u8, u8);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Said {
    /// Not asked, or no answer yet.
    No,
    /// It does not answer (frozen).
    Silent,
    Says(View),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct State {
    /// The cluster's leader and its term, and whom each node follows.
    leads: View,
    follows: [View; MAX],
    frozen: u8,
    cut: u8,
    /// Faults and elections with every node working, still to come.
    faults: u8,
    handovers: u8,
    /// The client: its home, the nodes it sent the batch to, those it left and has not heard since.
    home: u8,
    sent: u8,
    left: u8,
    acked: bool,
    /// A round of asking: is one under way, whom beside the home, what each said.
    asking: bool,
    other: u8,
    home_said: Said,
    other_said: Said,
    /// The home has worked and followed the leader since the round began (`Once`).
    good: bool,
    /// The step just taken sent a copy it must not (`Once`, `Back`).
    bad: &'static str,
}

pub struct Follow {
    nodes: usize,
    faults: u8,
    /// Faulty nodes at once: fewer than half.
    at_once: u32,
    handovers: u8,
    told: bool,
    asks_home: bool,
    silent: bool,
    newer: bool,
    nobody: bool,
    by_term: bool,
    heard: bool,
}

const RULES: Follow = Follow {
    nodes: 3,
    faults: 1,
    at_once: 1,
    handovers: 1,
    told: true,
    asks_home: true,
    silent: true,
    newer: true,
    nobody: true,
    by_term: true,
    heard: true,
};

/// The families of fair actions: each node's `Hear`, then these.
const ELECT: usize = MAX;
const ASK: usize = MAX + 1;
const HOME_SAYS: usize = MAX + 2;
const OTHER_SAYS: usize = MAX + 3;
const DECIDE: usize = MAX + 4;
const ACK: usize = MAX + 5;

impl State {
    fn works(&self, n: usize) -> bool {
        (self.frozen | self.cut) & (1 << n) == 0
    }

    /// Node `n` acknowledges what it is sent: it follows the leader, and both work.
    fn serves(&self, n: usize) -> bool {
        self.works(n) && self.follows[n] == self.leads && self.works(self.leads.0 as usize)
    }

    /// The round is over: what was said is forgotten.
    fn over(&mut self) {
        self.asking = false;
        (self.home_said, self.other_said) = (Said::No, Said::No);
        self.good = false;
    }

    /// After a step of the nodes: does the home still work and follow the leader?
    fn kept(mut self) -> State {
        let home = self.home as usize;
        self.good &= self.works(home) && self.follows[home] == self.leads;
        self
    }
}

impl Follow {
    /// The code's `leaves`: does the client leave its home, which said `home`, for the leader
    /// another names, `to` in `term`?
    fn leaves(&self, s: &State, (to, term): View) -> bool {
        if to == NOBODY || to == s.home || (self.heard && s.left & (1 << to) != 0) {
            return false;
        }
        match s.home_said {
            _ if !self.asks_home => true,
            Said::No => false,
            Said::Silent => self.silent,
            Said::Says((NOBODY, _)) => self.nobody,
            Said::Says((l, t)) => (self.newer && term > t) || (!self.by_term && l != to),
        }
    }

    fn steps(&self, s: &State, mut to: impl FnMut(State, u64)) {
        let up = |n: usize| 1u8 << n;
        // Freeze(n), Cut(n)
        if s.faults > 0 && (s.frozen | s.cut).count_ones() < self.at_once {
            for n in (0..self.nodes).filter(|&n| s.works(n)) {
                let ns = State {
                    faults: s.faults - 1,
                    ..*s
                };
                to(
                    State {
                        frozen: s.frozen | up(n),
                        ..ns
                    }
                    .kept(),
                    0,
                );
                to(
                    State {
                        cut: s.cut | up(n),
                        ..ns
                    }
                    .kept(),
                    0,
                );
            }
        }
        // Heal(n)
        for n in (0..self.nodes).filter(|&n| !s.works(n)) {
            to(
                State {
                    frozen: s.frozen & !up(n),
                    cut: s.cut & !up(n),
                    ..*s
                }
                .kept(),
                0,
            );
        }
        // Elect(n): the leader failed, or hands over
        let failed = !s.works(s.leads.0 as usize);
        if failed || s.handovers > 0 {
            for n in (0..self.nodes).filter(|&n| s.works(n) && n != s.leads.0 as usize) {
                let mut ns = *s;
                ns.handovers -= !failed as u8;
                ns.leads = (n as u8, s.leads.1 + 1);
                ns.follows[n] = ns.leads;
                to(ns.kept(), 1 << ELECT);
            }
        }
        for n in 0..self.nodes {
            // Hear(n): of the leader; or, with none to hear, that there is none (a leader cut
            // off goes on saying that it leads)
            let mut ns = *s;
            if s.works(n) && s.works(s.leads.0 as usize) {
                ns.follows[n] = s.leads;
            } else if s.frozen & up(n) == 0 && s.follows[n].0 != n as u8 {
                ns.follows[n].0 = NOBODY;
            }
            if ns != *s {
                to(ns.kept(), 1 << n);
            }
        }
        if s.acked {
            return;
        }
        // Ack: by any node that was sent it
        if (0..self.nodes).any(|n| s.sent & up(n) != 0 && s.serves(n)) {
            let mut ns = *s;
            ns.over();
            ns.acked = true;
            to(ns, 1 << ACK);
        }
        // Ask: the home and the next of the others in turn (`Asking::next`)
        if !s.asking {
            let mut ns = *s;
            ns.asking = true;
            ns.good = true;
            loop {
                ns.other = (ns.other + 1) % self.nodes as u8;
                if ns.other != s.home {
                    break;
                }
            }
            to(ns.kept(), 1 << ASK);
            return;
        }
        // HomeSays, OtherSays: each as it is when it answers
        let says = |n: u8| match s.frozen & (1 << n) != 0 {
            true => Said::Silent,
            false if self.told => Said::Says(s.follows[n as usize]),
            false => Said::Says((NOBODY, 0)),
        };
        if s.home_said == Said::No {
            let mut ns = *s;
            ns.home_said = says(s.home);
            to(ns, 1 << HOME_SAYS);
        }
        if s.other_said == Said::No {
            let mut ns = *s;
            ns.other_said = says(s.other);
            if ns.other_said != Said::Silent {
                ns.left &= !(1 << s.other);
            }
            to(ns, 1 << OTHER_SAYS);
        }
        // Decide (`Asking::to`, `Follower::moves`): move, or ask again
        if s.home_said != Said::No && s.other_said != Said::No {
            let mut ns = *s;
            if let Said::Says(named) = s.other_said
                && self.leaves(s, named)
            {
                ns.bad = match () {
                    _ if s.good => "Once",
                    _ if s.left & s.frozen & (1 << named.0) != 0 => "Back",
                    _ => "",
                };
                ns.left |= 1 << s.home;
                ns.home = named.0;
                ns.sent |= 1 << named.0;
            }
            ns.over();
            to(ns, 1 << DECIDE);
        }
    }
}

impl Model for Follow {
    type State = State;

    /// Every node follows node 0; the client's home is the leader, or a follower.
    fn init(&self) -> Vec<State> {
        let at = |home: u8| State {
            leads: (0, 1),
            follows: [(0, 1); MAX],
            frozen: 0,
            cut: 0,
            faults: self.faults,
            handovers: self.handovers,
            home,
            sent: 1 << home,
            left: 0,
            acked: false,
            asking: false,
            other: home,
            home_said: Said::No,
            other_said: Said::No,
            good: false,
            bad: "",
        };
        vec![at(0), at(1)]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        match s.bad {
            "" => Ok(()),
            bad => Err(bad),
        }
    }
}

impl FairModel for Follow {
    fn property_name(&self) -> &'static str {
        "Ends"
    }

    fn num_fair_actions(&self) -> usize {
        ACK + 1
    }

    fn next_fair(&self, s: &State, out: &mut Vec<(State, u64)>) {
        self.steps(s, |ns, fair| out.push((ns, fair)));
    }

    fn goal(&self, s: &State) -> bool {
        s.acked
    }
}

type Row = (&'static str, Option<&'static str>, bool, Follow);

/// Five nodes, two of them faulty at once.
const FIVE: Follow = Follow {
    nodes: 5,
    faults: 2,
    at_once: 2,
    handovers: 0,
    ..RULES
};

const CASES: [Row; 10] = [
    (
        "client/MC_follow",
        None,
        false,
        Follow { faults: 2, ..RULES },
    ),
    ("client/MC_follow_five", None, true, FIVE),
    (
        "client/MC_follow_untold",
        Some("Ends"),
        false,
        Follow {
            told: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_home_unasked",
        Some("Once"),
        false,
        Follow {
            asks_home: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_waits_for_home",
        Some("Ends"),
        false,
        Follow {
            silent: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_old_leader",
        Some("Ends"),
        false,
        Follow {
            newer: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_nobody",
        Some("Ends"),
        false,
        Follow {
            nobody: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_any_name",
        Some("Once"),
        false,
        Follow {
            by_term: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_back",
        Some("Back"),
        false,
        Follow {
            heard: false,
            ..FIVE
        },
    ),
    (
        "client/MC_follow_more_faults",
        None,
        true,
        Follow {
            faults: 3,
            handovers: 2,
            ..RULES
        },
    ),
];

fn run<const K: usize>() -> CheckResult {
    check_liveness(&CASES[K].3)
}

const RUNS: [fn() -> CheckResult; CASES.len()] = [
    run::<0>, run::<1>, run::<2>, run::<3>, run::<4>, run::<5>, run::<6>, run::<7>, run::<8>,
    run::<9>,
];

pub fn cases() -> Vec<Case> {
    (CASES.iter().zip(RUNS))
        .map(|(&(name, expect, nightly, _), run)| Case {
            name,
            spec: "Follow",
            source_file: file!(),
            expect,
            nightly,
            run,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each config gives its outcome, over as many states as its steps make: a step or an
    /// invariant changed changes the count (the mutants of the model are killed here). The
    /// nightly ones are the nightly job's.
    #[test]
    fn each_config_gives_its_outcome_over_so_many_states() {
        let got: Vec<_> = (CASES.iter().zip(RUNS))
            .filter(|(c, _)| !c.2)
            .map(|(c, run)| {
                let r = run();
                assert_eq!(r.violated, c.1, "{}: {r:?}", c.0);
                r.distinct
            })
            .collect();
        assert_eq!(got, [529809, 9594, 2291, 42970, 37647, 44012, 3792, 609472]);
    }
}
