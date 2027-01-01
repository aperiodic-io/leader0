//! `Follow`: a client moves its unanswered appends off a node that stops answering, or that was
//! cut off from the others, to the leader another node names (`leader0_wire::client::follow`:
//! `Asking::to` is `Move`, `Follower::next` is `NextHome`; the same in each SDK,
//! clients/ARCHITECTURE.md R21).
//!
//! The nodes elect a leader, one a term. Each follows the leader it last heard of, or nobody, and
//! says so when asked (`ControlResp::Nodes::follows`). A batch is acknowledged by a node that
//! follows the cluster's leader, as long as both work. The client sends its batch to its home; one
//! unanswered for a while (any step here: time is not modelled) has it ask the home, and another
//! node, the others in turn, again and again: the asks overlap, so what each said last counts,
//! however long ago. Faults, some of a kind each at a time: a node freezes (it takes requests and
//! does nothing), is killed (what it was sent is lost and its connections close; it refuses a dial
//! until it is back), is cut off (it answers clients, hears of no election and acknowledges
//! nothing; a leader cut off goes on saying that it leads), or is out of this client's hearing
//! alone; and heals. An election may also come with every node working (a leadership handed over).
//!
//! `Timeout`, the client's own (`rpc_timeout`), is a step only at a node that this client alone
//! does not hear, whom the others go on naming: `Ends` of every other fault is without it.
//! A node that works answers within the time the client gives it, so `silent` is a node that does
//! not: that a slow one is taken for it costs a second copy of the same bytes, never a wrong
//! outcome (client/MC_hedge). The attempts left behind, and refusals, are that model's too.
//!
//! Rules, each a switch, each with a config that turns it off and fails:
//! - `told`: a node says whom it follows (`ControlResp::Nodes::follows`). Off: `Ends`.
//! - `asks_home`: the home is asked too, and is left only by one of the next three. Off: `Once`.
//! - `silent`: a home that does not answer is left. Off: `Ends` (a frozen home).
//! - `nobody`: a home that answers that it follows nobody is left. Off: `Ends` (a follower cut off).
//! - `newer`: a home that answers with an older term is left. Off: `Ends` (a leader cut off).
//! - `by_term`: and only then, not for any other name. Off: `Once` (a node behind names the leader
//!   of before).
//! - `in_turn`: the others are asked in turn. Off: `Ends` (the one asked is frozen too).
//! - `last`: the leader named last counts, not the first. Off: `Ends` (that was the frozen home).
//! - `forgets`: a move forgets what was said before it. Off: `Once` (the silence of the home before
//!   is taken for the new one's).
//! - `resends`: what is unanswered goes to the new home. Off: `Ends`.
//! - `closes`: a home whose connection closes is left for the next node. Off: `Ends` (it is back at
//!   once, follows the leader, and has lost the batch).
//! - `refused`: and that one, if it refuses the dial, for the next. Off: `Ends`.
//! - `times_out`: a home silent for the client's timeout is left for the next node. Off: `Ends` (the
//!   leader, which this client alone does not hear).
//! - `on`: each such next node is the next in turn after the last. Off: `Ends` (the leader is out of
//!   the client's hearing, the node after it is frozen, and no third is tried).
//!
//! Invariants: `Once`, no copy sent by an answer while the home works, is heard and has followed
//! the leader since it was last asked; `Ends`, the batch is acknowledged, once faults stop.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness};

const MAX: usize = 4;
/// Follows nobody.
const NOBODY: u8 = 7;

/// Whom a node follows, in which term.
type View = (u8, u8);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Said {
    /// Not asked, or no answer yet.
    No,
    /// It does not answer.
    Silent,
    Says(View),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct State {
    /// The cluster's leader and its term, and whom each node follows.
    leads: View,
    follows: [View; MAX],
    /// Nodes frozen, killed, cut off from the others, and out of the client's hearing.
    frozen: u8,
    dead: u8,
    cut: u8,
    unheard: u8,
    /// Faults and elections with every node working, still to come.
    faults: u8,
    handovers: u8,
    /// The client: its home, and the nodes that have the batch.
    home: u8,
    sent: u8,
    /// The home's connection closed; it refused the dial.
    closed: bool,
    refused: bool,
    /// The node it last went to in the others' turn (`Follower::next`).
    turn: u8,
    acked: bool,
    /// The other asked last, what the home said last, and the leader an other named last.
    other: u8,
    said: Said,
    named: Option<View>,
    /// The home has worked, been heard and followed the leader since it was asked last (`Once`).
    good: bool,
    /// The step just taken left it all the same.
    bad: bool,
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
    nobody: bool,
    newer: bool,
    by_term: bool,
    in_turn: bool,
    last: bool,
    forgets: bool,
    resends: bool,
    closes: bool,
    refused: bool,
    times_out: bool,
    on: bool,
    /// A node may be out of the client's hearing while another is frozen or killed. (Not while one
    /// is cut off: an old leader that names itself moves the client off before its timeout, which
    /// comes all the same, of an attempt before; a step here is of the newest alone.)
    pairs: bool,
}

const RULES: Follow = Follow {
    nodes: 3,
    faults: 1,
    at_once: 1,
    handovers: 1,
    told: true,
    asks_home: true,
    silent: true,
    nobody: true,
    newer: true,
    by_term: true,
    in_turn: true,
    last: true,
    forgets: true,
    resends: true,
    closes: true,
    refused: true,
    times_out: true,
    on: true,
    pairs: false,
};

/// The families of fair actions: each node's `Hear`, then these.
const ELECT: usize = MAX;
const HOME_SAYS: usize = MAX + 1;
const OTHER_SAYS: usize = MAX + 2;
const MOVE: usize = MAX + 3;
const NEXT_HOME: usize = MAX + 4;
const TIMEOUT: usize = MAX + 5;
const ACK: usize = MAX + 6;

impl State {
    fn faulty(&self) -> u8 {
        self.frozen | self.dead | self.cut | self.unheard
    }

    /// Node `n` does its part in the cluster.
    fn works(&self, n: usize) -> bool {
        (self.frozen | self.dead | self.cut) & (1 << n) == 0
    }

    /// Node `n` answers the client.
    fn answers(&self, n: u8) -> bool {
        (self.frozen | self.dead | self.unheard) & (1 << n) == 0
    }

    /// Node `n` acknowledges what it is sent, and the client hears it: it follows the leader, and
    /// both work.
    fn serves(&self, n: u8) -> bool {
        let follows = self.follows[n as usize] == self.leads;
        self.works(n as usize) && self.answers(n) && follows && self.works(self.leads.0 as usize)
    }

    /// The home works, is heard, and follows the leader.
    fn at_leader(&self) -> bool {
        let home = self.home as usize;
        self.works(home) && self.answers(self.home) && self.follows[home] == self.leads
    }

    /// After a step of the nodes: is that still so?
    fn kept(mut self) -> State {
        self.good &= self.at_leader();
        self
    }
}

impl Follow {
    /// Node `to` is the home, and is sent the batch: one killed refuses the dial.
    fn go(&self, s: &State, to: u8) -> State {
        let mut ns = *s;
        ns.home = to;
        (ns.closed, ns.refused) = (false, s.dead & (1 << to) != 0);
        if self.resends && !ns.refused {
            ns.sent |= 1 << to;
        }
        if self.forgets {
            (ns.said, ns.named) = (Said::No, None);
        }
        ns.good = ns.at_leader();
        ns
    }

    /// The code's `Asking::to`: does the client leave its home for the leader an other named?
    fn leaves(&self, s: &State, (to, term): View) -> bool {
        to != s.home
            && match s.said {
                _ if !self.asks_home => true,
                Said::No => false,
                Said::Silent => self.silent,
                Said::Says((NOBODY, _)) => self.nobody,
                Said::Says((l, t)) => (self.newer && term > t) || (!self.by_term && l != to),
            }
    }

    fn steps(&self, s: &State, mut to: impl FnMut(State, u64)) {
        let up = |n: usize| 1u8 << n;
        // Freeze(n), Kill(n), Cut(n), Unhear(n)
        if s.faults > 0 && s.faulty().count_ones() < self.at_once {
            for n in (0..self.nodes).filter(|&n| s.faulty() & up(n) == 0) {
                for kind in 0..4 {
                    let lonely = kind == 3 || s.unheard != 0;
                    let cut = kind == 2 || s.cut != 0;
                    if lonely && s.faulty() != 0 && (cut || !self.pairs) {
                        continue;
                    }
                    let mut ns = *s;
                    ns.faults -= 1;
                    match kind {
                        0 => ns.frozen |= up(n),
                        1 => {
                            ns.dead |= up(n);
                            ns.sent &= !up(n);
                            ns.closed |= s.home == n as u8;
                        }
                        2 => ns.cut |= up(n),
                        _ => ns.unheard |= up(n),
                    }
                    to(ns.kept(), 0);
                }
            }
        }
        // Heal(n)
        for n in (0..self.nodes).filter(|&n| s.faulty() & up(n) != 0) {
            let mut ns = *s;
            ns.frozen &= !up(n);
            ns.dead &= !up(n);
            ns.cut &= !up(n);
            ns.unheard &= !up(n);
            to(ns.kept(), 0);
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
            } else if (s.frozen | s.dead) & up(n) == 0 && s.follows[n].0 != n as u8 {
                ns.follows[n] = (NOBODY, 0); // (its term is no matter)
            }
            if ns != *s {
                to(ns.kept(), 1 << n);
            }
        }
        if s.acked {
            return;
        }
        // Ack: by any node that was sent it
        if (0..self.nodes).any(|n| s.sent & up(n) != 0 && s.serves(n as u8)) {
            let mut ns = *s;
            (ns.acked, ns.good) = (true, false);
            (ns.closed, ns.refused) = (false, false);
            (ns.other, ns.said, ns.named) = (0, Said::No, None);
            to(ns, 1 << ACK);
        }
        // Move (`Asking::to`): as soon as an answer allows it, before the next one
        if let Some(named) = s.named
            && self.leaves(s, named)
        {
            let mut ns = self.go(s, named.0);
            ns.bad = s.good;
            to(ns, 1 << MOVE);
            return;
        }
        // HomeSays, OtherSays: each as it is when it answers
        let says = |n: u8| match s.answers(n) {
            false => Said::Silent,
            true if self.told => Said::Says(s.follows[n as usize]),
            true => Said::Says((NOBODY, 0)),
        };
        let mut ns = *s;
        (ns.said, ns.good) = (says(s.home), s.at_leader());
        if ns != *s {
            to(ns, 1 << HOME_SAYS);
        }
        let mut ns = *s;
        let after = |i: u8| (i + 1) % self.nodes as u8;
        if self.in_turn || s.other == s.home {
            ns.other = after(s.other);
            if ns.other == s.home {
                ns.other = after(ns.other);
            }
        }
        if let Said::Says(v) = says(ns.other)
            && v.0 != NOBODY
            && (self.last || s.named.is_none())
        {
            ns.named = Some(v);
        }
        if ns != *s {
            to(ns, 1 << OTHER_SAYS);
        }
        let next = || {
            let mut i = after(if self.on { s.turn } else { s.home });
            if i == s.home {
                i = after(i);
            }
            let mut ns = self.go(s, i);
            ns.turn = i;
            ns
        };
        // NextHome (`Follower::next`): its connection closed, or it refused the dial
        if (s.closed && self.closes) || (s.refused && self.refused) {
            to(next(), 1 << NEXT_HOME);
        }
        // Timeout: at a node that this client alone does not hear
        if self.times_out && s.unheard & (1 << s.home) != 0 {
            to(next(), 1 << TIMEOUT);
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
            dead: 0,
            cut: 0,
            unheard: 0,
            faults: self.faults,
            handovers: self.handovers,
            home,
            sent: 1 << home,
            closed: false,
            refused: false,
            turn: home,
            acked: false,
            other: home,
            said: Said::No,
            named: None,
            good: true,
            bad: false,
        };
        vec![at(0), at(1)]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        match s.bad {
            false => Ok(()),
            true => Err("Once"),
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

/// Two nodes faulty at once, and two that work.
const FOUR: Follow = Follow {
    nodes: 4,
    faults: 2,
    at_once: 2,
    handovers: 0,
    ..RULES
};

const CASES: [Row; 18] = [
    ("client/MC_follow", None, false, RULES),
    (
        "client/MC_follow_two_faults",
        None,
        false,
        Follow { faults: 2, ..RULES },
    ),
    ("client/MC_follow_four", None, false, FOUR),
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
        "client/MC_follow_nobody",
        Some("Ends"),
        false,
        Follow {
            nobody: false,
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
        "client/MC_follow_any_name",
        Some("Once"),
        false,
        Follow {
            by_term: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_one_other",
        Some("Ends"),
        false,
        Follow {
            in_turn: false,
            ..FOUR
        },
    ),
    (
        "client/MC_follow_first_name",
        Some("Ends"),
        false,
        Follow {
            last: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_remembers",
        Some("Once"),
        false,
        Follow {
            forgets: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_not_resent",
        Some("Ends"),
        false,
        Follow {
            resends: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_closed",
        Some("Ends"),
        false,
        Follow {
            closes: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_refused",
        Some("Ends"),
        false,
        Follow {
            refused: false,
            ..FOUR
        },
    ),
    (
        "client/MC_follow_no_timeout",
        Some("Ends"),
        false,
        Follow {
            times_out: false,
            ..RULES
        },
    ),
    (
        "client/MC_follow_unheard_and_frozen",
        None,
        false,
        Follow {
            pairs: true,
            ..FOUR
        },
    ),
    (
        "client/MC_follow_next_of_list",
        Some("Ends"),
        false,
        Follow {
            pairs: true,
            on: false,
            ..FOUR
        },
    ),
];

fn run<const K: usize>() -> CheckResult {
    check_liveness(&CASES[K].3)
}

const RUNS: [fn() -> CheckResult; CASES.len()] = [
    run::<0>, run::<1>, run::<2>, run::<3>, run::<4>, run::<5>, run::<6>, run::<7>, run::<8>,
    run::<9>, run::<10>, run::<11>, run::<12>, run::<13>, run::<14>, run::<15>, run::<16>,
    run::<17>,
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
    /// invariant changed changes the count (the mutants of the model are killed here).
    #[test]
    fn each_config_gives_its_outcome_over_so_many_states() {
        let got: Vec<_> = (CASES.iter().zip(RUNS))
            .map(|(c, run)| {
                let r = run();
                assert_eq!(r.violated, c.1, "{}: {r:?}", c.0);
                r.distinct
            })
            .collect();
        assert_eq!(
            got,
            [
                63605, 1270784, 2424021, 7438, 922, 54164, 54870, 44450, 5155, 797777, 64475, 6680,
                64305, 61319, 1443000, 62477, 2497023, 1553196
            ]
        );
    }
}
