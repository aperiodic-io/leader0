//! `ListLog`: the operator's list of nodes given through the control plane's log
//! (`crates/cluster/src/node.rs`: `Node::place_logged`, `Node::go_by_log`, `Node::adopt_list`;
//! `State::apply` of `Command::Replace`; `leader0-node place` in cli.rs; docs/ARCHITECTURE.md,
//! "The list is given through the control plane's log"). What a list does to the streams is
//! `Placement` and `Replace` (mesh_b.rs), and that the log keeps what it committed is
//! `Voters`: here the log is a sequence, and what is checked is which list each node goes by
//! and what the operator is told.
//!
//! Two givers each have a list of their own to give (two operators, or an operator and the
//! leader that replaces a node). Each reads the newest version among the nodes that are up, and
//! asks a node for the version after it. That node commits it if the log holds none as new, goes
//! by it and answers; the answer is lost if the node, or the leader it asked, stops first, and
//! the same list is asked for again. Every node applies the log in its own time and goes by the
//! newest list of it, and by a newer one a peer has (`Node::repair_peer`). A node of the release
//! before (`old`) goes by a peer's list alone, and takes a list handed to it directly.
//!
//! One rule a switch each, and a config that turns it off and must fail (spec/README.md):
//! - `logged`: a node that keeps the control plane commits the list it is asked for before it
//!   goes by it. Off, each node takes the list it is handed (the code before): two givers make
//!   two lists of one version (`OneList`).
//! - `from`: a list made from a version older than the log's last is refused (`State::apply`,
//!   the Replace model's Commit). Off, the same (`OneList`).
//! - `asks_logged`: the giver hands a list to no node that would take it directly while another
//!   says that it commits lists (the Placement answer's `logged`). Off, a node of the release
//!   before takes one that the log refused (`OneList`).
//! - `again`: a list asked for again that the log holds as its last is answered given, not
//!   refused. Off, the giver is told that its list lost while the cluster goes by it
//!   (`ToldRight`).
//! - `applied`: every node goes by the list the log gives it, not by its peers' alone. Off, a
//!   node that stops once the log has the list leaves the others without it (`Converge`).
//!
//! Invariants: no two lists of one version are ever committed or gone by (`OneList`); a giver
//! told that its list was refused has not the log's last (`ToldRight`), and one told that it was
//! given has it in the log (`GivenKept`). Liveness (`Converge`): every node that is up ends on
//! the log's last list.
//!
//! And one the rules do not hold in (`MC_list_log_two_old`): while the nodes of this release are
//! all down, none says that it commits lists, and those of the release before are handed one: the
//! first step of a rollout, with the node upgraded gone just after it gave a list (`OneList`).
//!
//! Bounds: three nodes that all vote, one down at a time and two stops in all; two givers, each
//! of one list and at most one answer lost. The nodes start on a list of version 1 given before
//! the log had any, as an upgraded cluster's.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness, check_safety};

const N: usize = 3;
/// A list: its version, and whose it is (0: the one every node starts on). Of two of one
/// version every node takes the same, the higher (`rank`).
type List = (u8, u8);
const FIRST: List = (1, 0);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Giver {
    /// It has read nothing yet.
    New,
    /// It asks for the version after this one.
    Asks { from: u8, lost: bool },
    /// Node `at` has it from the log, and has not answered yet.
    Held { from: u8, at: u8, lost: bool },
    /// Answered given, or refused.
    Told { given: bool },
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    log: Vec<List>,
    applied: [u8; N],
    goes: [List; N],
    up: u8,
    stops: u8,
    giver: [Giver; 2],
    /// The lists of each version ever committed or gone by, a bit a giver (the checker's).
    seen: [u8; 4],
    bad: &'static str,
}

#[derive(Clone, Copy)]
struct ListLog {
    logged: bool,
    from: bool,
    asks_logged: bool,
    again: bool,
    applied: bool,
    /// The nodes of the release before.
    old: u8,
}

const RULES: ListLog = ListLog {
    logged: true,
    from: true,
    asks_logged: true,
    again: true,
    applied: true,
    old: 0,
};
/// A rolling upgrade: one node still of the release before.
const MIXED: ListLog = ListLog {
    old: 0b100,
    ..RULES
};

impl State {
    fn is_up(&self, n: usize) -> bool {
        self.up & (1 << n) != 0
    }

    fn last(&self) -> List {
        self.log.last().copied().unwrap_or(FIRST)
    }

    fn go_by(&mut self, n: usize, l: List) {
        if l > self.goes[n] {
            self.goes[n] = l;
        }
        self.see(l);
    }

    fn see(&mut self, l: List) {
        let seen = &mut self.seen[l.0 as usize];
        *seen |= 1 << l.1;
        if seen.count_ones() > 1 {
            self.bad = "OneList";
        }
    }
}

impl ListLog {
    fn is_old(&self, n: usize) -> bool {
        self.old & (1 << n) != 0
    }

    fn steps(&self, s: &State, mut to: impl FnMut(State, u64)) {
        let with = |f: &dyn Fn(&mut State)| {
            let mut ns = s.clone();
            f(&mut ns);
            ns
        };
        let ups = || (0..N).filter(|&n| s.is_up(n));
        // (a majority of the voters: the log takes a command)
        let commits = s.up.count_ones() * 2 > N as u32;
        for (g, giver) in s.giver.iter().enumerate() {
            let mine = |from: u8| (from + 1, g as u8 + 1);
            let fair = 1 << (2 * N + g);
            match *giver {
                // Read: the newest version of the nodes that answer (`Control::Placement`).
                Giver::New => {
                    let from = ups().map(|n| s.goes[n].0).max().unwrap_or(0);
                    to(
                        with(&|ns| ns.giver[g] = Giver::Asks { from, lost: false }),
                        fair,
                    );
                }
                Giver::Asks { from, lost } => {
                    for n in ups() {
                        // Hand: a node that commits nothing takes the list itself.
                        if !self.logged || self.is_old(n) {
                            let others = ups().any(|m| !self.is_old(m));
                            if !self.logged || !self.asks_logged || !others {
                                to(with(&|ns| ns.go_by(n, mine(from))), 0);
                            }
                            continue;
                        }
                        if !commits {
                            continue;
                        }
                        // Commit, or what the log says of the list asked for again.
                        let ns = if self.again && s.last() == mine(from) {
                            with(&|ns| {
                                ns.giver[g] = Giver::Held {
                                    from,
                                    at: n as u8,
                                    lost,
                                }
                            })
                        } else if self.from && !s.log.is_empty() && from < s.last().0 {
                            with(&|ns| {
                                ns.giver[g] = Giver::Told { given: false };
                                if s.last() == mine(from) {
                                    ns.bad = "ToldRight";
                                }
                            })
                        } else {
                            with(&|ns| {
                                ns.log.push(mine(from));
                                ns.see(mine(from));
                                ns.giver[g] = Giver::Held {
                                    from,
                                    at: n as u8,
                                    lost,
                                };
                            })
                        };
                        to(ns, fair);
                    }
                    // (the code before answers for itself: the giver goes on to its end)
                    if !self.logged {
                        to(with(&|ns| ns.giver[g] = Giver::Told { given: false }), fair);
                    }
                }
                Giver::Held { from, at, lost } => {
                    // Answer: the node goes by the list first.
                    if s.is_up(at as usize) {
                        to(
                            with(&|ns| {
                                ns.go_by(at as usize, mine(from));
                                ns.giver[g] = Giver::Told { given: true };
                                if !ns.log.contains(&mine(from)) {
                                    ns.bad = "GivenKept";
                                }
                            }),
                            fair,
                        );
                    }
                    // Lose: the leader or the node stopped before the answer was heard.
                    if !lost || !s.is_up(at as usize) {
                        let fair = if s.is_up(at as usize) { 0 } else { fair };
                        to(
                            with(&|ns| ns.giver[g] = Giver::Asks { from, lost: true }),
                            fair,
                        );
                    }
                }
                Giver::Told { .. } => {}
            }
        }
        for n in ups() {
            // Apply: the next entry, once a majority is up to say that it is committed.
            let next = s.applied[n] as usize;
            if commits && next < s.log.len() {
                to(
                    with(&|ns| {
                        ns.applied[n] += 1;
                        if self.applied && !self.is_old(n) {
                            ns.go_by(n, s.log[next]);
                        }
                    }),
                    1 << n,
                );
            }
            // Pull: a peer's newer list.
            for m in ups().filter(|&m| s.goes[m] > s.goes[n]) {
                to(with(&|ns| ns.go_by(n, s.goes[m])), 1 << (N + n));
            }
            // Stop
            if s.up.count_ones() == N as u32 && s.stops < 2 {
                to(
                    with(&|ns| {
                        ns.up &= !(1 << n);
                        ns.stops += 1;
                    }),
                    0,
                );
            }
        }
        // Start
        for n in (0..N).filter(|&n| !s.is_up(n)) {
            to(with(&|ns| ns.up |= 1 << n), 0);
        }
    }
}

impl Model for ListLog {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            applied: [0; N],
            goes: [FIRST; N],
            up: (1 << N) - 1,
            stops: 0,
            giver: [Giver::New; 2],
            seen: [0, 1, 0, 0],
            bad: "",
        }]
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

impl FairModel for ListLog {
    fn property_name(&self) -> &'static str {
        "Converge"
    }

    fn num_fair_actions(&self) -> usize {
        2 * N + 2
    }

    fn next_fair(&self, s: &State, out: &mut Vec<(State, u64)>) {
        self.steps(s, |ns, fair| out.push((ns, fair)));
    }

    fn goal(&self, s: &State) -> bool {
        (0..N).all(|n| !s.is_up(n) || s.goes[n] >= s.last())
    }
}

type Row = (&'static str, Option<&'static str>, ListLog);

const CASES: [Row; 8] = [
    ("list_log/MC_list_log", None, RULES),
    ("list_log/MC_list_log_mixed", None, MIXED),
    (
        "list_log/MC_list_log_direct",
        Some("OneList"),
        ListLog {
            logged: false,
            ..RULES
        },
    ),
    (
        "list_log/MC_list_log_any_version",
        Some("OneList"),
        ListLog {
            from: false,
            ..RULES
        },
    ),
    (
        "list_log/MC_list_log_mixed_direct",
        Some("OneList"),
        ListLog {
            asks_logged: false,
            ..MIXED
        },
    ),
    (
        "list_log/MC_list_log_two_old",
        Some("OneList"),
        ListLog {
            old: 0b110,
            ..RULES
        },
    ),
    (
        "list_log/MC_list_log_asked_again",
        Some("ToldRight"),
        ListLog {
            again: false,
            ..RULES
        },
    ),
    (
        "list_log/MC_list_log_by_peers",
        Some("Converge"),
        ListLog {
            applied: false,
            ..RULES
        },
    ),
];

fn run<const K: usize>() -> CheckResult {
    let m = CASES[K].2;
    match m.applied {
        // (a space of one checker each: the safety one stops at its first counterexample)
        true if CASES[K].1.is_some() => check_safety(&m),
        _ => check_liveness(&m),
    }
}

const RUNS: [fn() -> CheckResult; CASES.len()] = [
    run::<0>, run::<1>, run::<2>, run::<3>, run::<4>, run::<5>, run::<6>, run::<7>,
];

pub fn cases() -> Vec<Case> {
    (CASES.iter().zip(RUNS))
        .map(|(&(name, expect, _), run)| Case {
            name,
            spec: "ListLog",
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
        let got: Vec<_> = (CASES.iter().zip(RUNS))
            .map(|(c, run)| {
                let r = run();
                assert_eq!(r.violated, c.1, "{}: {r:?}", c.0);
                r.distinct
            })
            .collect();
        assert_eq!(got, [165_366, 118_728, 414, 442, 431, 719, 364, 40_140]);
    }
}
