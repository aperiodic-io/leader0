//! `ListLog`: the operator's list of nodes given through the control plane's log
//! (`crates/cluster/src/node.rs`: `Node::place_logged`, `Node::go_by_log`, `Node::adopt_list`;
//! `State::apply` of `Command::Replace`; `leader0-node place` in cli.rs; docs/ARCHITECTURE.md,
//! "The list is given through the control plane's log"). What a list does to the streams is
//! `Placement` and `Replace` (mesh_b.rs), and that the log keeps what it committed is
//! `Voters`: here the log is a sequence, and what is checked is which list each node goes by
//! and what the operator is told.
//!
//! Two givers each have a list of their own to give (two operators, or an operator and the
//! leader that replaces a node). Each reads the newest version among the nodes that are up, of the
//! lists they go by and of the last their logs gave, and asks a node for the version after it. That node commits it if the log holds none as new, goes
//! by it and answers; the answer is lost if the node, or the leader it asked, stops first, and
//! the same list is asked for again. Every node applies the log in its own time, then goes by the
//! newest list of it (`go_by_log`, at its next confirmation), and by a newer one a peer has
//! (`Node::repair_peer`).
//!
//! That is a node with the setting on (`place_through_log`, `on`: a bit a node). One with it off
//! goes by a peer's list alone and takes a list handed to it directly. With it
//! off on every node nothing is agreed: two givers make two lists of one version (`MC_list_log_off`
//! fails `OneList`: what the setting is for). `turns` turns it on, or off, a node at a
//! time (docs/runbooks/replace-a-node.md): each once all are up and go by one list, and none is given.
//!
//! One rule a switch each, and a config that turns it off and must fail (spec/README.md):
//! - `from`: a list made from a version older than the log's last is refused (`State::apply`,
//!   the Replace model's Commit). Off, two givers make two lists of one version
//!   (`LogKept`).
//! - `one_mode`: the giver gives nothing while the nodes that answer differ in the setting (the
//!   Placement answer's `logged`). Off, a node with it off takes a list that the log refused
//!   (`LogKept`).
//! - `again`: a list asked for again that the log holds as its last is answered given, not
//!   refused. Off, the giver is told that its list lost while the cluster goes by it
//!   (`ToldRight`).
//! - `applied`: every node goes by the list the log gives it, not by its peers' alone. Off, a
//!   node that stops once the log has the list leaves the others without it (`Converge`).
//! - `gate`: no list is given while more than one node does not go by the newest there is, the
//!   log's last among them (`unsettled` in cli.rs; here a node that goes by a list has settled).
//!   Told by the lists that nodes go by alone (`Some(false)`), a list that the log has and no node
//!   goes by yet stands in no one's way, and the next is given over it (`Overlap`). `None` is
//!   `place --force`, which every other config is.
//!
//! Invariants: no two lists of one version are ever committed or gone by (`OneList`), and with the
//! setting off at some nodes none of a version that the log gave (`LogKept`); a giver
//! told that its list was refused has not the log's last (`ToldRight`), and one told that it was
//! given has it in the log (`GivenKept`); and, with `gate`, a list is committed only once all nodes
//! but one went by the one it is made from (`Overlap`). Liveness (`Converge`): every node that is up ends on
//! the log's last list.
//!
//! The giver looks at the nodes' settings as it hands each its list. The command looks once: a node
//! it did not hear from may be back when it is handed the list, with the setting on
//! (spec/README.md, not verified).
//!
//! Bounds: three nodes that all vote, one down at a time and two stops in all; two givers, each
//! of one list and at most one answer lost. The nodes start on a list of version 1 given before
//! the log had any, with the setting off.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness};

const N: usize = 3;
const ALL: u8 = (1 << N) - 1;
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
    /// The nodes with the setting on.
    on: u8,
    giver: [Giver; 2],
    /// The lists of each version ever committed or gone by, a bit a giver (the checker's).
    seen: [u8; 4],
    bad: &'static str,
}

#[derive(Clone, Copy)]
struct ListLog {
    from: bool,
    one_mode: bool,
    again: bool,
    applied: bool,
    /// Whether the giver waits for the nodes (None: `--force`), and counts the log's last list.
    gate: Option<bool>,
    /// The nodes with the setting on, at the start, and whether it is turned at each of them.
    on: u8,
    turns: bool,
    /// Whether two lists of one version may not be, committed or not (`OneList`).
    strict: bool,
}

const RULES: ListLog = ListLog {
    from: true,
    one_mode: true,
    again: true,
    applied: true,
    gate: None,
    on: ALL,
    turns: false,
    strict: true,
};
/// One node with the setting off still.
const MIXED: ListLog = ListLog {
    on: 0b011,
    strict: false,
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
        self.seen[l.0 as usize] |= 1 << l.1;
        if self.two(l.0) && self.log.iter().any(|c| c.0 == l.0) {
            self.bad = "LogKept";
        }
    }

    /// Two lists of one version were given.
    fn two(&self, version: u8) -> bool {
        self.seen[version as usize].count_ones() > 1
    }

    fn is_on(&self, n: usize) -> bool {
        self.on & (1 << n) != 0
    }

    /// The last list that node `n`'s log gave it (`Placement`'s `logged`).
    fn logged(&self, n: usize) -> Option<List> {
        let given = &self.log[..self.applied[n] as usize];
        given.last().copied().filter(|_| self.is_on(n))
    }

    /// More than one node does not go by a list of this version or a newer.
    fn overlaps(&self, version: u8, of: impl Fn(usize) -> bool) -> bool {
        (0..N)
            .filter(|&n| !of(n) || self.goes[n].0 < version)
            .count()
            > 1
    }
}

impl ListLog {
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
                    let by = ups().map(|n| s.goes[n].0).max().unwrap_or(0);
                    let logged = ups().filter_map(|n| s.logged(n)).map(|l| l.0).max();
                    let from = by.max(logged.unwrap_or(0));
                    // Wait: too many have not settled (one that does not answer is one).
                    let newest = |log| if log { from } else { by };
                    if (self.gate).is_some_and(|log| s.overlaps(newest(log), |n| s.is_up(n))) {
                        continue;
                    }
                    to(
                        with(&|ns| ns.giver[g] = Giver::Asks { from, lost: false }),
                        fair,
                    );
                }
                Giver::Asks { from, lost } => {
                    let on = ups().filter(|&n| s.is_on(n)).count();
                    if self.one_mode && on != 0 && on != ups().count() {
                        // Refuse: some of them commit lists and some do not.
                        to(with(&|ns| ns.giver[g] = Giver::Told { given: false }), fair);
                        continue;
                    }
                    for n in ups() {
                        // Hand: a node that commits nothing takes the list itself.
                        if !s.is_on(n) {
                            to(with(&|ns| ns.go_by(n, mine(from))), 0);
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
                                if self.gate.is_some() && s.overlaps(from, |_| true) {
                                    ns.bad = "Overlap";
                                }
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
                    // (each node handed it answers for itself: the giver goes on to its end)
                    if on == 0 {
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
                to(with(&|ns| ns.applied[n] += 1), 1 << n);
            }
            // Go: by the last list its log gave it.
            if let Some(l) = s.logged(n).filter(|&l| self.applied && l > s.goes[n]) {
                to(with(&|ns| ns.go_by(n, l)), 1 << (N + n));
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
        // Turn: the setting at a node, once all are up and go by one list, and none is given.
        let idle = |g: &Giver| matches!(g, Giver::New | Giver::Told { .. });
        let one = s.goes.iter().all(|&l| l == s.goes[0] && l >= s.last());
        if self.turns && s.up == ALL && one && s.giver.iter().all(idle) {
            for n in (0..N).filter(|&n| (s.on ^ self.on) & (1 << n) == 0) {
                to(with(&|ns| ns.on ^= 1 << n), 0);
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
            on: self.on,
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
            // (with the setting off at a node, two handed out directly are as they always were)
            "" if self.strict && (0..4).any(|v| s.two(v)) => Err("OneList"),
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

const CASES: [Row; 11] = [
    ("list_log/MC_list_log", None, RULES),
    ("list_log/MC_list_log_mixed", None, MIXED),
    (
        "list_log/MC_list_log_turned_on",
        None,
        ListLog {
            on: 0,
            turns: true,
            ..MIXED
        },
    ),
    (
        "list_log/MC_list_log_turned_off",
        None,
        ListLog {
            on: ALL,
            turns: true,
            ..MIXED
        },
    ),
    (
        "list_log/MC_list_log_off",
        Some("OneList"),
        ListLog { on: 0, ..RULES },
    ),
    (
        "list_log/MC_list_log_any_version",
        Some("LogKept"),
        ListLog {
            from: false,
            ..RULES
        },
    ),
    (
        "list_log/MC_list_log_two_modes",
        Some("LogKept"),
        ListLog {
            one_mode: false,
            ..MIXED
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
    (
        "list_log/MC_list_log_settled",
        None,
        ListLog {
            gate: Some(true),
            ..RULES
        },
    ),
    (
        "list_log/MC_list_log_settled_by_lists",
        Some("Overlap"),
        ListLog {
            gate: Some(false),
            ..RULES
        },
    ),
];

fn run<const K: usize>() -> CheckResult {
    check_liveness(&CASES[K].2)
}

const RUNS: [fn() -> CheckResult; CASES.len()] = [
    run::<0>, run::<1>, run::<2>, run::<3>, run::<4>, run::<5>, run::<6>, run::<7>, run::<8>,
    run::<9>, run::<10>,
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
        assert_eq!(
            got,
            [
                554_580, 165_507, 1_074_906, 1_076_989, 414, 425, 433, 350, 93_438, 416_736, 1_420
            ]
        );
    }

    /// Why (mutants): less fairness, or an answer lost twice, changes no config's outcome or count.
    /// Each action that must happen is fair on its own, or `Converge` is asked of less than the
    /// nodes and givers do; and an answer is lost once at most while its node is up, as the bounds
    /// say.
    #[test]
    fn each_node_and_giver_is_fair_on_its_own_and_loses_one_answer() {
        let s = State {
            log: vec![(2, 1)],
            goes: [(2, 1), FIRST, FIRST],
            giver: [
                Giver::Asks {
                    from: 1,
                    lost: true,
                },
                Giver::New,
            ],
            ..RULES.init().remove(0)
        };
        let mut fair = 0;
        let mut each = |s: &State| {
            RULES.steps(s, |ns, bits| {
                let of = |changed: &dyn Fn(usize) -> bool, n| (0..n).find(|&i| changed(i));
                let want = if let Some(n) = of(&|n| ns.applied[n] != s.applied[n], N) {
                    1 << n
                } else if let Some(n) = of(&|n| ns.goes[n] != s.goes[n], N) {
                    1 << (N + n)
                } else if let Some(g) = of(&|g| ns.giver[g] != s.giver[g], 2) {
                    1 << (2 * N + g)
                } else {
                    0
                };
                assert_eq!(bits, want, "{s:?} to {ns:?}");
                fair |= bits;
            });
        };
        each(&s);
        // (a pull of node 0's too)
        each(&State {
            goes: [FIRST, (2, 1), FIRST],
            ..s.clone()
        });
        // (every node by its own log, none by a peer; and one that has gone by it goes no more)
        each(&State {
            goes: [FIRST; N],
            applied: [1; N],
            ..s.clone()
        });
        each(&State {
            goes: [(2, 1); N],
            applied: [1; N],
            ..s.clone()
        });
        assert_eq!(fair, (1 << RULES.num_fair_actions()) - 1);

        let held = |lost| State {
            giver: [
                Giver::Held {
                    from: 1,
                    at: 0,
                    lost,
                },
                Giver::New,
            ],
            ..s.clone()
        };
        let loses = |s: State| {
            let mut n = 0;
            RULES.steps(&s, |ns, _| {
                n += matches!(ns.giver[0], Giver::Asks { .. }) as u32
            });
            n
        };
        assert_eq!((loses(held(false)), loses(held(true))), (1, 0));
    }
}
