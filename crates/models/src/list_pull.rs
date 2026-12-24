//! How a list of nodes spreads (`NodeOf::ask_list`, `crates/cluster/src/node/lists.rs`): each node asks
//! each peer, every repair pass, for the list it goes by, and goes by the newest it hears. The
//! ask names the list the asker goes by (`Control::Placement`'s `have`), and a peer that goes by
//! that very list says so (`ControlResp::PlacementSame`) in place of sending it back. A node of
//! the release before names none, and answers every ask with its list.
//!
//! What a node does with an answer is three things, and each has an invariant:
//! - it goes by the peer's list if it is newer. `Missed`: after an answer, the asker goes by a
//!   list older than the one the peer had when it answered.
//! - it notes what the peer goes by (`Node::heard_list`, `peers_go_by`, `probe`), which lets it
//!   settle and lets a leader replace a node. `Overheard`: it holds a peer to go by a newer
//!   list than the peer does.
//! - it learns the list before its own, if it was given its own without (`Node::learn_before`), as
//!   it may have skipped that one. `Unlearned`: after an answer of a peer on the asker's list, it
//!   knows of an older list before that one than the peer does. `Mislaid`: a node says an older
//!   list was before its own than the one it left for it.
//!
//! Its rules, a switch each:
//! - `version`: the key an ask names has the list's version. Off (its hash alone): a newer list
//!   of the same nodes, placing the same way, is taken for the asker's own (`Missed`).
//! - `addrs`: the key covers the nodes' addresses (`ask_key`; `list_key`, which two nodes'
//!   configs are compared by, leaves them out). Off: of two lists an operator gave one version,
//!   the one with a node's new address is missed (`Missed`).
//! - `asked`: "the same" means the list the ask named. Off (the one the asker goes by as the
//!   answer comes): an asker that took a newer list meanwhile holds the peer to go by that one
//!   (`Overheard`), and settles without it.
//! - `before`: "the same" brings the list before the peer's. Off: the asker settles without that
//!   list's nodes (`Unlearned`; OwnedConfig's `skip_learns` is lost with it). It is one answer: an
//!   asker told of that list and left to ask for it would lose it with a peer that stops between.
//! - `newest`: of the list before that comes with a list, the one a node leaves for it and the one
//!   before that, it keeps the newest (`Node::adopt_after`). Off (what came, else the one it
//!   leaves): what a peer that skipped one says stands in for it (`Mislaid`).
//!
//! One node asks two peers, an ask to each in flight at once; whatever else moves a node's list
//! forward (the operator, a peer's own asks) is Place, with the list before or, from a node or a
//! command of the release before, without. Abstracted: whether a peer settled and whom it waits for
//! ride on both answers alike; that a peer leaves out a list before that the asker has (`last`),
//! or any once the asker settled; and one that an empty asker did not miss (`Node::missed`).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Node 0 asks; the others are its peers.
const NODES: usize = 3;
const PEERS: usize = NODES - 1;
/// The lists an operator gives, oldest first by `rank`: (version, nodes and rules, addresses).
/// The second is the first at a new version; the third is of the second's version, with a
/// node's address changed; the fourth has other nodes.
const LISTS: [(u8, u8, u8); 4] = [(1, 0, 0), (2, 0, 0), (2, 0, 1), (3, 1, 1)];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Ask {
    Idle,
    /// On its way, naming a list (None: a node of the release before).
    Sent(Option<u8>),
    /// Answered: the list named, the one the peer had, whether it said "the same", and the list
    /// before that the peer knew of.
    Said(Option<u8>, u8, bool, Option<u8>),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The list each node goes by.
    list: [u8; NODES],
    /// The newest list before that one it knows of (`Members::before`).
    before: [Option<u8>; NODES],
    /// The ask to each peer (node `i + 1`), and what the asker holds the peer to go by.
    ask: [Ask; PEERS],
    heard: [Option<u8>; PEERS],
}

struct ListPull {
    version: bool,
    addrs: bool,
    asked: bool,
    before: bool,
    newest: bool,
    /// Nodes of the release before (a bit each).
    old: u8,
}

/// Whether list `b` may be the one before `l`: of an older version.
fn is_before(b: u8, l: u8) -> bool {
    LISTS[b as usize].0 < LISTS[l as usize].0
}

impl ListPull {
    /// Node `n` goes by the newer list `l`, given with the list before (`Node::adopt_after`). A
    /// node of the release before keeps none.
    fn take(&self, s: &mut State, n: usize, l: u8, before: Option<u8>) {
        let known = match self.newest {
            true => s.before[n].max(before),
            false => before,
        };
        let left = (self.newest || before.is_none()).then_some(s.list[n]);
        let known = [known, left].map(|b| b.filter(|&b| is_before(b, l)));
        s.before[n] = (known[0].max(known[1])).filter(|_| self.old & (1 << n) == 0);
        s.list[n] = l;
    }

    fn same(&self, a: u8, b: u8) -> bool {
        let (a, b) = (LISTS[a as usize], LISTS[b as usize]);
        (!self.version || a.0 == b.0) && a.1 == b.1 && (!self.addrs || a.2 == b.2)
    }

    /// The list an answer stands for, to an asker that goes by `mine` as it comes.
    fn read(&self, have: Option<u8>, theirs: u8, same: bool, mine: u8) -> u8 {
        match have {
            Some(have) if same => match self.asked {
                true => have,
                false => mine,
            },
            _ => theirs,
        }
    }
}

impl Model for ListPull {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            list: [0; NODES],
            before: [None; NODES],
            ask: [Ask::Idle; PEERS],
            heard: [None; PEERS],
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Place(n, l): a newer list reaches the node (`Node::adopt_list`)
        for n in 0..NODES {
            for l in s.list[n] + 1..LISTS.len() as u8 {
                let mut ns = *s;
                self.take(&mut ns, n, l, None);
                out.push(ns);
                let mut ns = *s;
                self.take(&mut ns, n, l, (0..l).rev().find(|&b| is_before(b, l)));
                out.push(ns);
            }
        }
        for p in 0..PEERS {
            let mut ns = *s;
            match s.ask[p] {
                // Ask(p): `ask_list`
                Ask::Idle => {
                    let have = (self.old & 1 == 0).then_some(s.list[0]);
                    ns.ask[p] = Ask::Sent(have);
                    out.push(ns);
                }
                // Answer(p): `control_cluster`'s Placement, by the list it goes by now
                Ask::Sent(have) => {
                    let theirs = s.list[p + 1];
                    let knows = self.old & (2 << p) == 0;
                    let same = knows && have.is_some_and(|h| self.same(h, theirs));
                    ns.ask[p] = Ask::Said(have, theirs, same, s.before[p + 1]);
                    out.push(ns);
                    // Lost(p): no answer in time (`heard_list` forgets what it heard)
                    ns.ask[p] = Ask::Idle;
                    ns.heard[p] = None;
                    out.push(ns);
                }
                // Hear(p): the answer comes
                Ask::Said(have, theirs, same, before) => {
                    let it = self.read(have, theirs, same, s.list[0]);
                    let before = before.filter(|_| !same || self.before);
                    ns.heard[p] = Some(it);
                    if it > s.list[0] {
                        self.take(&mut ns, 0, it, before);
                    } else if it == s.list[0] && self.old & 1 == 0 {
                        // (`Node::learn_before`)
                        ns.before[0] = s.before[0].max(before.filter(|&b| is_before(b, it)));
                    }
                    ns.ask[p] = Ask::Idle;
                    out.push(ns);
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        let over = |p: usize| s.heard[p].is_some_and(|l| l > s.list[p + 1]);
        match (0..PEERS).any(over) {
            true => Err("Overheard"),
            false => Ok(()),
        }
    }

    fn check_step(&self, prev: &State, next: &State) -> Result<(), &'static str> {
        for p in 0..PEERS {
            let (Ask::Said(_, theirs, _, before), Ask::Idle) = (prev.ask[p], next.ask[p]) else {
                continue;
            };
            if next.list[0] < theirs {
                return Err("Missed");
            }
            let before = before.filter(|&b| is_before(b, theirs));
            if self.old & 1 == 0 && next.list[0] == theirs && next.before[0] < before {
                return Err("Unlearned");
            }
        }
        for n in (0..NODES).filter(|n| self.old & (1 << n) == 0) {
            let (left, l) = (prev.list[n], next.list[n]);
            if is_before(left, l) && next.before[n] < Some(left) {
                return Err("Mislaid");
            }
        }
        Ok(())
    }
}

/// Every rule on.
const ALL: ListPull = ListPull {
    version: true,
    addrs: true,
    asked: true,
    before: true,
    newest: true,
    old: 0,
};

fn run(m: ListPull) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "ListPull",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("list_pull/MC_list_pull", None, || run(ALL)),
        // a rolling upgrade: a peer of the release before, then the asker
        case("list_pull/MC_list_pull_mixed", None, || {
            run(ListPull { old: 0b100, ..ALL })
        }),
        case("list_pull/MC_list_pull_old_asker", None, || {
            run(ListPull { old: 0b001, ..ALL })
        }),
        // (it breaks `Missed` too, `the_hash_alone_misses_a_list`: the search names the first)
        case(
            "list_pull/MC_list_pull_hash_alone",
            Some("Overheard"),
            || {
                run(ListPull {
                    version: false,
                    ..ALL
                })
            },
        ),
        case("list_pull/MC_list_pull_no_addrs", Some("Missed"), || {
            run(ListPull {
                addrs: false,
                ..ALL
            })
        }),
        case("list_pull/MC_list_pull_current", Some("Overheard"), || {
            run(ListPull {
                asked: false,
                ..ALL
            })
        }),
        case(
            "list_pull/MC_list_pull_same_alone",
            Some("Unlearned"),
            || {
                run(ListPull {
                    before: false,
                    ..ALL
                })
            },
        ),
        case(
            "list_pull/MC_list_pull_before_given",
            Some("Mislaid"),
            || {
                run(ListPull {
                    newest: false,
                    ..ALL
                })
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: `MC_list_pull_hash_alone` is there for a list missed, and names the one heard too
    /// new, which it meets first.
    #[test]
    fn the_hash_alone_misses_a_list() {
        let misses = |m| check_safety(&crate::checker::Only(m, "Missed")).violated;
        let hash_alone = ListPull {
            version: false,
            ..ALL
        };
        assert_eq!(misses(hash_alone), Some("Missed"));
        assert_eq!(misses(ALL), None);
    }

    /// The design holds and each rule is needed, each over as many states as its steps make: a
    /// step or an invariant that changes changes a count.
    #[test]
    fn every_case_ends_as_it_should_over_so_many_states() {
        let of = |c: &Case| {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            r.distinct
        };
        let distinct: Vec<usize> = cases().iter().filter(|c| !c.nightly).map(of).collect();
        assert_eq!(distinct, [150_395, 103_490, 21_141, 5, 6, 5, 6, 6]);
    }

    /// A peer of the release before sends its list to an ask that names the very one it has.
    #[test]
    fn an_old_peer_never_says_the_same() {
        for (old, p, same) in [(0b010, 0, false), (0b100, 1, false), (0, 1, true)] {
            let m = ListPull { old, ..ALL };
            let mut s = m.init()[0];
            s.ask[p] = Ask::Sent(Some(0));
            let (mut want, mut next) = (s, vec![]);
            want.ask[p] = Ask::Said(Some(0), 0, same, None);
            m.next(&s, &mut next);
            assert!(next.contains(&want), "old {old:#b}, peer {p}");
        }
    }
}
