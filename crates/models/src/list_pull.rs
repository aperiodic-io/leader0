//! How a list of nodes spreads (`NodeOf::ask_list`, `crates/cluster/src/node/lists.rs`): each node asks
//! each peer, every repair pass, for the list it goes by, and goes by the newest it hears. The
//! ask names the list the asker goes by (`Control::Placement`'s `have`), and a peer that goes by
//! that very list says so (`ControlResp::PlacementSame`) in place of sending it back. A node of
//! the release before names none, and answers every ask with its list.
//!
//! What a node does with an answer is two things, and each has an invariant:
//! - it goes by the peer's list if it is newer. `Missed`: after an answer, the asker goes by a
//!   list older than the one the peer had when it answered.
//! - it notes what the peer goes by (`Node::heard_list`, `peers_go_by`, `probe`), which lets it
//!   settle and lets a leader replace a node. `Overheard`: it holds a peer to go by a newer
//!   list than the peer does.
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
//!
//! One node asks two peers, an ask to each in flight at once; whatever else moves a node's list
//! forward (the operator, a peer's own asks) is Place. Abstracted: whether a peer settled and
//! whom it waits for ride on both answers alike.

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
    /// Answered: the list named, the one the peer had, and whether it said "the same".
    Said(Option<u8>, u8, bool),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The list each node goes by.
    list: [u8; NODES],
    /// The ask to each peer (node `i + 1`), and what the asker holds the peer to go by.
    ask: [Ask; PEERS],
    heard: [Option<u8>; PEERS],
}

struct ListPull {
    version: bool,
    addrs: bool,
    asked: bool,
    /// Nodes of the release before (a bit each).
    old: u8,
}

impl ListPull {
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
            ask: [Ask::Idle; PEERS],
            heard: [None; PEERS],
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Place(n, l): a newer list reaches the node (`Node::adopt_list`)
        for n in 0..NODES {
            for l in s.list[n] + 1..LISTS.len() as u8 {
                let mut ns = *s;
                ns.list[n] = l;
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
                    ns.ask[p] = Ask::Said(have, theirs, same);
                    out.push(ns);
                    // Lost(p): no answer in time (`heard_list` forgets what it heard)
                    ns.ask[p] = Ask::Idle;
                    ns.heard[p] = None;
                    out.push(ns);
                }
                // Hear(p): the answer comes
                Ask::Said(have, theirs, same) => {
                    let it = self.read(have, theirs, same, s.list[0]);
                    ns.heard[p] = Some(it);
                    ns.list[0] = s.list[0].max(it);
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
            if let (Ask::Said(_, theirs, _), Ask::Idle) = (prev.ask[p], next.ask[p])
                && next.list[0] < theirs
            {
                return Err("Missed");
            }
        }
        Ok(())
    }
}

fn run(version: bool, addrs: bool, asked: bool, old: u8) -> CheckResult {
    check_safety(&ListPull {
        version,
        addrs,
        asked,
        old,
    })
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
        case("list_pull/MC_list_pull", None, || run(true, true, true, 0)),
        // a rolling upgrade: a peer of the release before, then the asker
        case("list_pull/MC_list_pull_mixed", None, || {
            run(true, true, true, 0b100)
        }),
        case("list_pull/MC_list_pull_old_asker", None, || {
            run(true, true, true, 0b001)
        }),
        case("list_pull/MC_list_pull_hash_alone", Some("Missed"), || {
            run(false, true, true, 0)
        }),
        case("list_pull/MC_list_pull_no_addrs", Some("Missed"), || {
            run(true, false, true, 0)
        }),
        case("list_pull/MC_list_pull_current", Some("Overheard"), || {
            run(true, true, false, 0)
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(distinct, [48_697, 48_697, 9_989, 465, 773, 1_670]);
    }

    /// A peer of the release before sends its list to an ask that names the very one it has.
    #[test]
    fn an_old_peer_never_says_the_same() {
        for (old, p, same) in [(0b010, 0, false), (0b100, 1, false), (0, 1, true)] {
            let m = ListPull {
                version: true,
                addrs: true,
                asked: true,
                old,
            };
            let mut s = m.init()[0];
            s.ask[p] = Ask::Sent(Some(0));
            let (mut want, mut next) = (s, vec![]);
            want.ask[p] = Ask::Said(Some(0), 0, same);
            m.next(&s, &mut next);
            assert!(next.contains(&want), "old {old:#b}, peer {p}");
        }
    }
}
