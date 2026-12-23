//! An append's holders, by node id (`Fanout`, `joint_met`, `crates/cluster/src/node/replicate.rs`;
//! `Ack::nodes`, `crates/wire/src/proto.rs`), in a cluster whose nodes have ids of 32 and over.
//!
//! The origin stores a batch and replicates it to the stream's other nodes. It counts each node
//! that confirms, once, and acknowledges the append once `copies` of them hold the batch and,
//! while the list of nodes changes, `need` of the stream's nodes by each list
//! (`Node::joint`, Placement rule `joint_ack`). The acknowledgement names the holders, and a
//! door tells them to a client in the layout its hello reads (`acks_for`): by id from peer
//! protocol 12, a bit for each id below 32 before it. An owner counts what its nodes took the
//! same way: `need` of each list their answers name (`owner::decide::of_list`), told by id where
//! a list has one past 31 (`proto::node_lists`).
//!
//! Invariants:
//! - `JointHeld`: an acknowledged batch is held by `need` of the stream's nodes by each list, so
//!   whichever list a reader or an owner goes by reaches it.
//! - `CopiesHeld`: as many nodes hold it as the acknowledgement says, and at least `copies`.
//! - `NamedHolds`: every node an acknowledgement names holds it, in either layout.
//! - `EveryHolderNamed`: the ids of an acknowledgement are all the holders it counts.
//! - `Acknowledged`: a batch every node confirmed is acknowledged.
//!
//! Its rules, each what was so before peer protocol 12 where it is not `Ids::List`:
//! - `counted`: how the origin counts the lists' nodes. `Ids::Wrap` is a `u32` mask filled by
//!   `1 << id`, which wraps in a release build: node 34 is node 2's bit, and node 2's copy
//!   passes for one on the other list (`JointHeld`). `Ids::Omit` is a mask that leaves out an
//!   id of 32 and over (`mask()`): those nodes never count (`Acknowledged`).
//! - `named`: how the acknowledgement names them. Wrapped, it names nodes that hold nothing
//!   (`NamedHolds`); omitted, it names fewer than it counts (`EveryHolderNamed`), which is why
//!   the layout before protocol 12 is only for the clients that read no other.
//!
//! Abstracted: each node is a failure domain of its own, and no disk is lost (Replication,
//! `mesh_a`, covers both).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// The cluster's nodes; the first is the origin. 34 and 35 wrap to 2 and 3.
const IDS: [u32; 4] = [1, 2, 34, 35];

#[derive(Clone, Copy, PartialEq)]
enum Ids {
    List,
    Wrap,
    Omit,
}

impl Ids {
    /// The nodes (bit i: `IDS[i]`) as this names them: a bit an id.
    fn of(self, nodes: u8) -> u64 {
        let ids = (0..IDS.len())
            .filter(|i| nodes & 1 << i != 0)
            .map(|i| IDS[i]);
        ids.fold(0, |m, id| match self {
            Ids::List => m | 1 << id,
            Ids::Wrap => m | 1 << (id % 32),
            Ids::Omit if id < 32 => m | 1 << id,
            Ids::Omit => m,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// Bit i: node `IDS[i]` holds the batch; its confirm is on its way; the origin has it.
    held: u8,
    sent: u8,
    confirmed: u8,
    /// The acknowledgement: the copies it says, the ids it names (a bit an id).
    ack: Option<(u8, u64)>,
}

struct Holders {
    counted: Ids,
    named: Ids,
    copies: u8,
    /// Each list's nodes of the stream (bit i: `IDS[i]`), and how many of each must confirm.
    lists: &'static [u8],
    need: u32,
}

impl Holders {
    /// `Fanout::try_quorum`.
    fn quorum(&self, s: &State) -> bool {
        let nodes = self.counted.of(s.confirmed);
        let met = |&l: &u8| (nodes & self.counted.of(l)).count_ones() >= self.need;
        s.confirmed.count_ones() >= self.copies as u32
            && s.confirmed & 1 != 0
            && self.lists.iter().all(met)
    }
}

impl Model for Holders {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            held: 0,
            sent: 0,
            confirmed: 0,
            ack: None,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for i in 0..IDS.len() {
            let bit = 1 << i;
            // Store(i), and again at a retry or a resend: the node answers each
            if s.sent & bit == 0 {
                out.push(State {
                    held: s.held | bit,
                    sent: s.sent | bit,
                    ..*s
                });
            } else {
                // Lose(i): its answer; Confirm(i): `Fanout::on_local`, `on_remote`
                let gone = State {
                    sent: s.sent & !bit,
                    ..*s
                };
                out.push(gone);
                let mut ns = gone;
                ns.confirmed |= bit;
                if ns.ack.is_none() && self.quorum(&ns) {
                    let copies = ns.confirmed.count_ones() as u8;
                    ns.ack = Some((copies, self.named.of(ns.confirmed)));
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        let Some((copies, named)) = s.ack else {
            let all = s.confirmed.count_ones() as usize == IDS.len();
            return if all { Err("Acknowledged") } else { Ok(()) };
        };
        let held = Ids::List.of(s.held);
        if (self.lists.iter()).any(|l| (s.held & l).count_ones() < self.need) {
            return Err("JointHeld");
        }
        if copies < self.copies || s.held.count_ones() < copies as u32 {
            return Err("CopiesHeld");
        }
        // (the layout before protocol 12 names the ones of these below 32: `Ack::put_mask`)
        if named & !held != 0 {
            return Err("NamedHolds");
        }
        if named.count_ones() != copies as u32 {
            return Err("EveryHolderNamed");
        }
        Ok(())
    }
}

/// The stream's nodes by the list before a change and by the one after: 1 and 2, then 34 and 35.
const MOVED: &[u8] = &[0b0011, 0b1100];

fn run(counted: Ids, named: Ids, lists: &'static [u8], copies: u8, need: u32) -> CheckResult {
    check_safety(&Holders {
        counted,
        named,
        copies,
        lists,
        need,
    })
}

pub fn cases() -> Vec<Case> {
    use Ids::*;
    let case = |name, expect, run| Case {
        name,
        spec: "Holders",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("holders/MC_holders", None, || run(List, List, &[], 3, 0)),
        case("holders/MC_holders_moved", None, || {
            run(List, List, MOVED, 2, 1)
        }),
        case("holders/MC_holders_moved_all", None, || {
            run(List, List, MOVED, 3, 2)
        }),
        case("holders/MC_holders_mask_wraps", Some("JointHeld"), || {
            run(Wrap, List, MOVED, 2, 1)
        }),
        case(
            "holders/MC_holders_mask_omits",
            Some("Acknowledged"),
            || run(Omit, List, MOVED, 2, 1),
        ),
        case("holders/MC_holders_ack_wraps", Some("NamedHolds"), || {
            run(List, Wrap, &[], 2, 0)
        }),
        case(
            "holders/MC_holders_ack_omits",
            Some("EveryHolderNamed"),
            || run(List, Omit, &[], 2, 0),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The holding cases pinned to the states they reach: a step left out breaks no invariant,
    /// and reaches fewer.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let reached = [
            ("holders/MC_holders", 673),
            ("holders/MC_holders_moved", 801),
            ("holders/MC_holders_moved_all", 625),
        ];
        for c in cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if let Some((_, n)) = reached.iter().find(|(name, _)| *name == c.name) {
                assert_eq!(r.distinct, *n, "{}", c.name);
            }
        }
    }

    /// Each invariant says what it is for: a state that breaks it alone.
    #[test]
    fn each_invariant_refuses_its_own_state() {
        let m = Holders {
            counted: Ids::List,
            named: Ids::List,
            copies: 2,
            lists: MOVED,
            need: 1,
        };
        let said = |held, ack| {
            let s = State {
                held,
                sent: 0,
                confirmed: 0,
                ack,
            };
            m.check_inv(&s, true)
        };
        let of = |nodes| Ids::List.of(nodes);
        assert_eq!(said(0b0101, Some((2, of(0b0101)))), Ok(()));
        assert_eq!(said(0b0011, Some((2, of(0b0011)))), Err("JointHeld"));
        assert_eq!(said(0b0101, Some((1, of(0b0001)))), Err("CopiesHeld"));
        assert_eq!(said(0b0101, Some((3, of(0b0101)))), Err("CopiesHeld"));
        assert_eq!(said(0b0101, Some((2, of(0b0110)))), Err("NamedHolds"));
        assert_eq!(said(0b0101, Some((2, of(0b0001)))), Err("EveryHolderNamed"));
        // (34 is 2's bit in a mask of 32, once; past it, none)
        assert_eq!(Ids::Wrap.of(0b0110), 1 << 2);
        assert_eq!(Ids::Omit.of(0b0110), 1 << 2);
    }
}
