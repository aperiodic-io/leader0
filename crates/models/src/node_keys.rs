//! A key for each node (`LocalNode::authenticate`, `crates/node/src/node/rpc.rs`; the list's
//! `Rules::keys`). A peer said which node it is and showed the cluster's one token, so a machine
//! that was taken could speak as any node until the whole cluster had another token. With keys, a
//! node signs its hello, and the list of nodes says which public key is whose. A key taken out of
//! the list is revoked.
//!
//! Three nodes. Node 2 is taken: it holds the cluster's token, its own key, and every hello the
//! others signed to dial it. List 1 has all three. In list 2 node 1 left, and still hands its
//! streams off, and node 2's key is revoked, whether or not the operator also took it out of the
//! nodes. Each node hears of list 2 at its own time.
//!
//! Invariants:
//! - `NotAnother`: no connection of node 2 is taken for another node's.
//! - `RevokedOut`: a node that heard of list 2 serves node 2 nothing. (One that did not hear of it
//!   yet may: the list reaches it within a repair pass, if it reaches any node that has it.)
//! - `RevokedUnheard`: nor does it send node 2 anything, or take its answer: one would count its
//!   ack for a copy, hand it the peers' token, or take from it a newer list that has its key.
//! - `LeaverServed`: node 1's own hello is taken by node 0 whichever list either goes by, or its
//!   streams would stay on it alone.
//!
//! Its rules, a switch each:
//! - `names_target`: what is signed names the node dialled. Off: node 2 passes on a hello it was
//!   sent (`NotAnother`).
//! - `of_id`: a hello is checked with the key of the id it says. Off (with any listed key): node 2
//!   signs another's id with its own (`NotAnother`).
//! - `required`: an id with no key in the list is refused (`NodeConfig::require_node_keys`). Off,
//!   the change-over: the cluster's token makes a peer of the revoked node (`RevokedOut`).
//! - `closes`: a new list closes the connections whose hello it refuses. Off: one opened before is
//!   served for as long as it lasts (`RevokedOut`).
//! - `asks`: a node asks nothing of a peer whose key its list does not have. `answers`: nor takes
//!   what such a one answers to an ask sent before. Off, either: `RevokedUnheard`.
//! - `apart`: the list's keys are apart from its nodes. Off: a node taken out of the list is
//!   refused as a revoked one is (`LeaverServed`).
//!
//! Abstracted: a signature is not forged. The clients' token, which a node's config has too and
//! which gives lists: whoever took a node holds it until the operator changes it, and a node is
//! trusted with the lists it passes on until its key is revoked (docs/ARCHITECTURE.md).

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const LEAVER: usize = 1;
const TAKEN: usize = 2;

/// A hello as signed: by whose key, for which id, to which node. None: the token alone.
type Signed = Option<(usize, usize, usize)>;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The nodes that go by list 2.
    heard: [bool; NODES],
    /// The nodes whose hello to node 2 it holds.
    kept: [bool; NODES],
    /// The nodes that wait for node 2's answer.
    asking: [bool; NODES],
    /// Node 2's connections open at each node, by the id it said there and whether it signed the
    /// hello, passed one on, or showed the token.
    open: [[[bool; 3]; NODES]; NODES],
    /// A node that goes by list 2 served one.
    served: bool,
    /// One sent node 2 something, or took its answer.
    listened: bool,
}

#[derive(Clone, Copy)]
struct NodeKeys {
    names_target: bool,
    of_id: bool,
    required: bool,
    closes: bool,
    asks: bool,
    answers: bool,
    apart: bool,
}

const ALL: NodeKeys = NodeKeys {
    names_target: true,
    of_id: true,
    required: true,
    closes: true,
    asks: true,
    answers: true,
    apart: true,
};

impl NodeKeys {
    /// Whether the list `n` goes by has a key of `id`.
    fn has_key(&self, s: &State, n: usize, id: usize) -> bool {
        match s.heard[n] {
            false => true,
            true => id == 0 || (id == LEAVER && self.apart),
        }
    }

    /// `authenticate` at `n`: whether a hello that says `id` is taken.
    fn takes(&self, s: &State, n: usize, id: usize, signed: Signed) -> bool {
        if id == n {
            return false;
        }
        if !self.has_key(s, n, id) && self.of_id {
            return !self.required;
        }
        let Some((key, said, to)) = signed else {
            return false;
        };
        let by = match self.of_id {
            true => key == id && said == id,
            false => self.has_key(s, n, key),
        };
        by && (!self.names_target || to == n)
    }

    /// The hello node 2 opens a connection to `n` with: signed by it, passed on, or unsigned.
    fn hello(&self, n: usize, id: usize, way: usize) -> Signed {
        match way {
            0 => Some((TAKEN, id, n)),
            1 => Some((id, id, TAKEN)),
            _ => None,
        }
    }
}

impl Model for NodeKeys {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..TAKEN {
            // Ask(n, 2): `peer_client`, dialling it with a signed hello
            if !s.asking[n] && (!s.heard[n] || !self.asks) {
                let mut ns = *s;
                (ns.kept[n], ns.asking[n]) = (true, true);
                ns.listened |= s.heard[n];
                out.push(ns);
            }
            // Answer(2, n): `peer_raw_within`
            if s.asking[n] {
                let mut ns = *s;
                ns.asking[n] = false;
                ns.listened |= s.heard[n] && !self.answers;
                out.push(ns);
            }
            // Hear(n)
            if !s.heard[n] {
                let mut ns = *s;
                ns.heard[n] = true;
                if self.closes {
                    for id in 0..NODES {
                        for way in 0..3 {
                            ns.open[n][id][way] &= self.takes(&ns, n, id, self.hello(n, id, way));
                        }
                    }
                }
                out.push(ns);
            }
            for id in 0..NODES {
                for way in 0..3 {
                    // Hello(2 at n, saying id)
                    let has = way != 1 || (id != TAKEN && s.kept[id]);
                    let open = s.open[n][id][way];
                    if has && !open && self.takes(s, n, id, self.hello(n, id, way)) {
                        let mut ns = *s;
                        ns.open[n][id][way] = true;
                        out.push(ns);
                    }
                    // Serve
                    if open && s.heard[n] && !s.served {
                        out.push(State { served: true, ..*s });
                    }
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        // (the change-over makes no promise of who a peer is, nor does it once a key is gone)
        let open = s
            .open
            .iter()
            .any(|at| (0..TAKEN).any(|id| at[id].contains(&true)));
        if open {
            return Err("NotAnother");
        }
        if s.served {
            return Err("RevokedOut");
        }
        if s.listened {
            return Err("RevokedUnheard");
        }
        if !self.takes(s, 0, LEAVER, Some((LEAVER, LEAVER, 0))) {
            return Err("LeaverServed");
        }
        Ok(())
    }
}

fn run(m: NodeKeys) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "NodeKeys",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("node_keys/MC_node_keys", None, || run(ALL)),
        case(
            "node_keys/MC_node_keys_any_target",
            Some("NotAnother"),
            || {
                run(NodeKeys {
                    names_target: false,
                    ..ALL
                })
            },
        ),
        case("node_keys/MC_node_keys_any_key", Some("NotAnother"), || {
            run(NodeKeys {
                of_id: false,
                ..ALL
            })
        }),
        case(
            "node_keys/MC_node_keys_change_over",
            Some("RevokedOut"),
            || {
                run(NodeKeys {
                    required: false,
                    ..ALL
                })
            },
        ),
        case(
            "node_keys/MC_node_keys_kept_open",
            Some("RevokedOut"),
            || {
                run(NodeKeys {
                    closes: false,
                    ..ALL
                })
            },
        ),
        case(
            "node_keys/MC_node_keys_still_asked",
            Some("RevokedUnheard"),
            || run(NodeKeys { asks: false, ..ALL }),
        ),
        case(
            "node_keys/MC_node_keys_answer_taken",
            Some("RevokedUnheard"),
            || {
                run(NodeKeys {
                    answers: false,
                    ..ALL
                })
            },
        ),
        case(
            "node_keys/MC_node_keys_of_nodes",
            Some("LeaverServed"),
            || {
                run(NodeKeys {
                    apart: false,
                    ..ALL
                })
            },
        ),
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
        assert_eq!(distinct, [81, 44, 21, 109, 87, 39, 55, 13]);
    }
}
