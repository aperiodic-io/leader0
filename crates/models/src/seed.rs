//! The nodes' dedup seed: a node drops an event whose dedup id's digest it saw within the
//! window, and a digest seeded by something public (the stream's name) lets a producer craft two
//! ids of one digest, the second dropped as a duplicate of the first. Each node seeds its digests
//! by a secret of its own, drawn at its start and held in memory alone (`dedup::secret`).
//!
//! Actions: `Send` (a producer appends an event of id `K`, `X` or `Y` to a node: `LocalNode::
//! begin_local` checks the window by `digests`, and the batch's other node records the ids it
//! kept, `Node::replicate`), `Crash`, `Restart` (a new secret, and the window rebuilt from the
//! log: `LocalNode::open`).
//!
//! Ids: `K` an honest producer's, sent twice (a retry); `X` and `Y` two ids a producer crafted to
//! have one digest under the public seed, and two under a secret one.
//!
//! Invariants:
//! - `NoWrongDrop`: no event is dropped as a duplicate of an id never stored.
//! - `OnceStored`: a retry of `K` within the window is stored once, through a crash, a restart
//!   (a new secret) and a failover to the other node (another secret).
//!
//! Its rules, a switch each:
//! - `secret`: the seed is a secret (`dedup::secret`, drawn at random). Off: the stream's name,
//!   as before an earlier change, and `X` drops `Y` (`NoWrongDrop`).
//! - `local`: a replica records a batch's ids by its own digests of the batch's keys
//!   (`digests` on the replica, `Node::replicate`; a repair's alike). Off: it records the
//!   origin's digests, by the origin's secret, and a retry failed over to it is stored again
//!   (`OnceStored`).
//! - `rebuild`: a node rebuilds its window from its log at start, by its new secret
//!   (`LocalNode::open`). Off: its window is lost with its memory, and a retry after a restart is
//!   stored again (`OnceStored`).
//!
//! The model's node drops against every id it holds, as the code did before `drop_acked_only`
//! (`Claim::Acked` in mesh_a.rs). Since, a replica and a repair hold no ids and only a node alone
//! rebuilds its window, so `local` has no code any more and `rebuild` is the one-node binary's.
//!
//! What is not a rule: one seed on every node. No digest leaves its node, so each node's may be
//! its own, and a new one at every start. Not modelled: a chance collision on one node and not
//! on another (n / 2^64 at random ids), which drops the event on that node alone.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 2;
const PUBLIC: u8 = 0;
const K: usize = 0;
const X: usize = 1;
const Y: usize = 2;
/// Sends of each id at most: `K` twice.
const SENDS: [u8; 3] = [2, 1, 1];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    up: [bool; NODES],
    /// Each node's seed now (`PUBLIC`, or a secret: 1, 2, and 3 for a node restarted).
    seed: [u8; NODES],
    /// Each node's window: the digests it holds (bit `digest`).
    window: [u16; NODES],
    /// Each node's log: the ids of the events it holds (bit per id).
    log: [u8; NODES],
    stored: [u8; 3],
    sent: [u8; 3],
    crashed: bool,
    wrong: bool,
}

/// An id's digest under a seed: `X` and `Y` are one under the public seed.
fn digest(seed: u8, id: usize) -> u8 {
    let class = if id == Y && seed == PUBLIC { X } else { id };
    seed * 3 + class as u8
}

fn window_of(log: u8, seed: u8) -> u16 {
    (0..3)
        .filter(|&id| log & 1 << id != 0)
        .fold(0, |w, id| w | 1 << digest(seed, id))
}

struct Seed {
    secret: bool,
    local: bool,
    rebuild: bool,
}

impl Model for Seed {
    type State = State;

    fn init(&self) -> Vec<State> {
        let seed = |n: u8| if self.secret { n } else { PUBLIC };
        vec![State {
            up: [true; NODES],
            seed: [seed(1), seed(2)],
            window: [0; NODES],
            log: [0; NODES],
            stored: [0; 3],
            sent: [0; 3],
            crashed: false,
            wrong: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..NODES {
            if !s.up[n] {
                // Restart: a new secret, and the window rebuilt by it
                let mut ns = *s;
                ns.up[n] = true;
                ns.seed[n] = if self.secret { 3 } else { PUBLIC };
                ns.window[n] = match self.rebuild {
                    true => window_of(s.log[n], ns.seed[n]),
                    false => 0,
                };
                out.push(ns);
                continue;
            }
            // Crash: what is in memory goes
            if !s.crashed {
                let mut ns = *s;
                (ns.up[n], ns.window[n], ns.crashed) = (false, 0, true);
                out.push(ns);
            }
            // Send
            for id in [K, X, Y] {
                if s.sent[id] >= SENDS[id] {
                    continue;
                }
                let mut ns = *s;
                ns.sent[id] += 1;
                let d = digest(s.seed[n], id);
                if s.window[n] & 1 << d != 0 {
                    ns.wrong |= s.stored[id] == 0;
                } else {
                    ns.stored[id] += 1;
                    for m in 0..NODES {
                        // (a node down meanwhile gets the event by repair before it serves)
                        ns.log[m] |= 1 << id;
                        if s.up[m] {
                            let theirs = if self.local { digest(s.seed[m], id) } else { d };
                            ns.window[m] |= 1 << theirs;
                        }
                    }
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.wrong {
            return Err("NoWrongDrop");
        }
        if s.stored[K] > 1 {
            return Err("OnceStored");
        }
        Ok(())
    }
}

fn run(secret: bool, local: bool, rebuild: bool) -> CheckResult {
    check_safety(&Seed {
        secret,
        local,
        rebuild,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Seed",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("seed/MC_seed", None, || run(true, true, true)),
        // an earlier change: the stream's name as the seed, and a crafted id drops another's event
        case("seed/MC_seed_public", Some("NoWrongDrop"), || {
            run(false, true, true)
        }),
        case("seed/MC_seed_origin_digests", Some("OnceStored"), || {
            run(true, false, true)
        }),
        case("seed/MC_seed_no_rebuild", Some("OnceStored"), || {
            run(true, true, false)
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            // the design's state graph, pinned: a model's step changed changes it
            if c.name == "seed/MC_seed" {
                assert_eq!(r.distinct, 60, "{}", c.name);
            }
        }
    }
}
