//! The write gate (the design notes §2.2): before its disk runs out a node
//! refuses new client writes, with the answer a client retries, so a full disk never becomes
//! the fatal write or fsync error that "ack means durable" makes of it.
//!
//! Two nodes, each batch on both (`target_copies` 2). A node's disk is a count of free units,
//! a batch takes one on each node that writes it, and an external writer may take some
//! (`Fill`, another file on the volume). The actions and the code they are:
//! - `Admit(b, o)`: a client's append (an owner's, a fork: the `Kind::Owner` arm) reaches node
//!   `o` (`LocalNode::serve_write`, the `Kind::Append` arm: `Gate::admit`). Refused while the
//!   gate is closed, before any side effect (`AckStatus::Unknown`, no copy: the answer a client retries); otherwise its bytes
//!   are counted pending until written (`Gate::admit`'s `Admitted` guard).
//! - `WriteOrigin(b)`: the origin's write (`Node::append_waiting`, `store_local`).
//! - `Replicate(b)`: the fresh replicate to its peer (`Node::replicate` with `fenced`), gated
//!   as an admission there (`Gate::admit`); a refused one is no copy: the origin answers
//!   `Unknown` (it has fewer copies than asked) and the client retries.
//! - `WriteReplica(b)`: the peer's write.
//! - `Repair(b, n)`: a copy of what a peer holds (repair's `FetchLog` stores, a hand-off's
//!   copy: `Node::replicate` without `fenced`). Never refused: it waits while its copy
//!   would leave the floor (`Gate::repair`), as it would for a slow disk; the next repair
//!   pass copies it.
//! - `Expire(b)`, `Retention(n)`: a batch's retention passes; a pass (`LocalNode::retain`),
//!   which needs headroom for what it writes (copies forward, the checkpoint) and frees what
//!   expired. Never refused (deletes are rewrites of the same pass).
//! - `Crash(n)`: what was pending is lost, unacknowledged (the disk is kept).
//!
//! Invariants:
//! - `NoSpaceFault`: no write finds the disk full (it would be fatal: the log refuses every
//!   later write and the node exits, the diskfull.feature scenario).
//! - `AckDurable`: an acknowledged batch, until its retention passes, is held by both nodes.
//! - `OnlyNewWrites` (a step): what the gate refuses is a client's append or a fresh replicate,
//!   never repair or retention.
//!
//! Rules, a switch each, and the config that turns it off must fail:
//! - `gate_clients`: a client's append is refused under the reserve (off: the disk fills).
//! - `count_pending`: what was admitted and is not written yet counts against the free space
//!   (`Gate::pending`; off: appends admitted at once each see room for one, and overrun).
//! - `gate_fresh`: a fresh replicate is admitted as a client's append is (off: what a peer
//!   accepts fills this node).
//! - `short_is_unknown`: a refused replica is not a copy (off: an ack with one copy).
//! - `repair_floor`: repair waits under the floor, half the reserve (off: it takes the room
//!   retention needs to free any).
//! - `only_new`: retention and repair pass the gate (off: the gate refuses them, and never
//!   reopens).
//!
//! `fills` past the reserve's margin is the stated tolerance, not a rule: the gate holds what
//! the node writes; another writer on the volume that takes more than the margin between the
//! reserve and the floor is not held back by anything here. It must fail.
//!
//! The memory gate admits by the same rule on another measure (the cgroup's or the machine's
//! available memory): nothing it holds back is written, so it has no fault of its own here.
//!
//! The log's gate is this model with a unit a segment the manifest has room for (`Gate::log_short`,
//! docs/MEMORY.md, "A full manifest"): a batch begins at most one, a copy forward or a delete's
//! seal is what retention needs headroom for, a write that finds none is `Error::Full`, which
//! fences a node whose batch is on its way to a peer or claimed its ids (`fatal`), and nothing
//! else takes any (`MC_gate_no_fills`).

use crate::checker::{Case, Model, check_safety};

const B: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Phase {
    Idle,
    /// Admitted at the origin, its write pending.
    Admitted(u8),
    /// Held by the origin; the replicate not sent yet.
    Written(u8),
    /// The replicate admitted at the peer, its write pending.
    Sending(u8),
    /// Answered `Unknown`: the client may retry.
    Short,
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Refused {
    None,
    Client,
    Fresh,
    Repair,
    Retention,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    free: [u8; 2],
    pend: [u8; 2],
    held: [u8; 2],
    expired: u8,
    acked: u8,
    st: [Phase; B],
    fatal: bool,
    fills: u8,
    crashes: u8,
    refused: Refused,
}

struct Gate {
    gate_clients: bool,
    count_pending: bool,
    gate_fresh: bool,
    short_is_unknown: bool,
    repair_floor: bool,
    only_new: bool,
    cap: u8,
    /// The reserve: admitted only while this much is free.
    reserve: u8,
    /// What retention needs free to run.
    headroom: u8,
    max_fills: u8,
}

impl Gate {
    fn avail(&self, s: &State, n: usize) -> u8 {
        let pend = if self.count_pending { s.pend[n] } else { 0 };
        s.free[n].saturating_sub(pend)
    }

    /// `Gate::closed`.
    fn closed(&self, s: &State, n: usize) -> bool {
        self.avail(s, n) < self.reserve
    }

    /// `Gate::repair`: a copy is taken only if it leaves half the reserve.
    fn floor(&self) -> u8 {
        self.reserve / 2
    }

    /// A write of a batch the node holds already is a duplicate: it takes nothing.
    fn write(s: &mut State, n: usize, b: usize) {
        match s.free[n] {
            _ if s.held[n] & 1 << b != 0 => {}
            0 => s.fatal = true,
            _ => {
                s.free[n] -= 1;
                s.held[n] |= 1 << b;
            }
        }
    }
}

impl Model for Gate {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            free: [self.cap; 2],
            pend: [0; 2],
            held: [0; 2],
            expired: 0,
            acked: 0,
            st: [Phase::Idle; B],
            fatal: false,
            fills: 0,
            crashes: 0,
            refused: Refused::None,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.fatal {
            return;
        }
        let mut base = *s;
        base.refused = Refused::None;
        for b in 0..B {
            let bit = 1 << b;
            match s.st[b] {
                Phase::Idle | Phase::Short => {
                    for o in 0..2 {
                        let mut ns = base;
                        if self.gate_clients && self.closed(s, o) {
                            ns.refused = Refused::Client;
                        } else if s.held[o] & bit != 0 {
                            ns.st[b] = Phase::Written(o as u8); // a retry it holds
                        } else {
                            ns.pend[o] += 1;
                            ns.st[b] = Phase::Admitted(o as u8);
                        }
                        out.push(ns);
                    }
                }
                Phase::Admitted(o) => {
                    let mut ns = base;
                    ns.pend[o as usize] -= 1;
                    Gate::write(&mut ns, o as usize, b);
                    ns.st[b] = Phase::Written(o);
                    out.push(ns);
                }
                Phase::Written(o) => {
                    let p = 1 - o as usize;
                    let mut ns = base;
                    if s.held[p] & bit != 0 {
                        ns.st[b] = Phase::Done; // a duplicate there: both hold it
                        ns.acked |= bit;
                    } else if self.gate_fresh && self.closed(s, p) {
                        ns.refused = Refused::Fresh;
                        if self.short_is_unknown {
                            ns.st[b] = Phase::Short;
                        } else {
                            ns.st[b] = Phase::Done;
                            ns.acked |= bit;
                        }
                    } else {
                        ns.pend[p] += 1;
                        ns.st[b] = Phase::Sending(o);
                    }
                    out.push(ns);
                }
                Phase::Sending(o) => {
                    let p = 1 - o as usize;
                    let mut ns = base;
                    ns.pend[p] -= 1;
                    Gate::write(&mut ns, p, b);
                    ns.st[b] = Phase::Done;
                    ns.acked |= bit;
                    out.push(ns);
                }
                Phase::Done => {}
            }
            // Repair(b, n): a copy of what the peer holds and n does not
            for n in 0..2 {
                let sending_here = matches!(s.st[b], Phase::Sending(o) if 1 - o as usize == n);
                let wanted = s.held[1 - n] & bit != 0 && s.held[n] & bit == 0;
                if !wanted || sending_here || s.expired & bit != 0 {
                    continue;
                }
                let mut ns = base;
                if !self.only_new && self.closed(s, n) {
                    ns.refused = Refused::Repair;
                } else if self.repair_floor && self.avail(s, n) <= self.floor() {
                    continue; // waits for the next repair pass
                } else {
                    Gate::write(&mut ns, n, b);
                }
                out.push(ns);
            }
            // Expire(b)
            if (s.held[0] | s.held[1]) & bit != 0 && s.expired & bit == 0 {
                let mut ns = base;
                ns.expired |= bit;
                out.push(ns);
            }
        }
        for n in 0..2 {
            // Retention(n)
            if s.held[n] & s.expired != 0 {
                let mut ns = base;
                if !self.only_new && self.closed(s, n) {
                    ns.refused = Refused::Retention;
                } else if s.free[n] < self.headroom {
                    ns.fatal = true;
                } else {
                    ns.free[n] += (s.held[n] & s.expired).count_ones() as u8;
                    ns.held[n] &= !s.expired;
                }
                out.push(ns);
            }
            // Fill(n): another writer on the volume
            if s.fills < self.max_fills && s.free[n] > 0 {
                let mut ns = base;
                ns.free[n] -= 1;
                ns.fills += 1;
                out.push(ns);
            }
            // Crash(n): what was pending there is lost, unacknowledged
            if s.crashes < 1 && s.pend[n] > 0 {
                let mut ns = base;
                ns.crashes += 1;
                ns.pend[n] = 0;
                for p in ns.st.iter_mut() {
                    match *p {
                        Phase::Admitted(o) if o as usize == n => *p = Phase::Short,
                        Phase::Sending(o) if 1 - o as usize == n => *p = Phase::Short,
                        _ => {}
                    }
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.fatal {
            return Err("NoSpaceFault");
        }
        if s.acked & !s.expired & !(s.held[0] & s.held[1]) != 0 {
            return Err("AckDurable");
        }
        Ok(())
    }

    fn check_step(&self, _prev: &State, next: &State) -> Result<(), &'static str> {
        match next.refused {
            Refused::Repair | Refused::Retention => Err("OnlyNewWrites"),
            _ => Ok(()),
        }
    }
}

const GOOD: Gate = Gate {
    gate_clients: true,
    count_pending: true,
    gate_fresh: true,
    short_is_unknown: true,
    repair_floor: true,
    only_new: true,
    cap: 5,
    reserve: 4,
    headroom: 1,
    max_fills: 1,
};

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "WriteGate",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("gate/MC_gate", None, || check_safety(&GOOD)),
        case("gate/MC_gate_no_fills", None, || {
            check_safety(&Gate {
                max_fills: 0,
                ..GOOD
            })
        }),
        case("gate/MC_gate_open", Some("NoSpaceFault"), || {
            check_safety(&Gate {
                gate_clients: false,
                ..GOOD
            })
        }),
        case("gate/MC_gate_uncounted", Some("NoSpaceFault"), || {
            check_safety(&Gate {
                count_pending: false,
                ..GOOD
            })
        }),
        case("gate/MC_gate_replicas_open", Some("NoSpaceFault"), || {
            check_safety(&Gate {
                gate_fresh: false,
                ..GOOD
            })
        }),
        case("gate/MC_gate_short_acked", Some("AckDurable"), || {
            check_safety(&Gate {
                short_is_unknown: false,
                ..GOOD
            })
        }),
        case(
            "gate/MC_gate_repair_unbounded",
            Some("NoSpaceFault"),
            || {
                check_safety(&Gate {
                    repair_floor: false,
                    ..GOOD
                })
            },
        ),
        case("gate/MC_gate_refuses_all", Some("OnlyNewWrites"), || {
            check_safety(&Gate {
                only_new: false,
                ..GOOD
            })
        }),
        // the tolerance: another writer on the volume that takes more than the margin
        case(
            "gate/MC_gate_filled_past_margin",
            Some("NoSpaceFault"),
            || {
                check_safety(&Gate {
                    max_fills: 2,
                    ..GOOD
                })
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the PR configs as a test, so a mutant of the model fails under `cargo test` as it
    /// does under `leader0-models pr` (but `MC_gate`, whose 19.8M states take minutes unoptimised:
    /// `MC_gate_no_fills` holds the same rules without the fill).
    /// Why: a gate that refuses everything keeps every invariant (nothing is written): the
    /// design must also let every batch be acknowledged, or its safety says nothing (a missed
    /// mutant of `closed` refused all and passed).
    #[test]
    fn the_design_acknowledges_every_batch_somewhere() {
        let m = Gate {
            max_fills: 0,
            ..GOOD
        };
        let mut seen = std::collections::HashSet::new();
        let mut queue: std::collections::VecDeque<State> = m.init().into();
        let mut next = vec![];
        while let Some(s) = queue.pop_front() {
            if s.acked == (1 << B) - 1 {
                return;
            }
            next.clear();
            m.next(&s, &mut next);
            for n in next.drain(..) {
                if seen.insert(n) {
                    queue.push_back(n);
                }
            }
        }
        panic!("no state acknowledges every batch");
    }

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| c.name != "gate/MC_gate") {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
