//! A node's link to a peer, shared by its concurrent requests (`Peer::link`,
//! `crates/cluster/src/node/peer.rs`).
//!
//! A request takes the link (`Node::peer_client`: the link if the transport has not closed it,
//! else one dialled in its place, one dial at a time), and a request that fails on it clears
//! it (`Node::peer_raw_within`) so the next one dials. A link dies closed (the peer hung up:
//! `is_closed`) or stalled (a black hole: open, and nothing comes over it), and a live link's
//! request can still fail, slow to answer while the link carries others' answers.
//!
//! Invariants:
//! - `LiveLinkKept`: a link that is not dead is never cleared while a request holds it: a clear
//!   would cut the request off.
//! - `FailedLinkNotReused`: a link a request failed on, dead, is not taken again (a stalled one
//!   is not closed, so `peer_client` would hand it out until the kernel gives up, minutes on).
//!
//! Its rules, a switch each:
//! - `clear`: a request that failed on a dead link clears the link (off: kept, and a stalled
//!   link is taken again: `FailedLinkNotReused`).
//! - `same`: only if it is still that link (`Arc::ptr_eq`). Off: a link another request
//!   dialled meanwhile is dropped (`LiveLinkKept`).
//! - `guard`: only if the link is dead (closed, or nothing heard over it for the whole wait).
//!   Off: a live link whose request was only slow is dropped (`LiveLinkKept`).
//! - `unheld`: a link is closed for being idle (`NodeOf::close_idle`) only if no request holds
//!   it, taken or not yet sent. Off: by when it was last taken alone, and a link whose answer
//!   takes longer than that stays open for its request while the next one dials a second
//!   (`LiveLinkKept`).
//!
//! Both off is `Node::forward`'s clear after `peer_raw` before its fix: any
//! failure cleared whatever was the link.
//!
//! Abstracted: a link that answers others and then stalls is live here until it is dead; the
//! code clears it at the first request that hears nothing for its whole wait (the `heard`
//! check), which the model's Stall and Finish steps stand for.

use crate::checker::{Case, CheckResult, Model, check_safety};

const TASKS: usize = 2;
/// Links dialled at most (incarnations 1..=MAX_INC).
const MAX_INC: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The peer's link (0: none).
    link: u8,
    next_inc: u8,
    /// Bit i: link i is dead (closed or stalled), closed (the transport says so), a request
    /// failed on it.
    dead: u8,
    closed: u8,
    failed: u8,
    /// The link each request holds (0: none in flight).
    task: [u8; TASKS],
}

struct PeerLink {
    clear: bool,
    same: bool,
    guard: bool,
    unheld: bool,
}

fn has(set: u8, i: u8) -> bool {
    set & (1 << i) != 0
}

impl Model for PeerLink {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            link: 0,
            next_inc: 1,
            dead: 0,
            closed: 0,
            failed: 0,
            task: [0; TASKS],
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for t in 0..TASKS {
            let c = s.task[t];
            if c == 0 {
                // Take: `peer_client`
                let mut ns = *s;
                if s.link != 0 && !has(s.closed, s.link) {
                    ns.task[t] = s.link;
                } else if s.next_inc <= MAX_INC {
                    ns.link = s.next_inc;
                    ns.task[t] = s.next_inc;
                    ns.next_inc += 1;
                } else {
                    continue;
                }
                out.push(ns);
                continue;
            }
            // Finish: `peer_raw_within`'s answer, or its failure
            let mut ns = *s;
            ns.task[t] = 0;
            if has(s.dead, c) {
                ns.failed |= 1 << c;
                if self.clear && (!self.same || s.link == c) {
                    ns.link = 0;
                }
                out.push(ns);
            } else {
                out.push(ns); // answered
                if !self.guard && (!self.same || s.link == c) {
                    ns.link = 0; // slow to answer, and the link cleared all the same
                    out.push(ns);
                }
            }
        }
        // Idle: `close_idle` (that it was not taken lately only makes it rarer)
        if s.link != 0 && !(self.unheld && s.task.contains(&s.link)) {
            out.push(State { link: 0, ..*s });
        }
        // Stall(c), Close(c): a link dies
        for c in 1..s.next_inc {
            if !has(s.dead, c) {
                let mut ns = *s;
                ns.dead |= 1 << c;
                out.push(ns);
                ns.closed |= 1 << c;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, _s: &State, _has_next: bool) -> Result<(), &'static str> {
        Ok(())
    }

    fn check_step(&self, prev: &State, next: &State) -> Result<(), &'static str> {
        let cleared = prev.link != 0 && next.link != prev.link;
        if cleared && !has(prev.dead, prev.link) && next.task.contains(&prev.link) {
            return Err("LiveLinkKept");
        }
        for t in 0..TASKS {
            if prev.task[t] == 0 && next.task[t] != 0 && has(prev.failed, next.task[t]) {
                return Err("FailedLinkNotReused");
            }
        }
        Ok(())
    }
}

fn run(clear: bool, same: bool, guard: bool, unheld: bool) -> CheckResult {
    check_safety(&PeerLink {
        clear,
        same,
        guard,
        unheld,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "PeerLink",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("peer_link/MC_peer_link", None, || {
            run(true, true, true, true)
        }),
        case(
            "peer_link/MC_peer_link_kept",
            Some("FailedLinkNotReused"),
            || run(false, true, true, true),
        ),
        case(
            "peer_link/MC_peer_link_any_link",
            Some("LiveLinkKept"),
            || run(true, false, true, true),
        ),
        case(
            "peer_link/MC_peer_link_live_cleared",
            Some("LiveLinkKept"),
            || run(true, true, false, true),
        ),
        // `Node::forward`'s clear before an earlier change's fix
        case(
            "peer_link/MC_peer_link_unguarded",
            Some("LiveLinkKept"),
            || run(true, false, false, true),
        ),
        case(
            "peer_link/MC_peer_link_idle_held",
            Some("LiveLinkKept"),
            || run(true, true, true, false),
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
        assert_eq!(distinct, [1_378, 28, 32, 16, 16, 5]);
    }
}
