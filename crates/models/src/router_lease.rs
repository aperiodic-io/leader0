//! The trace router's lease of a destination's shard (`router::Lease::take` in `crates/router`),
//! on an owned stream that may have been deleted once: what a taker learns of the lease's fence
//! before it watches for heartbeats. `TraceRouter` (`router.rs`) has the lease whole, as one
//! epoch; here are the two bounds a node keeps of an owned stream, its fence and its delete's
//! floor (`promise` in `crates/node/src/owned/decide.rs`), and `WORKERS` takers of it.
//!
//! The code each action is:
//! - Probe: `router::look`'s claims, one after another: refused as `Deleted(floor)` below the
//!   floor, else as `Fenced(fence)` at or below the fence, else taken (it raises the fence, as
//!   any claim). From epoch 1.
//! - Watch: `lease_ttl` of the stream's end standing still: free, or its holder's heartbeats
//!   seen, and it looks again.
//! - Claim: of the epoch above the fence it learned: taken, or refused, and it looks again.
//! - Lapse: the holder's heartbeats stop (its process died): the lease may be taken over.
//! - Delete: an operator deletes the lease's stream, under its holder or not.
//!
//! Invariants: `OneWatch` (a taker whose claim is refused was refused for what happened since
//! its look: another's claim, or a delete. With neither, it waits one `lease_ttl`, not two) and
//! `LookFencesNoHolder` (a look takes the lease from no one who holds it, in a stream not
//! deleted under them).
//!
//! Rules, a switch each, each with a config that turns it off and must fail:
//! - `look_past_delete`: refused as `Deleted(floor)`, a look asks again at the floor, which says
//!   the fence there, if any. Off (as the router first did): it takes the floor for the fence,
//!   and claims the epoch above it, at or below the last holder's: refused after a whole
//!   `lease_ttl` with nothing changed, and another watched (`OneWatch`).
//! - `probe_deleted_only`: a look asks again only after a `Deleted`. Off: past a `Fenced` too,
//!   at the epoch above it, which takes the lease from its holder (`LookFencesNoHolder`).

use crate::checker::{Case, Model, check_safety};

const WORKERS: usize = 2;
const NOBODY: u8 = u8::MAX;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Phase {
    /// Its next probe is of this epoch.
    Look(u8),
    /// It learned this fence, and watches; whether the stream changed since the look ended.
    Watch(u8, bool),
    /// The stream stood still: it claims the epoch above this one.
    Claim(u8, bool),
    /// It holds the lease of this epoch, heartbeating.
    Holds(u8),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    fence: u8,
    floor: u8,
    /// Who heartbeats: the holder (`NOBODY`: none).
    holder: u8,
    worker: [Phase; WORKERS],
    lapses: u8,
    deletes: u8,
    /// A claim refused with nothing changed since its look.
    twice: bool,
    /// A look took the lease from its holder.
    stole: bool,
}

struct RouterLease {
    look_past_delete: bool,
    probe_deleted_only: bool,
    lapses: u8,
    deletes: u8,
}

const ALL: RouterLease = RouterLease {
    look_past_delete: true,
    probe_deleted_only: true,
    lapses: 2,
    deletes: 2,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Said {
    Taken,
    Fenced(u8),
    Deleted(u8),
}

/// `promise`: the floor before the fence.
fn promise(s: &St, epoch: u8) -> Said {
    if epoch < s.floor {
        Said::Deleted(s.floor)
    } else if epoch <= s.fence {
        Said::Fenced(s.fence)
    } else {
        Said::Taken
    }
}

/// The stream changed (a claim taken, a delete): whoever watches or is to claim did not look
/// at it as it is.
fn changed(s: &mut St) {
    for w in &mut s.worker {
        match w {
            Phase::Watch(_, c) | Phase::Claim(_, c) => *c = true,
            _ => {}
        }
    }
}

impl RouterLease {
    fn step(&self, s: &St, w: usize) -> Option<St> {
        let mut ns = *s;
        match s.worker[w] {
            Phase::Look(at) => {
                let watch = |fence| Phase::Watch(fence, false);
                ns.worker[w] = match promise(s, at) {
                    Said::Taken => {
                        // (its epoch fences the holder, if there is one below it that the
                        // delete had not ended)
                        ns.stole |= s.holder != NOBODY && s.fence >= s.floor;
                        changed(&mut ns);
                        ns.fence = at;
                        watch(at)
                    }
                    Said::Fenced(f) if self.probe_deleted_only => watch(f),
                    Said::Fenced(f) => Phase::Look(f + 1),
                    Said::Deleted(d) if self.look_past_delete => Phase::Look(d),
                    Said::Deleted(d) => watch(d),
                };
            }
            Phase::Watch(fence, c) => {
                ns.worker[w] = match s.holder {
                    NOBODY => Phase::Claim(fence, c),
                    // (heartbeats: it looks again once they stop)
                    _ => return None,
                };
            }
            Phase::Claim(fence, c) => match promise(s, fence + 1) {
                Said::Taken => {
                    changed(&mut ns);
                    ns.fence = fence + 1;
                    ns.holder = w as u8;
                    ns.worker[w] = Phase::Holds(fence + 1);
                }
                _ => {
                    ns.twice |= !c;
                    ns.worker[w] = Phase::Look(1);
                }
            },
            Phase::Holds(epoch) => {
                // its next heartbeat refused: another claimed, or the stream was deleted
                if epoch >= s.fence && epoch >= s.floor {
                    return None;
                }
                ns.worker[w] = Phase::Look(1);
                if s.holder == w as u8 {
                    ns.holder = NOBODY;
                }
            }
        }
        Some(ns)
    }
}

impl Model for RouterLease {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            fence: 0,
            floor: 0,
            holder: NOBODY,
            worker: [Phase::Look(1); WORKERS],
            lapses: 0,
            deletes: 0,
            twice: false,
            stole: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        out.extend((0..WORKERS).filter_map(|w| self.step(s, w)));
        // Lapse: the holder's process dies, and starts again
        if s.holder != NOBODY && s.lapses < self.lapses {
            let mut ns = *s;
            ns.worker[s.holder as usize] = Phase::Look(1);
            ns.holder = NOBODY;
            ns.lapses += 1;
            out.push(ns);
        }
        // Delete: every owner so far is below the floor
        if s.fence >= s.floor && s.fence > 0 && s.deletes < self.deletes {
            let mut ns = *s;
            changed(&mut ns);
            ns.floor = s.fence + 1;
            ns.deletes += 1;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        if s.stole {
            return Err("LookFencesNoHolder");
        }
        if s.twice {
            return Err("OneWatch");
        }
        Ok(())
    }
}

const NO_LOOK_PAST: RouterLease = RouterLease {
    look_past_delete: false,
    ..ALL
};
const PROBE_PAST_FENCE: RouterLease = RouterLease {
    probe_deleted_only: false,
    ..ALL
};

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "RouterLease",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("router_lease/MC_router_lease", None, || check_safety(&ALL)),
        case(
            "router_lease/MC_router_lease_delete_for_fence",
            Some("OneWatch"),
            || check_safety(&NO_LOOK_PAST),
        ),
        case(
            "router_lease/MC_router_lease_probe_past_fence",
            Some("LookFencesNoHolder"),
            || check_safety(&PROBE_PAST_FENCE),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each rule is needed, and with both a taker waits once and fences no holder; the
    /// states reached show a change to the model's steps.
    #[test]
    fn a_look_past_a_delete_waits_once_and_fences_no_holder() {
        let all = check_safety(&ALL);
        assert_eq!(all.violated, None);
        assert_eq!(all.distinct, 5074);
        assert_eq!(check_safety(&NO_LOOK_PAST).violated, Some("OneWatch"));
        let past = check_safety(&PROBE_PAST_FENCE).violated;
        assert_eq!(past, Some("LookFencesNoHolder"));
        // (with no delete there is nothing to look past)
        let undeleted = RouterLease {
            deletes: 0,
            ..NO_LOOK_PAST
        };
        assert_eq!(check_safety(&undeleted).violated, None);
    }

    /// Why: a node says the delete before the fence (`promise`), so a claim below the floor
    /// learns nothing of the fence above it.
    #[test]
    fn a_node_says_the_delete_before_the_fence() {
        let mut s = ALL.init()[0];
        assert_eq!(promise(&s, 1), Said::Taken);
        (s.fence, s.floor) = (5, 3);
        assert_eq!(promise(&s, 2), Said::Deleted(3));
        assert_eq!(promise(&s, 3), Said::Fenced(5));
        assert_eq!(promise(&s, 5), Said::Fenced(5));
        assert_eq!(promise(&s, 6), Said::Taken);
    }
}
