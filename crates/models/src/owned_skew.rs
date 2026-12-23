//! Owned streams while the list of nodes changes: per-node list delivery, shrink, list
//! obligations, handoff and a crash before settlement (`OwnedSkew`), and a node that never saw
//! an intermediate list (`OwnedChain`).
//!
//! `OwnedSkew`: five nodes, a stream placed on `old` and then `new` (a raise, ABC -> ABCDE, or
//! a shrink, ABCDE -> ABC or ABCDE -> AB). Each node adopts the new list at its own time, then
//! settles (`Node::adopt_list`, `Node::repair_pass` and `Node::record_handed_off`). The old
//! owner has a quorum from `old` and an entry; the new owner claims under `new`.
//! - `Adopt(n)`: node `n` goes by `new`; its replies name `new` and the lists it went by since
//!   (`reply`: old and new while unsettled; with `retain_lists`, old too after it settles;
//!   without it, a settled node's replies forget the old list, as `record_handed_off` clears
//!   `since`).
//! - `Pull(n, from)` (`Node::pull_copies`): in every config, a node new to the stream (not on
//!   `old`) takes the copies of a majority of `old` before it settles; if one source holds the
//!   old entry, it copies it durably. (The code pulls in `Node::hand_off`, after the fresh
//!   follow, and at a node that stays too: here an entry is one thing, batch and log, which a
//!   follow brings; `OwnedSettle` tells them apart, owned_settle.rs.)
//! - `Follow(n)` (`Node::repair_pass`): a node follows every peer's log under `new`, sets
//!   `followed`, and learns an old entry any peer holds. `Settle(n)` requires `followed`,
//!   `peers_go_by` (every node goes by `new`) and, for a new member, `Pull`. With
//!   `crash_before_settle`, `Crash(n)` before settlement forgets transient pull/follow
//!   progress, not the durable copied bytes or old obligations; pull, follow and settle repeat.
//! - `OldAck(S)` (`Owner::append` on the old list, cut off from nodes that would fence it):
//!   the nodes `S` hold the stream by their own list, have not promised the new owner, meet
//!   the old majority and a majority of every list the old owner heard in their replies.
//! - `Promise(n)` (`Node::owned_control`): a node holding the stream promises the new claim and
//!   names its lists; a new member (`new` names it, `old` did not) promises only after it
//!   settles (`gained_refuses`). `Own` succeeds with a majority of `new` and a majority of
//!   every list its replies named.
//! - `HandOff(n)` and `Release(n)` (`Node::hand_off_stream`): a node `new` leaves out hands
//!   its entry to the stream's nodes by `new` and releases it; with `handoff_first`, release
//!   needs the hand-off first.
//!
//! Invariants: `NoLostAck` (a new owner that owns after the old owner acknowledged holds an
//! old entry seen in a promised copy) and `AckKept` (an acknowledged old entry is on some node
//! until retention or deletion, neither modelled here).
//!
//! Rules, each a switch, each off fails:
//! - `retain_lists`: a node settled under `new` still names `old` in its replies until safe
//!   retirement (off: current code clears `since`; replies omit the old list).
//!   `MC_owned_skew_raise_no_lists` and `MC_owned_skew_shrink_no_lists` fail `NoLostAck`.
//! - `fresh_follow`: a peer log growing after a node followed it invalidates that node's
//!   follow (`Node::hand_off` follows every peer once more after `peers_go_by`, before
//!   `record_handed_off`). Off, the stale `followed` lets new nodes settle after an old owner
//!   acknowledged on a peer; `MC_owned_skew_raise_no_lists` and `_shrink_no_lists` keep that
//!   trace (also a real-node cluster test), while `MC_owned_skew_raise`, `_shrink`,
//!   `_shrink_two` hold with the rule on. `retain_lists` alone also holds
//!   (`MC_owned_skew_raise_retained`).
//! - `handoff_first`: a leaving node hands its entries to the new set before releasing them
//!   (off: `MC_owned_skew_release_early` fails `AckKept`).
//!
//! `OwnedChain`: five nodes and three lists: L0 = ABC, L1 = ABCDE, L2 = ABC. A node that went
//! from L0 straight to L2 never saw L1. The old owner acknowledged on CDE under L1; a new
//! owner on L2 gets promises from A and B, which skipped L1. With `carry_chain`, adopting L2
//! installs the intermediate list's obligation even for a node that never went by L1; without
//! it, A and B's replies name only L0 and L2, and their two promises satisfy both, while the
//! old acknowledgement on CDE is lost (`MC_owned_chain_skips`). With `carry_chain` on it
//! holds (`MC_owned_chain`).

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: usize = 5;

fn majority(mask: u8) -> u32 {
    mask.count_ones() / 2 + 1
}

// ---------------------------------------------------------------------------
// OwnedSkew: per-node list delivery, raise and shrink, handoff and crash
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct SNode {
    adopted: bool,
    settled: bool,
    /// Its last repair pass followed every peer's log under the new list (`Node::followed`).
    followed: bool,
    pulled: bool,
    promised: bool,
    old_acked: bool,
    has_entry: bool,
    handed: bool,
    released: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct SState {
    nodes: [SNode; N],
    /// Lists named in the new owner's replies: bit 0 old, bit 1 new.
    new_heard: u8,
    owns: bool,
    new_has_old: bool,
}

struct OwnedSkew {
    old: u8,
    new: u8,
    retain_lists: bool,
    /// A peer's log growing after a node followed it invalidates that node's follow
    /// (`Node::hand_off` follows every peer once more after `peers_go_by`, before recording
    /// the settlement). Off, the stale `followed` of current code lets settlement clear since.
    fresh_follow: bool,
    handoff_first: bool,
    handoff: bool,
    crash_before_settle: bool,
}

impl OwnedSkew {
    fn masks(&self, bit: u8) -> u8 {
        match bit {
            0 => self.old,
            _ => self.new,
        }
    }

    fn list_of(&self, s: &SState, n: usize) -> u8 {
        match s.nodes[n].adopted {
            false => self.old,
            true => self.new,
        }
    }

    fn holds(&self, s: &SState, n: usize) -> bool {
        self.list_of(s, n) & (1 << n) != 0
    }

    /// A node new to the stream: placed by `new` and not by `old`.
    fn new_member(&self, n: usize) -> bool {
        self.new & (1 << n) != 0 && self.old & (1 << n) == 0
    }

    /// The list bits a node's reply names: bit 0 old, bit 1 new.
    fn reply(&self, s: &SState, n: usize) -> u8 {
        let c = s.nodes[n];
        match (c.adopted, c.settled, self.retain_lists) {
            (false, _, _) => 0b01,
            (true, true, false) => 0b10,
            (true, _, _) => 0b11,
        }
    }

    fn enough(&self, took: u8, need: u32, heard: u8) -> bool {
        if took.count_ones() < need {
            return false;
        }
        (0..2).all(|l| {
            heard & (1 << l) == 0 || {
                let mask = self.masks(l);
                (took & mask).count_ones() * 2 > mask.count_ones()
            }
        })
    }
}

impl Model for OwnedSkew {
    type State = SState;

    fn init(&self) -> Vec<SState> {
        vec![SState::default()]
    }

    /// Nodes with the same membership in old and new are symmetric; sort their states within
    /// each membership group, without moving a state between groups.
    fn canonicalize(&self, s: SState) -> SState {
        let group = |n: usize| (self.old & (1 << n) != 0, self.new & (1 << n) != 0);
        let mut t = s;
        let mut seen = Vec::new();
        for n in 0..N {
            let g = group(n);
            if seen.contains(&g) {
                continue;
            }
            seen.push(g);
            let at: Vec<usize> = (0..N).filter(|&m| group(m) == g).collect();
            let mut states: Vec<SNode> = at.iter().map(|&m| s.nodes[m]).collect();
            states.sort();
            for (&pos, state) in at.iter().zip(states) {
                t.nodes[pos] = state;
            }
        }
        t
    }

    fn next(&self, s: &SState, out: &mut Vec<SState>) {
        // Adopt: a node goes by the new list.
        for n in 0..N {
            if s.nodes[n].adopted {
                continue;
            }
            let mut t = *s;
            t.nodes[n].adopted = true;
            t.nodes[n].settled = false;
            t.nodes[n].followed = false;
            t.nodes[n].pulled = false;
            out.push(t);
        }
        // Pull copies from a majority of the old list (a new member before it settles;
        // `Node::pull_copies`, in every config).
        for n in 0..N {
            let c = s.nodes[n];
            if !self.new_member(n)
                || !c.adopted
                || c.settled
                || c.pulled
                || self.new & (1 << n) == 0
            {
                continue;
            }
            let need = majority(self.old);
            for from in 1u8..1 << N {
                if from & !self.old != 0 || from.count_ones() < need {
                    continue;
                }
                let mut t = *s;
                t.nodes[n].pulled = true;
                if (0..N).any(|m| from & (1 << m) != 0 && s.nodes[m].has_entry) {
                    t.nodes[n].has_entry = true;
                }
                out.push(t);
            }
        }
        // Follow every peer's log under the new list (`Node::repair_pass`: a repair pass that
        // followed every peer, then `followed` set true).
        for n in 0..N {
            let c = s.nodes[n];
            if !c.adopted || c.settled || c.followed {
                continue;
            }
            if self.new_member(n) && !c.pulled {
                continue;
            }
            let mut t = *s;
            t.nodes[n].followed = true;
            if (0..N).any(|m| m != n && s.nodes[m].has_entry) {
                t.nodes[n].has_entry = true;
            }
            out.push(t);
        }
        // Settle under the new list: `record_handed_off` clears `since` only after a repair
        // pass followed every peer (`followed`) and `peers_go_by` (every node goes by the new
        // list or a newer one: all adopted in this two-list model); a new member also pulled.
        let all_adopted = s.nodes.iter().all(|c| c.adopted);
        for n in 0..N {
            let c = s.nodes[n];
            if !c.adopted || c.settled || !c.followed || !all_adopted {
                continue;
            }
            if self.new_member(n) && !c.pulled {
                continue;
            }
            let mut t = *s;
            t.nodes[n].settled = true;
            t.nodes[n].pulled = false;
            out.push(t);
        }
        // Crash after copying bytes but before settlement: durable bytes stay, and the node
        // still has to pull and follow again before it can settle.
        if self.crash_before_settle {
            for n in 0..N {
                let c = s.nodes[n];
                if c.adopted && !c.settled && (c.pulled || c.followed) {
                    let mut t = *s;
                    t.nodes[n].pulled = false;
                    t.nodes[n].followed = false;
                    out.push(t);
                }
            }
        }
        // Old owner append acknowledgement: the reachable nodes that hold the stream by
        // their list and have not promised the new owner, meeting the old majority and a
        // majority of every list the old owner heard in their replies.
        if s.nodes.iter().all(|c| !c.old_acked) {
            let eligible = (0..N)
                .filter(|&n| self.holds(s, n) && !s.nodes[n].promised && !s.nodes[n].released);
            let eligible = eligible.fold(0u8, |a, n| a | 1 << n);
            let need = majority(self.old);
            for taken in 1u8..1 << N {
                if taken & !eligible != 0 || taken.count_ones() < need {
                    continue;
                }
                let mut heard = 0b01u8; // the old owner's own list
                for n in 0..N {
                    if taken & (1 << n) != 0 {
                        heard |= self.reply(s, n);
                    }
                }
                if !self.enough(taken, need, heard) {
                    continue;
                }
                let mut t = *s;
                for n in 0..N {
                    if taken & (1 << n) != 0 {
                        t.nodes[n].old_acked = true;
                        t.nodes[n].has_entry = true;
                    } else if self.fresh_follow {
                        // (a peer's log grew after this node followed it: its `followed`
                        // evidence is stale until the next repair pass)
                        t.nodes[n].followed = false;
                    }
                }
                out.push(t);
            }
        }
        // New owner promise.
        let new_need = majority(self.new);
        for n in 0..N {
            let c = s.nodes[n];
            if c.promised || !self.holds(s, n) {
                continue;
            }
            if self.new_member(n) && (!c.adopted || !c.settled) {
                continue;
            }
            let mut t = *s;
            t.nodes[n].promised = true;
            t.new_heard |= self.reply(s, n);
            if c.has_entry {
                t.new_has_old = true;
            }
            out.push(t);
        }
        // New owner takes over.
        if !s.owns {
            let promised = (0..N)
                .filter(|&n| s.nodes[n].promised)
                .fold(0u8, |a, n| a | 1 << n);
            if self.enough(promised, new_need, s.new_heard) {
                let mut t = *s;
                t.owns = true;
                out.push(t);
            }
        }
        if !self.handoff {
            return;
        }
        // HandOff: a leaving node hands its entry to the stream's nodes by its new list.
        for n in 0..N {
            let bit = 1 << n;
            let c = s.nodes[n];
            if !c.adopted || self.new & bit != 0 || c.released || !c.has_entry || c.handed {
                continue;
            }
            let mut t = *s;
            t.nodes[n].handed = true;
            for m in 0..N {
                if self.new & (1 << m) != 0 {
                    t.nodes[m].has_entry = true;
                }
            }
            out.push(t);
        }
        // Release a leaving node's copy.
        for n in 0..N {
            let bit = 1 << n;
            let c = s.nodes[n];
            if !c.adopted || self.new & bit != 0 || c.released {
                continue;
            }
            if self.handoff_first && c.has_entry && !c.handed {
                continue;
            }
            let mut t = *s;
            t.nodes[n].has_entry = false;
            t.nodes[n].released = true;
            out.push(t);
        }
    }

    fn check_inv(&self, s: &SState, _has_next: bool) -> Result<(), &'static str> {
        let old_acked = s.nodes.iter().any(|c| c.old_acked);
        if s.owns && old_acked && !s.new_has_old {
            return Err("NoLostAck");
        }
        if old_acked && s.nodes.iter().all(|c| !c.has_entry) {
            return Err("AckKept");
        }
        Ok(())
    }
}

fn run_skew(
    old: u8,
    new: u8,
    retain_lists: bool,
    fresh_follow: bool,
    handoff: bool,
    handoff_first: bool,
    crash_before_settle: bool,
) -> CheckResult {
    check_safety(&OwnedSkew {
        old,
        new,
        retain_lists,
        fresh_follow,
        handoff_first,
        handoff,
        crash_before_settle,
    })
}

// ---------------------------------------------------------------------------
// OwnedChain: a node that never saw an intermediate list
// ---------------------------------------------------------------------------
const CH_L0: u8 = 0b00111;
const CH_L1: u8 = 0b11111;
const CH_L2: u8 = 0b00111;
const CH_LISTS: [u8; 3] = [CH_L0, CH_L1, CH_L2];

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct CNode {
    /// Current list index: 0, 1 or 2.
    list: u8,
    /// Lists the node went by since it settled (bits), plus an intermediate list installed by
    /// `carry_chain`.
    oblig: u8,
    settled: bool,
    old_acked: bool,
    has_entry: bool,
    promised: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct CState {
    nodes: [CNode; N],
    /// Lists named in the new owner's replies (bits 0..2).
    new_heard: u8,
    owns: bool,
    new_has_old: bool,
}

struct OwnedChain {
    retain_lists: bool,
    carry_chain: bool,
}

impl OwnedChain {
    fn cur_mask(&self, s: &CState, n: usize) -> u8 {
        CH_LISTS[s.nodes[n].list as usize]
    }

    /// A node's replies: its current list and the lists it went by since (kept after settling
    /// with `retain_lists`).
    fn reply(&self, s: &CState, n: usize) -> u8 {
        let c = s.nodes[n];
        let prior = match c.settled && !self.retain_lists {
            true => 0,
            false => c.oblig,
        };
        prior | 1 << c.list
    }

    fn enough(&self, took: u8, need: u32, heard: u8) -> bool {
        if took.count_ones() < need {
            return false;
        }
        (0..3).all(|l| {
            heard & (1 << l) == 0 || {
                let mask = CH_LISTS[l];
                (took & mask).count_ones() * 2 > mask.count_ones()
            }
        })
    }
}

impl Model for OwnedChain {
    type State = CState;

    fn init(&self) -> Vec<CState> {
        let mut s = CState::default();
        for n in 0..N {
            s.nodes[n].settled = true;
        }
        vec![s]
    }

    /// Nodes A, B and C are symmetric (in all three lists); D and E are symmetric (only in
    /// L1). Sort states within each group without moving them between groups.
    fn canonicalize(&self, s: CState) -> CState {
        let group = |n: usize| CH_L0 & (1 << n) != 0;
        let mut t = s;
        for g in [false, true] {
            let at: Vec<usize> = (0..N).filter(|&m| group(m) == g).collect();
            let mut states: Vec<CNode> = at.iter().map(|&m| s.nodes[m]).collect();
            states.sort();
            for (&pos, state) in at.iter().zip(states) {
                t.nodes[pos] = state;
            }
        }
        t
    }

    fn next(&self, s: &CState, out: &mut Vec<CState>) {
        // Adopt a newer list, possibly skipping L1 (L0 -> L2).
        for n in 0..N {
            let c = s.nodes[n];
            for to in c.list + 1..3 {
                let mut t = *s;
                let mut gained = 0u8;
                if self.carry_chain {
                    for l in c.list..=to {
                        gained |= 1 << l;
                    }
                } else {
                    gained |= 1 << c.list;
                }
                t.nodes[n].oblig = c.oblig | gained;
                t.nodes[n].list = to;
                t.nodes[n].settled = false;
                out.push(t);
            }
        }
        // Settle under the current list.
        for n in 0..N {
            let c = s.nodes[n];
            if c.list > 0 && !c.settled {
                let mut t = *s;
                t.nodes[n].settled = true;
                out.push(t);
            }
        }
        // Old owner under L1 acknowledges on a majority of L1 (nodes currently holding the
        // stream by their list and settled, not promised to the new owner).
        if s.nodes.iter().all(|c| !c.old_acked) {
            let eligible = (0..N)
                .filter(|&n| {
                    let c = s.nodes[n];
                    !c.promised && c.settled && self.cur_mask(s, n) & (1 << n) != 0
                })
                .fold(0u8, |a, n| a | 1 << n);
            let need = majority(CH_L1);
            for taken in 1u8..1 << N {
                if taken & !eligible != 0 || taken.count_ones() < need {
                    continue;
                }
                let mut t = *s;
                for n in 0..N {
                    if taken & (1 << n) != 0 {
                        t.nodes[n].old_acked = true;
                        t.nodes[n].has_entry = true;
                    }
                }
                out.push(t);
            }
        }
        // New owner promises from a node that has gone by a newer list and settled; a new
        // member must have settled first (`gained_refuses`).
        for n in 0..N {
            let c = s.nodes[n];
            if c.promised || c.list == 0 || !c.settled {
                continue;
            }
            if CH_L0 & (1 << n) == 0 && !c.settled {
                continue;
            }
            let mut t = *s;
            t.nodes[n].promised = true;
            t.new_heard |= self.reply(s, n);
            if c.has_entry {
                t.new_has_old = true;
            }
            out.push(t);
        }
        // Take over under L2.
        if !s.owns {
            let promised = (0..N)
                .filter(|&n| s.nodes[n].promised)
                .fold(0u8, |a, n| a | 1 << n);
            let need = majority(CH_L2);
            if self.enough(promised, need, s.new_heard) {
                let mut t = *s;
                t.owns = true;
                out.push(t);
            }
        }
    }

    fn check_inv(&self, s: &CState, _has_next: bool) -> Result<(), &'static str> {
        let old_acked = s.nodes.iter().any(|c| c.old_acked);
        if s.owns && old_acked && !s.new_has_old {
            return Err("NoLostAck");
        }
        Ok(())
    }
}

fn run_chain(retain_lists: bool, carry_chain: bool) -> CheckResult {
    check_safety(&OwnedChain {
        retain_lists,
        carry_chain,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, spec, expect, run| Case {
        name,
        spec,
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let s = |name, expect, run| case(name, "OwnedSkew", expect, run);
    let c = |name, expect, run| case(name, "OwnedChain", expect, run);
    vec![
        s("owned_skew/MC_owned_skew_raise", None, || {
            run_skew(0b00111, 0b11111, false, true, false, true, false)
        }),
        s(
            "owned_skew/MC_owned_skew_raise_no_lists",
            Some("NoLostAck"),
            || run_skew(0b00111, 0b11111, false, false, false, true, false),
        ),
        s("owned_skew/MC_owned_skew_raise_retained", None, || {
            run_skew(0b00111, 0b11111, true, false, false, true, false)
        }),
        s("owned_skew/MC_owned_skew_shrink", None, || {
            run_skew(0b11111, 0b00111, false, true, false, true, false)
        }),
        s(
            "owned_skew/MC_owned_skew_shrink_no_lists",
            Some("NoLostAck"),
            || run_skew(0b11111, 0b00111, false, false, false, true, false),
        ),
        s("owned_skew/MC_owned_skew_shrink_two", None, || {
            run_skew(0b11111, 0b00011, false, true, true, true, false)
        }),
        s(
            "owned_skew/MC_owned_skew_release_early",
            Some("AckKept"),
            || run_skew(0b11111, 0b00011, false, true, true, false, false),
        ),
        s("owned_skew/MC_owned_skew_crash", None, || {
            run_skew(0b00111, 0b11111, false, true, false, true, true)
        }),
        c("owned_skew/MC_owned_chain", None, || run_chain(true, true)),
        c("owned_skew/MC_owned_chain_skips", Some("NoLostAck"), || {
            run_chain(true, false)
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_skew_replies_depend_on_settlement_and_retention() {
        let base = |retain_lists| OwnedSkew {
            old: 0b00111,
            new: 0b11111,
            retain_lists,
            fresh_follow: true,
            handoff_first: true,
            handoff: false,
            crash_before_settle: false,
        };
        let mut s = SState::default();
        let m = base(false);
        assert_eq!(m.reply(&s, 0), 0b01, "old list before adoption");
        s.nodes[0].adopted = true;
        assert_eq!(m.reply(&s, 0), 0b11, "both while unsettled");
        s.nodes[0].settled = true;
        assert_eq!(m.reply(&s, 0), 0b10, "old forgotten after settle");
        assert_eq!(base(true).reply(&s, 0), 0b11, "retained with the rule");
    }

    #[test]
    fn owned_skew_enough_checks_the_count_and_each_heard_list() {
        let m = OwnedSkew {
            old: 0b00111,
            new: 0b11111,
            retain_lists: true,
            fresh_follow: true,
            handoff_first: true,
            handoff: false,
            crash_before_settle: false,
        };
        assert!(!m.enough(0b00011, 2, 0b11), "2 of ABC but 2 of 5");
        assert!(m.enough(0b00111, 3, 0b11), "3 of both");
        assert!(m.enough(0b11011, 3, 0b10), "new list alone");
        assert!(!m.enough(0b11100, 3, 0b01), "old list alone: only C");
    }

    #[test]
    fn owned_skew_canonicalizes_nodes_with_the_same_membership() {
        let m = OwnedSkew {
            old: 0b11111,
            new: 0b00111,
            retain_lists: true,
            fresh_follow: true,
            handoff_first: true,
            handoff: false,
            crash_before_settle: false,
        };
        let with = |n: usize| {
            let mut s = SState::default();
            s.nodes[n].adopted = true;
            s
        };
        // A and B are both in old and new: symmetric.
        assert_eq!(m.canonicalize(with(0)), m.canonicalize(with(1)));
        // D is old only: not symmetric with A.
        assert_ne!(m.canonicalize(with(0)), m.canonicalize(with(3)));
    }

    #[test]
    fn owned_chain_carry_installs_the_intermediate_obligation() {
        let skip = |carry_chain| {
            let m = OwnedChain {
                retain_lists: true,
                carry_chain,
            };
            let mut out = Vec::new();
            m.next(&m.init()[0], &mut out);
            let s = out
                .into_iter()
                .find(|s| s.nodes[0].list == 2)
                .expect("L0 -> L2");
            (s.nodes[0].oblig, m.reply(&s, 0))
        };
        let (oblig, reply) = skip(true);
        assert!(oblig & 0b010 != 0, "L1 carried: {oblig:#b}");
        assert_eq!(reply, 0b111);
        let (oblig, reply) = skip(false);
        assert!(oblig & 0b010 == 0, "L1 skipped: {oblig:#b}");
        assert_eq!(reply, 0b101);
    }

    /// Each `pr` case's states, pinned (the checker is a serial BFS, so a failing case's count to
    /// its counterexample is fixed too): a step, a rule or the symmetry reduction changed changes
    /// them, as a mutant of `next` or `canonicalize` does without changing a verdict.
    const DISTINCT: [(&str, usize); 10] = [
        ("owned_skew/MC_owned_skew_raise", 46973),
        ("owned_skew/MC_owned_skew_raise_no_lists", 71010),
        ("owned_skew/MC_owned_skew_raise_retained", 70649),
        ("owned_skew/MC_owned_skew_shrink", 77591),
        ("owned_skew/MC_owned_skew_shrink_no_lists", 85170),
        ("owned_skew/MC_owned_skew_shrink_two", 1771420),
        ("owned_skew/MC_owned_skew_release_early", 36470),
        ("owned_skew/MC_owned_skew_crash", 64978),
        ("owned_skew/MC_owned_chain", 81977),
        ("owned_skew/MC_owned_chain_skips", 79216),
    ];

    /// Every config the checker's `pr` run takes (`cases()`), as the other models' tests do: the
    /// design holds and each rule's off config violates the invariant it is for, in the states
    /// pinned. cargo-mutants runs tests, not the `pr` command: its mutants of the model's own
    /// transitions (`next`, `canonicalize`, the quorum arithmetic) survived the unit tests above.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let cases: Vec<_> = cases().into_iter().filter(|c| !c.nightly).collect();
        assert_eq!(cases.len(), DISTINCT.len(), "a case not pinned");
        for (c, (name, states)) in cases.into_iter().zip(DISTINCT) {
            assert_eq!(c.name, name);
            let r = (c.run)();
            assert_eq!((r.violated, r.distinct), (c.expect, states), "{name}");
        }
    }
}
