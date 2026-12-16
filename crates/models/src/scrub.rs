//! `Scrub`: a damaged copy found by an operator's scrub and restored from a peer
//! (`Node::scrub`, `Store::restorable`; spec/README.md, "A scrub of what a node holds").
//!
//! One batch identity on three nodes. Each node's copy is a pair: the bytes' identity its index
//! names (what it acknowledged: `Entry::crc`), and whether the bytes on its disk still read.
//! Copies under one identity can differ in bytes (a conflict resolved by `settle_by_evidence`
//! is the one way here), so a peer's copy is not always the one this node acknowledged.
//!
//! Actions, and the code each one is:
//! - `Damage(n)`: n's disk takes back or flips the bytes of its copy (`features/scrub.feature`).
//! - `Repair(n, m)`: n lacks the batch and fetches m's (`Node::fetch_missing` asking
//!   `Control::Fetch`, served by `Store::try_get`).
//! - `Scrub(n)`: n rereads its copy; a damaged one is noted (`Node::scrub`).
//! - `Restore(n, m)`: a noted copy of n takes m's bytes in its place (`Node::restore`:
//!   `Control::Fetch`, `Store::restorable`, `Wal::append_replacing`, `Store::replace`).
//! - `Restart(n)`: n opens its log again: the active segment's recovery
//!   (`leader0_storage::Log::open`), the dedup window's rebuild (`Node::open_with`) and the
//!   replay (`Store::replay`), the damaged record and the one that replaced it both on disk.
//!   Its copy reads, or does not and is in a sealed segment (the active segment's recovery
//!   fails closed on damage followed by a later group, an invariant this model leaves as it is).
//!
//! Rules, each a switch, and the invariant that fails without it:
//! - `serve_validated`: a copy that does not read is never served (`Store::try_get` errs).
//!   Off: `NoSpread`, damage copied to a node whose disk never took any.
//! - `same_ident`: a restore takes only bytes of the identity n's index names.
//!   Off: `KeepsAcked`, a node holding bytes other than those it acknowledged.
//! - `keep_until_replaced`: a damaged copy stays indexed (its reads fail) until its
//!   replacement is logged. Off (the scrub forgets it, for repair to fetch again): `NeverLacks`,
//!   a node that acknowledged the batch holding nothing of it.
//! - `replay_keeps_replacement`: a replay keeps the replacing record over the earlier one of
//!   the same range, though their bytes are the same (`Store::replay`). Off (it was the code
//!   before the scrub: the same bytes logged twice, the first kept): `StaysRestored`, a restart
//!   bringing the damaged copy back.
//! - `seal_before_restore`: a damaged record of the active segment is sealed in it before
//!   anything is logged after it (`Node::restore`, `Wal::seal`). Off: `Restarts`, the active
//!   segment's recovery refusing the log (damage followed by a later group).
//! - `rebuild_reads_live`: the dedup window's rebuild reads only records the store still
//!   serves (`Store::retains`). Off: `CountsOnlyUnread`, every restart after a restore counting
//!   the damaged record it replaced (`leader0_dedup_rebuild_unread_total` above 0 with nothing for
//!   a scrub to find); with `rebuild_skips_unread` off too, `Restarts`, as the code was before.
//! - `rebuild_skips_unread`: the dedup window's rebuild skips a record that does not read,
//!   warns and counts it (`leader0_dedup_rebuild_unread_total`), and the node starts; the copy
//!   still does not read, so it is not served (`serve_validated`) until a scrub restores it.
//!   Off (it was the code before: the read's error returned): `Restarts`, a node with one
//!   damaged sealed record in the window down until an operator wipes it.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;

/// A node's copy: `None` (it never held the batch), or which bytes (0 or 1, two versions under
/// one identity) and whether they read.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Copy {
    ident: u8,
    reads: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    copies: [Option<Copy>; NODES],
    /// What each node acknowledged, for good (the identity it answered for).
    acked: [Option<u8>; NODES],
    /// Nodes whose own disk damaged their copy.
    hit: [bool; NODES],
    /// Copies a scrub found damaged.
    noted: [bool; NODES],
    /// Copies a restore replaced, not damaged since.
    restored: [bool; NODES],
    /// Whether the damage each node's disk took last was in its active segment.
    in_active: [bool; NODES],
    /// A damaged record a restore took the place of, still on disk: whether it is in the
    /// active segment.
    left: [Option<bool>; NODES],
    /// A start the node's log refused.
    refused: [bool; NODES],
    /// A start whose rebuild counted as unread a record the store no longer serves.
    miscounted: [bool; NODES],
    /// Damage still to come (bounds the state space).
    damages: u8,
}

struct Scrub {
    serve_validated: bool,
    same_ident: bool,
    keep_until_replaced: bool,
    replay_keeps_replacement: bool,
    seal_before_restore: bool,
    rebuild_reads_live: bool,
    rebuild_skips_unread: bool,
    damages: u8,
}

impl Model for Scrub {
    type State = State;

    fn init(&self) -> Vec<State> {
        // node 0 and 1 acknowledged bytes 0, node 2 holds bytes 1 under the same identity (a
        // conflict not yet resolved), or lacks the batch
        let c = |ident| Some(Copy { ident, reads: true });
        let mut out = vec![];
        for third in [c(1), None] {
            out.push(State {
                copies: [c(0), c(0), third],
                acked: [Some(0), Some(0), third.map(|c| c.ident)],
                hit: [false; NODES],
                noted: [false; NODES],
                restored: [false; NODES],
                in_active: [false; NODES],
                left: [None; NODES],
                refused: [false; NODES],
                miscounted: [false; NODES],
                damages: self.damages,
            });
        }
        out
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // what m serves of its copy (Control::Fetch, Store::try_get)
        let served = |m: usize| s.copies[m].filter(|c| c.reads || !self.serve_validated);
        for n in 0..NODES {
            // Damage(n)
            if let Some(c) = s.copies[n]
                && c.reads
                && s.damages > 0
            {
                for in_active in [false, true] {
                    let mut t = *s;
                    t.copies[n] = Some(Copy { reads: false, ..c });
                    t.hit[n] = true;
                    t.restored[n] = false;
                    t.in_active[n] = in_active;
                    t.damages -= 1;
                    out.push(t);
                }
            }
            // Scrub(n)
            if let Some(c) = s.copies[n]
                && !c.reads
                && !s.noted[n]
            {
                let mut t = *s;
                t.noted[n] = true;
                if !self.keep_until_replaced {
                    t.copies[n] = None;
                }
                out.push(t);
            }
            for m in (0..NODES).filter(|&m| m != n) {
                let Some(theirs) = served(m) else { continue };
                // Repair(n, m): n lacks the batch (it never had it, or a scrub forgot it)
                if s.copies[n].is_none() {
                    let mut t = *s;
                    t.copies[n] = Some(theirs);
                    t.acked[n] = t.acked[n].or(Some(theirs.ident));
                    t.noted[n] = false;
                    out.push(t);
                }
                // Restore(n, m)
                if let Some(ours) = s.copies[n]
                    && s.noted[n]
                    && (theirs.ident == ours.ident || !self.same_ident)
                {
                    let mut t = *s;
                    t.copies[n] = Some(theirs);
                    t.noted[n] = false;
                    t.restored[n] = theirs.reads;
                    // (sealed first, the damaged record is in a sealed segment)
                    t.left[n] = Some(s.in_active[n] && !self.seal_before_restore);
                    out.push(t);
                }
            }
            // Restart(n). (Not with damage in the active segment: its recovery fails closed.)
            let reads = s.copies[n].is_some_and(|c| c.reads);
            let sealed_damage = s.copies[n].is_some_and(|c| !c.reads) && !s.in_active[n];
            if (reads || sealed_damage) && !s.refused[n] {
                let mut t = *s;
                let skips = self.rebuild_skips_unread;
                // (the record a restore replaced, read: unread, so refused or counted)
                let stale = s.left[n].is_some() && !self.rebuild_reads_live;
                t.refused[n] = s.left[n] == Some(true) || (stale || sealed_damage) && !skips;
                t.miscounted[n] = stale && skips;
                if s.restored[n] && !self.replay_keeps_replacement {
                    t.copies[n] = s.copies[n].map(|c| Copy { reads: false, ..c });
                }
                if t != *s {
                    out.push(t);
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        for n in 0..NODES {
            let c = s.copies[n];
            if c.is_some_and(|c| !c.reads) && !s.hit[n] {
                return Err("NoSpread");
            }
            if let (Some(c), Some(a)) = (c, s.acked[n])
                && c.ident != a
            {
                return Err("KeepsAcked");
            }
            if s.acked[n].is_some() && c.is_none() {
                return Err("NeverLacks");
            }
            if s.restored[n] && !c.is_some_and(|c| c.reads) {
                return Err("StaysRestored");
            }
            if s.refused[n] {
                return Err("Restarts");
            }
            if s.miscounted[n] {
                return Err("CountsOnlyUnread");
            }
        }
        Ok(())
    }
}

/// The rules, in the order of the module's list, each on but those in `off`.
fn run(off: &[usize]) -> CheckResult {
    let on = |i| !off.contains(&i);
    check_safety(&Scrub {
        serve_validated: on(0),
        same_ident: on(1),
        keep_until_replaced: on(2),
        replay_keeps_replacement: on(3),
        seal_before_restore: on(4),
        rebuild_reads_live: on(5),
        rebuild_skips_unread: on(6),
        damages: 3,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Scrub",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("scrub/MC_scrub", None, || run(&[])),
        case("scrub/MC_scrub_serves_damage", Some("NoSpread"), || {
            run(&[0])
        }),
        case("scrub/MC_scrub_any_bytes", Some("KeepsAcked"), || run(&[1])),
        case("scrub/MC_scrub_forgets", Some("NeverLacks"), || run(&[2])),
        case(
            "scrub/MC_scrub_replay_keeps_first",
            Some("StaysRestored"),
            || run(&[3]),
        ),
        case("scrub/MC_scrub_no_seal", Some("Restarts"), || run(&[4])),
        case(
            "scrub/MC_scrub_rebuild_reads_all",
            Some("CountsOnlyUnread"),
            || run(&[5]),
        ),
        case(
            "scrub/MC_scrub_rebuild_reads_all_refuses",
            Some("Restarts"),
            || run(&[5, 6]),
        ),
        case(
            "scrub/MC_scrub_rebuild_refuses_unread",
            Some("Restarts"),
            || run(&[6]),
        ),
    ]
}
