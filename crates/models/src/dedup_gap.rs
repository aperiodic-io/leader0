//! `DedupGap`: the nodes' dedup window (`crates/node/src/dedup.rs`) against batches stranded
//! past a gap of a writer log. A writer `P` pipelines two batches; a refusal of the
//! first leaves the second stored past a gap no reader crosses, and the producer tells both
//! refused (`fails_younger`); its application sends their events again in a new epoch,
//! under the same dedup ids. A second feed `Q` (a producer replica, the A/B feed) sends one of
//! the same events. One node holds every copy (which node a batch reaches is `Replication`'s).
//!
//! Rules, each a switch:
//! - `release` (option B): a batch of a writer's newer epoch, on its arrival and before its own
//!   check, takes out of the window the keys that batches of the writer's older epochs past their
//!   contiguous end claimed (they can never be read).
//!   The code: `LocalNode::release_stranded` over `Store::stranded_by`, from `begin_local`
//!   (a client's batch) and `Node::replicate` (a peer's copy); a node alone's rebuild of the
//!   window skips what `Store::stranded` says lies past such a gap.
//! - `readable_only` (option A): a batch's keys are recorded only once it is readable (at or
//!   below its log's contiguous end), and on reaching it then.
//!
//! - `dead` (B's ceiling, tried and failing): the stranded ids go once the gap can no longer
//!   be filled, `1` when `P`'s epochs are fenced for good (its key revoked: at the refusal),
//!   `2` once the gap outlives the window (at any step after the refusal). Either is too late
//!   for a `Q` copy dropped before it: what a node dropped as a duplicate it no longer has.
//!
//! - `acked_only` (`drop_acked_only`, the Replication model in crates/models/src/mesh_a.rs,
//!   `Claim::Acked`): a key is dropped only against a claim whose batch the node saw
//!   acknowledged. One node holds every copy here, so a batch is acknowledged as it is stored:
//!   the rule changes no step of this model, and the ceiling of `release` is the same under it
//!   (a stranded batch was acknowledged by the node; its producer's gap, not the ack, is why no
//!   one reads it). `MC_gap_release_for_good` is pinned under it, `..._claimed` without.
//! - `late` (`Late`): a batch of `P` is acknowledged some steps after it is stored (its fan-out's
//!   other copies are on their way), and may be acknowledged after the release took its claim.
//!   `Present`: the ack confirms the claims the window still holds and brings none back
//!   (`Dedup::confirm`). `Inserts`: ids enter the window on the ack whatever became of the claim;
//!   the stranded batch's come back, and the resend is dropped against a copy no one reads.
//!   Both allow a second copy stored before the first's ack (`MC_one_index` in mesh_a.rs), so
//!   neither checks `OneCopy`.
//!
//! Checks: `OneCopy` (no event read twice), `AckedAreRead` (once nothing moves, every event
//! acked to `P`'s application or to `Q` is read).

use crate::checker::{Case, Model, check_safety};

/// Events: x = 0, y = 1; `Q` sends y.
const E: u8 = 2;
const SEQS: usize = 3;
const AIR: u8 = 0;
const OK: u8 = 1;
/// Stored and not yet acknowledged (`Late`).
const STORED: u8 = 2;
const REFUSED: u8 = 3;
/// A slot stored with its event dropped as a duplicate.
const DROPPED: u8 = 9;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Flight {
    epoch: u8,
    seq: u8,
    ev: u8,
    outcome: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) struct State {
    epoch: u8,
    next_seq: u8,
    pending: u8,
    flight: [Option<Flight>; 2],
    /// `P`'s slots by epoch and sequence: 0 none, event + 1, or `DROPPED`.
    slots: [[u8; SEQS]; 2],
    /// `Q`'s one batch: 0 not yet, event + 1 stored, `DROPPED` stored with y dropped.
    q: u8,
    q_sent: bool,
    /// Per key, who claimed it: 0 none, `1 + epoch * SEQS + seq` for `P`, 7 for `Q`.
    window: [u8; E as usize],
    /// `Late`: the keys whose claim is confirmed acknowledged, and `P`'s slots (`epoch * SEQS +
    /// seq`) stored whose ack is still to come.
    confirmed: u8,
    unacked: u8,
    /// Epochs the stream refuses `P` in from now on.
    refusing: u8,
    refusals: u8,
    acked: u8,
    /// Gap: per epoch the sequence of its refused batch + 1.
    gap: [u8; 2],
}

pub(crate) struct DedupGap {
    release: bool,
    readable_only: bool,
    /// The refusal lasts for every epoch of `P` (its token revoked for good): its application
    /// cannot send again.
    for_good: bool,
    dead: u8,
    acked_only: bool,
    late: Late,
}

/// When a stored batch of `P` is acknowledged, and what its ack does to the window.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Late {
    /// As it is stored.
    No,
    /// Later, confirming the claims still there (`Dedup::confirm`).
    Present,
    /// Later, putting its ids in the window (tried and failing).
    Inserts,
}

/// `P`'s ids claimed past the gaps of its epochs below `epoch` leave the window.
fn release_below(s: &mut State, epoch: usize) {
    for k in 0..E as usize {
        let w = s.window[k];
        if (1..Q).contains(&w) {
            let (we, wseq) = (((w - 1) as usize) / SEQS, ((w - 1) as usize) % SEQS);
            if we < epoch && wseq >= contiguous(&s.slots[we]) {
                s.window[k] = 0;
                s.confirmed &= !(1 << k);
            }
        }
    }
}

const Q: u8 = 7;

fn contiguous(slots: &[u8; SEQS]) -> usize {
    slots.iter().take_while(|&&v| v != 0).count()
}

impl DedupGap {
    /// The node takes `ev` claimed by `who` at a slot readable or not: stored as the event, or
    /// as dropped if the window holds its key.
    fn take(&self, s: &mut State, ev: u8, who: u8, readable: bool) -> u8 {
        let k = ev as usize;
        if self.late != Late::No {
            if s.confirmed & (1 << k) != 0 {
                return DROPPED;
            }
            // (`Q`'s one batch is acknowledged as it is stored)
            if who == Q || self.late == Late::Present {
                s.window[k] = who;
            }
            s.confirmed |= ((who == Q) as u8) << k;
            return ev + 1;
        }
        // (a claim stands from its batch's ack, which on one node is its store: `acked_only`
        // drops against the same claims)
        if s.window[k] != 0 && (!self.acked_only || s.window[k] == Q || self.stored(s, s.window[k]))
        {
            return DROPPED;
        }
        if readable || !self.readable_only {
            s.window[k] = who;
        }
        ev + 1
    }

    /// The batch that claimed a key as `who` is stored on the node (acknowledged by it).
    fn stored(&self, s: &State, who: u8) -> bool {
        let (e, seq) = (((who - 1) as usize) / SEQS, ((who - 1) as usize) % SEQS);
        s.slots[e][seq] != 0
    }

    /// The ack of `P`'s batch at `slot` arrives (`Late`).
    fn ack(&self, s: &mut State, slot: usize) {
        s.unacked &= !(1 << slot);
        let (epoch, seq) = ((slot / SEQS) as u8, (slot % SEQS) as u8);
        let v = s.slots[epoch as usize][seq as usize];
        if v != DROPPED {
            let k = (v - 1) as usize;
            if self.late == Late::Inserts && s.window[k] == 0 {
                s.window[k] = 1 + slot as u8;
            }
            s.confirmed |= ((s.window[k] != 0) as u8) << k;
        }
        for f in s.flight.iter_mut().flatten() {
            if (f.epoch, f.seq) == (epoch, seq) {
                f.outcome = OK;
            }
        }
    }

    /// `readable_only`: the keys of `P`'s slots that became readable, recorded (a key another
    /// claimed meanwhile is a second copy read).
    fn settle(&self, s: &mut State) {
        if !self.readable_only {
            return;
        }
        for e in 0..2 {
            for seq in 0..contiguous(&s.slots[e]) {
                let v = s.slots[e][seq];
                if v != DROPPED && s.window[(v - 1) as usize] == 0 {
                    s.window[(v - 1) as usize] = 1 + (e * SEQS + seq) as u8;
                }
            }
        }
    }

    fn read(s: &State) -> [u8; E as usize] {
        let mut n = [0u8; E as usize];
        for e in 0..2 {
            for &v in s.slots[e].iter().take_while(|&&v| v != 0) {
                if v != DROPPED {
                    n[(v - 1) as usize] += 1;
                }
            }
        }
        if s.q != 0 && s.q != DROPPED {
            n[(s.q - 1) as usize] += 1;
        }
        n
    }
}

impl Model for DedupGap {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            epoch: 0,
            next_seq: 0,
            pending: (1 << E) - 1,
            flight: [None; 2],
            slots: [[0; SEQS]; 2],
            q: 0,
            q_sent: false,
            window: [0; E as usize],
            confirmed: 0,
            unacked: 0,
            refusing: 0,
            refusals: 0,
            acked: 0,
            gap: [0; 2],
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // P sends its next event (window 2)
        if s.pending != 0
            && (s.next_seq as usize) < SEQS
            && let Some(i) = s.flight.iter().position(Option::is_none)
        {
            let ev = s.pending.trailing_zeros() as u8;
            let mut ns = *s;
            ns.pending &= !(1 << ev);
            let f = Flight {
                epoch: s.epoch,
                seq: s.next_seq,
                ev,
                outcome: AIR,
            };
            ns.flight[i] = Some(f);
            ns.next_seq += 1;
            out.push(ns);
        }
        // a batch of P arrives
        for i in 0..2 {
            let Some(f) = s.flight[i].filter(|f| f.outcome == AIR) else {
                continue;
            };
            let e = f.epoch as usize;
            let refused = |ns: &mut State| ns.flight[i].as_mut().unwrap().outcome = REFUSED;
            if s.refusing & (1 << e) != 0 {
                let mut ns = *s;
                refused(&mut ns);
                out.push(ns);
                continue;
            }
            if s.refusals == 0 && e == 0 {
                let mut ns = *s;
                ns.refusals = 1;
                ns.refusing |= if self.for_good { 3 } else { 1 };
                if self.dead == 1 && self.for_good {
                    release_below(&mut ns, 2);
                }
                refused(&mut ns);
                out.push(ns);
            }
            let mut ns = *s;
            // (once an epoch, at its first batch stored: `Store::stranded_by`)
            if self.release && s.slots[e] == [0; SEQS] {
                release_below(&mut ns, e);
            }
            let readable = (f.seq as usize) <= contiguous(&ns.slots[e]);
            let who = 1 + (e * SEQS) as u8 + f.seq;
            ns.slots[e][f.seq as usize] = self.take(&mut ns, f.ev, who, readable);
            self.settle(&mut ns);
            ns.flight[i].as_mut().unwrap().outcome = match self.late {
                Late::No => OK,
                _ => {
                    ns.unacked |= 1 << (e * SEQS + f.seq as usize);
                    STORED
                }
            };
            out.push(ns);
        }
        // a batch of P stored is acknowledged (`Late`)
        for slot in (0..2 * SEQS).filter(|b| s.unacked & (1 << b) != 0) {
            let mut ns = *s;
            self.ack(&mut ns, slot);
            out.push(ns);
        }
        // the gap outlives the window
        if self.dead == 2 && s.refusals > 0 {
            let mut ns = *s;
            // (of an epoch P left: a gap of its current one may still fill, within any window)
            release_below(&mut ns, s.epoch as usize);
            if ns != *s {
                out.push(ns);
            }
        }
        // P takes its oldest batch's outcome
        let oldest = (0..2)
            .filter_map(|i| s.flight[i].map(|f| (i, f)))
            .min_by_key(|(_, f)| (f.epoch, f.seq));
        // (one past a refusal is told refused, its own ack come or not)
        let past = |f: &Flight| s.gap[f.epoch as usize] != 0 && f.seq >= s.gap[f.epoch as usize];
        let told = |f: &Flight| f.outcome != AIR && (f.outcome != STORED || past(f));
        if let Some((i, f)) = oldest.filter(|(_, f)| told(f)) {
            let mut ns = *s;
            ns.flight[i] = None;
            let e = f.epoch as usize;
            if past(&f) {
                ns.pending |= 1 << f.ev; // told refused: sent again
            } else if f.outcome == OK {
                ns.acked |= 1 << f.ev;
            } else {
                ns.gap[e] = f.seq + 1;
                ns.pending |= 1 << f.ev;
                if ns.epoch == 0 {
                    (ns.epoch, ns.next_seq) = (1, 0);
                }
            }
            out.push(ns);
        }
        // Q's batch of y arrives (acked: stored, or its event a duplicate)
        if !s.q_sent {
            let mut ns = *s;
            ns.q = self.take(&mut ns, 1, Q, true);
            ns.q_sent = true;
            ns.acked |= 1 << 1;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        let read = Self::read(s);
        if self.late == Late::No && read.iter().any(|&n| n > 1) {
            return Err("OneCopy");
        }
        if !has_next && (0..E).any(|k| s.acked & (1 << k) != 0 && read[k as usize] == 0) {
            return Err("AckedAreRead");
        }
        Ok(())
    }
}

fn run(release: bool, readable_only: bool, for_good: bool) -> crate::checker::CheckResult {
    run_dead(release, readable_only, for_good, 0)
}

fn run_claimed(for_good: bool) -> crate::checker::CheckResult {
    check_safety(&DedupGap {
        release: true,
        readable_only: false,
        for_good,
        dead: 0,
        acked_only: false,
        late: Late::No,
    })
}

fn run_late(late: Late) -> crate::checker::CheckResult {
    check_safety(&DedupGap {
        release: true,
        readable_only: false,
        for_good: false,
        dead: 0,
        acked_only: true,
        late,
    })
}

fn run_dead(
    release: bool,
    readable_only: bool,
    for_good: bool,
    dead: u8,
) -> crate::checker::CheckResult {
    check_safety(&DedupGap {
        release,
        readable_only,
        for_good,
        dead,
        acked_only: true,
        late: Late::No,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> crate::checker::CheckResult| Case {
        name,
        spec: "DedupGap",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("dedup/MC_gap", Some("AckedAreRead"), || {
            run(false, false, false)
        }),
        case("dedup/MC_gap_release", None, || run(true, false, false)),
        // A: P's y stored past its gap, Q's y stored, x fills the gap: y read twice.
        case("dedup/MC_gap_readable_only", Some("OneCopy"), || {
            run(false, true, false)
        }),
        // B's ceiling: P refused for good never sends a newer epoch, so Q's y, dropped
        // against P's stranded y, is never read.
        case(
            "dedup/MC_gap_release_for_good",
            Some("AckedAreRead"),
            || run(true, false, true),
        ),
        // the claim taken at once (the code before `drop_acked_only`): the same
        case(
            "dedup/MC_gap_release_for_good_claimed",
            Some("AckedAreRead"),
            || run_claimed(true),
        ),
        case("dedup/MC_gap_release_claimed", None, || run_claimed(false)),
        // the same, the stranded ids released when P's key is revoked: Q's y dropped before
        case(
            "dedup/MC_gap_release_at_fence",
            Some("AckedAreRead"),
            || run_dead(true, false, true, 1),
        ),
        // the same, released once the gap outlives the window: as late, and later
        case(
            "dedup/MC_gap_release_on_expiry",
            Some("AckedAreRead"),
            || run_dead(true, false, true, 2),
        ),
        // and neither breaks B where P comes back
        case("dedup/MC_gap_release_dead", None, || {
            run_dead(true, false, false, 2)
        }),
        // P's y stored past its gap and released by x's resend, then acknowledged: its ack
        // brings nothing back, and y's resend is stored
        case("dedup/MC_gap_late_ack", None, || run_late(Late::Present)),
        // ids put in the window by the ack, with no claim before it: y's resend is dropped
        case(
            "dedup/MC_gap_late_ack_inserts",
            Some("AckedAreRead"),
            || run_late(Late::Inserts),
        ),
    ]
}

#[cfg(test)]
mod model {
    use super::*;

    /// Why: each rule's config fails with the invariant it keeps, and those with it on hold
    /// (crates/models' `pr` run checks the same; here a change to the model that turns a config
    /// green or red fails a test too).
    #[test]
    fn each_config_gives_its_expected_outcome() {
        for c in cases() {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
        // (every step is there: a batch acknowledged as it is stored takes one, not two)
        assert_eq!(run(true, false, false).distinct, 159);
    }

    /// Why: what `MC_gap_late_ack` holds rests on where a late ack finds its claim: a batch of
    /// `P` claims its key as it is stored (`Dedup::confirm` needs the claim there) and confirms
    /// nothing before its ack; ids the ack puts in (`Inserts`) are claimed by that batch and no
    /// earlier. `Q`'s one batch is acknowledged as it is stored.
    #[test]
    fn a_late_ack_confirms_the_claim_its_batch_made() {
        let who = 1 + 2; // (epoch 0, sequence 2)
        for (late, claimed) in [(Late::Present, who), (Late::Inserts, 0)] {
            let m = DedupGap {
                release: true,
                readable_only: false,
                for_good: false,
                dead: 0,
                acked_only: true,
                late,
            };
            let mut s = m.init()[0];
            s.slots[0][2] = m.take(&mut s, 0, who, false);
            assert_eq!((s.window, s.confirmed), ([claimed, 0], 0));
            m.ack(&mut s, 2);
            assert_eq!((s.window, s.confirmed), ([who, 0], 0b01));
            assert_eq!(m.take(&mut s, 1, Q, true), 2);
            assert_eq!((s.window, s.confirmed), ([who, Q], 0b11));
            assert_eq!(m.take(&mut s, 0, Q, true), DROPPED);
        }
    }
}
