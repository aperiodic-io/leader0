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
//!   (a client's batch) and `LocalNode::release_for` (a peer's copy); a restart's rebuild of the
//!   window and repair's record skip what `Store::stranded` says lies past such a gap.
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
//!
//! - `split`: a batch claims its keys as it arrives and is stored (and acknowledged) in a later
//!   step, as the node's group commit does.
//! - `claim_left`, `defer` (with `split`): when a refused batch's follower keeps its ids until
//!   it is settled; `claim_left` is the code's (`Store::stranded`), `defer` was tried.
//!
//! - `every_path`, `before_store` (with `split`): the release is made by every path that stores a
//!   batch of a newer epoch, repair's too, and in one step before the batch is stored. The code:
//!   `LocalNode::release_for` in `store_unexpired`, and `begin_local`. Off: an epoch counts as
//!   arrived with nothing released (`every_path`), or with the release still to come
//!   (`before_store`).
//!
//! - `past_pending` (with `lead`): an older epoch releases past its first sequence that is
//!   neither stored nor being written. Off: nothing of a log whose gap is still being written.
//!   The code: `Store::stranded_by`.
//!
//! `lead`: `P`'s first batch of epoch 1, of no dedup id, is being written from the start and
//! stored whenever; its keyed batches follow it.
//!
//! `own`: the refusal is of the first batch alone (too large, say), not of its epoch.
//!
//! Checks: `OneCopy` (no event read twice), `AckedAreRead` (once nothing moves, every event
//! acked to `P`'s application or to `Q` is read).

use crate::checker::{Case, Model, check_safety};

/// Events: x = 0, y = 1; `Q` sends y.
const E: u8 = 2;
const SEQS: usize = 3;
const AIR: u8 = 0;
const OK: u8 = 1;
const REFUSED: u8 = 3;
/// `split`: arrived, not yet stored.
const WRITING: u8 = 4;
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
    /// Epochs the stream refuses `P` in from now on.
    refusing: u8,
    refusals: u8,
    acked: u8,
    /// Gap: per epoch the sequence of its refused batch + 1.
    gap: [u8; 2],
    /// `split`: `P`'s slots claimed and not yet stored, a bit each.
    writing: u8,
    /// `split`: the newer epoch arrived and released what was stored.
    released: bool,
}

pub(crate) struct DedupGap {
    release: bool,
    readable_only: bool,
    /// The refusal lasts for every epoch of `P` (its token revoked for good): its application
    /// cannot send again.
    for_good: bool,
    dead: u8,
    acked_only: bool,
    split: bool,
    claim_left: bool,
    defer: bool,
    own: bool,
    every_path: bool,
    before_store: bool,
    lead: bool,
    past_pending: bool,
}

/// `P`'s ids claimed past the gaps of its epochs below `epoch` leave the window.
fn release_below(s: &mut State, epoch: usize, past_pending: bool) {
    for k in 0..E as usize {
        let w = s.window[k];
        if (1..Q).contains(&w) {
            let (we, wseq) = (((w - 1) as usize) / SEQS, ((w - 1) as usize) % SEQS);
            // (not one still being written, nor past one: its gap may fill)
            let end = durable(s, we);
            let writing = |seq: usize| s.writing & bit(we, seq) != 0;
            let past = match past_pending {
                true => wseq >= contiguous(&s.slots[we]),
                false => wseq >= end && (end == SEQS || !writing(end)),
            };
            if we < epoch && past && !writing(wseq) {
                s.window[k] = 0;
            }
        }
    }
}

const Q: u8 = 7;

fn bit(epoch: usize, seq: usize) -> u8 {
    1 << (epoch * SEQS + seq)
}

/// The stored slots of `epoch` from its start, without a gap.
fn durable(s: &State, epoch: usize) -> usize {
    (0..contiguous(&s.slots[epoch]))
        .take_while(|&seq| s.writing & bit(epoch, seq) == 0)
        .count()
}

fn contiguous(slots: &[u8; SEQS]) -> usize {
    slots.iter().take_while(|&&v| v != 0).count()
}

impl DedupGap {
    /// The node takes `ev` claimed by `who` at a slot readable or not: stored as the event, or
    /// as dropped if the window holds its key.
    fn take(&self, s: &mut State, ev: u8, who: u8, readable: bool) -> u8 {
        let k = ev as usize;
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
        s.slots[e][seq] != 0 && s.writing & bit(e, seq) == 0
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
            for &v in &s.slots[e][..durable(s, e)] {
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
            next_seq: self.lead as u8,
            pending: (1 << E) - 1,
            flight: [None; 2],
            slots: [[if self.lead { DROPPED } else { 0 }, 0, 0], [0; SEQS]],
            q: 0,
            // (two feeds' copies still being written are both kept, by design: no `Q` then)
            q_sent: self.split,
            window: [0; E as usize],
            refusing: 0,
            refusals: 0,
            acked: 0,
            gap: [0; 2],
            writing: self.lead as u8,
            released: false,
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
            if s.refusals == 0 && e == 0 && (!self.own || f.seq == self.lead as u8) {
                let mut ns = *s;
                ns.refusals = 1;
                ns.refusing |= match () {
                    _ if self.own => 0,
                    _ if self.for_good => 3,
                    _ => 1,
                };
                if self.dead == 1 && self.for_good {
                    release_below(&mut ns, 2, self.past_pending);
                }
                refused(&mut ns);
                out.push(ns);
            }
            // (`own`: the first batch is only ever refused)
            if self.own && e == 0 && f.seq == self.lead as u8 {
                continue;
            }
            let mut ns = *s;
            if self.release && !(self.split && ns.released) {
                if self.every_path && self.before_store {
                    release_below(&mut ns, e, self.past_pending);
                }
                ns.released = self.split && e > 0 && !(self.defer && ns.writing & 0b111 != 0);
            }
            let readable = (f.seq as usize) <= contiguous(&ns.slots[e]);
            let who = 1 + (e * SEQS) as u8 + f.seq;
            ns.slots[e][f.seq as usize] = self.take(&mut ns, f.ev, who, readable);
            self.settle(&mut ns);
            ns.flight[i].as_mut().unwrap().outcome = OK;
            if self.split {
                ns.writing |= bit(e, f.seq as usize);
                ns.flight[i].as_mut().unwrap().outcome = WRITING;
            }
            out.push(ns);
        }
        // `lead`: the keyless first batch is stored
        if self.lead && s.writing & bit(0, 0) != 0 {
            let mut ns = *s;
            ns.writing &= !bit(0, 0);
            out.push(ns);
        }
        // a batch of P is stored, in either order, and acknowledged
        for i in 0..2 {
            let Some(f) = s.flight[i].filter(|f| f.outcome == WRITING) else {
                continue;
            };
            let (e, seq) = (f.epoch as usize, f.seq as usize);
            let mut ns = *s;
            ns.writing &= !bit(e, seq);
            ns.flight[i].as_mut().unwrap().outcome = OK;
            if !self.before_store && self.every_path {
                release_below(&mut ns, e, self.past_pending);
            }
            let left = ns.released && e == 0 && seq >= durable(&ns, e);
            let k = f.ev as usize;
            if self.claim_left && left && ns.window[k] == 1 + (e * SEQS + seq) as u8 {
                ns.window[k] = 0;
            }
            out.push(ns);
        }
        // the gap outlives the window
        if self.dead == 2 && s.refusals > 0 {
            let mut ns = *s;
            // (of an epoch P left: a gap of its current one may still fill, within any window)
            release_below(&mut ns, s.epoch as usize, self.past_pending);
            if ns != *s {
                out.push(ns);
            }
        }
        // P takes its oldest batch's outcome
        let oldest = (0..2)
            .filter_map(|i| s.flight[i].map(|f| (i, f)))
            .min_by_key(|(_, f)| (f.epoch, f.seq));
        if let Some((i, f)) = oldest.filter(|(_, f)| f.outcome != AIR && f.outcome != WRITING) {
            let mut ns = *s;
            ns.flight[i] = None;
            let e = f.epoch as usize;
            if s.gap[e] != 0 && f.seq >= s.gap[e] {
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
        if read.iter().any(|&n| n > 1) {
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
        split: false,
        claim_left: false,
        defer: false,
        own: false,
        every_path: true,
        before_store: true,
        lead: false,
        past_pending: true,
    })
}

/// `release` over writes of two steps.
fn run_split(claim_left: bool, defer: bool, own: bool) -> crate::checker::CheckResult {
    check_safety(&DedupGap {
        release: true,
        readable_only: false,
        for_good: false,
        dead: 0,
        acked_only: true,
        split: true,
        claim_left,
        defer,
        own,
        every_path: true,
        before_store: true,
        lead: false,
        past_pending: true,
    })
}

/// `claim_left`, a rule of the release turned off.
fn run_release(every_path: bool, before_store: bool) -> crate::checker::CheckResult {
    check_safety(&DedupGap {
        release: true,
        readable_only: false,
        for_good: false,
        dead: 0,
        acked_only: true,
        split: true,
        claim_left: true,
        defer: false,
        own: false,
        every_path,
        before_store,
        lead: false,
        past_pending: true,
    })
}

/// Every rule of the release, behind a first batch still being written.
fn run_lead(past_pending: bool) -> crate::checker::CheckResult {
    check_safety(&DedupGap {
        release: true,
        readable_only: false,
        for_good: false,
        dead: 0,
        acked_only: true,
        split: true,
        claim_left: true,
        defer: false,
        own: false,
        every_path: true,
        before_store: true,
        lead: true,
        past_pending,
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
        split: false,
        claim_left: false,
        defer: false,
        own: false,
        every_path: true,
        before_store: true,
        lead: false,
        past_pending: true,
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
        case("dedup/MC_gap_split", Some("AckedAreRead"), || {
            run_split(false, false, false)
        }),
        case("dedup/MC_gap_split_defer", Some("AckedAreRead"), || {
            run_split(false, true, true)
        }),
        case("dedup/MC_gap_split_one_path", Some("AckedAreRead"), || {
            run_release(false, true)
        }),
        case("dedup/MC_gap_split_late", Some("AckedAreRead"), || {
            run_release(true, false)
        }),
        case("dedup/MC_gap_lead", Some("AckedAreRead"), || {
            run_lead(false)
        }),
        case("dedup/MC_gap_lead_past_pending", None, || run_lead(true)),
        case("dedup/MC_gap_split_claim_left", None, || {
            run_split(true, false, false)
        }),
        case("dedup/MC_gap_split_claim_left_own", None, || {
            run_split(true, false, true)
        }),
    ]
}
