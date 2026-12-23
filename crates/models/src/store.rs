//! The store's models: segment cleaner, copy bound, dormant streams, log floor, and retired logs.

use crate::checker::{Case, CheckResult, Model, check_safety};

// ============================================================================
// Cleaner
// ============================================================================

mod cleaner {
    use super::*;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum Old {
        Live,
        Forgotten,
        Moved,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum CopyRec {
        None,
        Logged,
        Live,
        Dead,
        Forgotten,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum Step {
        Idle,
        Checked,
        Written,
        Done,
        Died,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        old: Old,
        copy: CopyRec,
        step: Step,
        gone: bool,
    }

    pub(super) struct Cleaner {
        pub(super) tolerant: bool,
        pub(super) check_all: bool,
    }

    impl Model for Cleaner {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                old: Old::Live,
                copy: CopyRec::None,
                step: Step::Idle,
                gone: false,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // Check
            if s.step == Step::Idle {
                let mut ns = *s;
                ns.step = if s.old == Old::Live {
                    Step::Checked
                } else {
                    Step::Done
                };
                out.push(ns);
            }
            // Write
            if s.step == Step::Checked {
                let mut ns = *s;
                ns.copy = CopyRec::Logged;
                ns.step = Step::Written;
                out.push(ns);
            }
            // Moved
            if s.step == Step::Written {
                let mut ns = *s;
                if s.old == Old::Live {
                    ns.old = Old::Moved;
                    ns.copy = CopyRec::Live;
                    ns.step = Step::Done;
                } else if self.tolerant {
                    ns.copy = CopyRec::Dead;
                    ns.step = Step::Done;
                } else {
                    ns.step = Step::Died;
                }
                out.push(ns);
            }
            // Forget
            if s.old == Old::Live || s.copy == CopyRec::Live {
                let mut ns = *s;
                if s.old == Old::Live {
                    ns.old = Old::Forgotten;
                }
                if s.copy == CopyRec::Live {
                    ns.copy = CopyRec::Forgotten;
                }
                ns.gone = true;
                out.push(ns);
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            if s.step == Step::Died {
                return Err("TaskLives");
            }
            if self.check_all {
                if s.old == Old::Live && s.copy == CopyRec::Live {
                    return Err("ServedOnce");
                }
                if s.gone && (s.old == Old::Live || s.copy == CopyRec::Live) {
                    return Err("ForgottenIsNotServed");
                }
                if s.step == Step::Done && s.copy == CopyRec::Logged {
                    return Err("NothingHeldUp");
                }
            }
            Ok(())
        }
    }
}

// ============================================================================
// CleanerCrash: the cleaner's copy across a crash, the checkpoints and the drop
// ============================================================================

/// One retained batch `B` in a segment the cap drops: the cleaner copies it forward
/// (`Node::copy_forward`), the pass drops the old segment (`Log::drop_until_with`), checkpoints
/// come and go (`Node::checkpoint`), another task may forget `B` (a read's trim) and the node
/// may crash at any step, losing what was not synced (write caching: the copy's record is
/// acknowledged before its fsync). The restart is `Store::replay`: the checkpoint, then the
/// log past it. A switch per rule of the code; each off fails an invariant.
mod cleaner_crash {
    use super::*;

    /// Where the store has `B`'s old record: served, forgotten (trimmed), copied away, or
    /// dropped with its segment at a replay.
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum Old {
        Live,
        Forgotten,
        Moved,
    }

    /// The copy's record as the store has it: none, logged but not told (`Wal::copy`
    /// returned, `Store::moved` not yet), serving `B`, dead (`moved` found `B` forgotten, or a
    /// replay found it a duplicate: `dead`), forgotten after it served.
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum Copy {
        None,
        Logged,
        Live,
        Dead,
        Forgotten,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum Disk {
        None,
        Unsynced,
        Synced,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum Step {
        Idle,
        Checked,
        Written,
        Copied,
        Flushed,
        Dropped,
    }

    /// What a checkpoint holds of `B` (`Store::begin_checkpoint`): its old record's state, the
    /// copy's if the store knew it (`covers`: `moved` had run, so the copy's LSN is in `ram`,
    /// `dead` or below `contiguous`, and a replay skips it), and whether `B` was forgotten.
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    struct Snap {
        old: Old,
        copy: Copy,
        covers: bool,
        gone: bool,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        old: Old,
        copy: Copy,
        /// The node goes by a forget of `B` (a crash takes back one no checkpoint holds: the
        /// next pass forgets it again).
        gone: bool,
        /// `B` was forgotten at some point: not having it is no loss.
        forgot: bool,
        step: Step,
        old_seg: bool,
        disk: Disk,
        cp: Snap,
        /// A checkpoint begun (its snapshot), and whether the log synced since it began.
        taking: Option<(Snap, bool)>,
        crashed: bool,
    }

    pub(super) struct CleanerCrash {
        /// Write caching: the copy's record is written unsynced (`flush_delay_ms > 0`).
        pub(super) caching: bool,
        /// `Log::drop_until_with` flushes before its manifest drops the segment.
        pub(super) drop_flushes: bool,
        /// `Node::checkpoint` syncs the log between `begin_checkpoint` and `end_checkpoint`.
        pub(super) checkpoint_syncs: bool,
        /// `Store::replay` forgets the segments retention dropped after the checkpoint
        /// (`drop_segment` of `gone`), before it replays the log.
        pub(super) replay_drops_gone: bool,
        /// `Store::replay` takes a record of a batch it holds (same range and bytes) as logged
        /// twice: `dead`, the first kept.
        pub(super) replay_dup_dead: bool,
        /// No checkpoint is in flight from the cleaner's check to `moved`: `copy_forward` runs
        /// in the retention pass, which holds `LocalNode::pass` and checkpoints between copy
        /// groups only (`relieve_in_pass`, after `moved`); `relieve` checkpoints only if it gets
        /// `pass` (`try_lock`).
        pub(super) outside_copy: bool,
    }

    fn snap(s: &State) -> Snap {
        let covers = matches!(s.copy, Copy::Live | Copy::Dead | Copy::Forgotten);
        Snap {
            old: s.old,
            copy: if covers { s.copy } else { Copy::None },
            covers,
            gone: s.gone,
        }
    }

    impl CleanerCrash {
        /// `Store::replay` from the checkpoint and what the disk kept.
        fn recover(&self, s: &mut State) {
            let cp = s.cp;
            s.old = cp.old;
            s.copy = cp.copy;
            s.gone = cp.gone;
            if self.replay_drops_gone && !s.old_seg && s.old == Old::Live {
                s.old = Old::Moved;
            }
            if !cp.covers && s.disk != Disk::None {
                s.copy = if s.old == Old::Live && self.replay_dup_dead {
                    Copy::Dead
                } else {
                    Copy::Live
                };
            }
            s.step = Step::Copied; // the pass is gone; the next one starts over
            s.taking = None;
            s.crashed = true;
        }
    }

    impl Model for CleanerCrash {
        type State = State;

        fn init(&self) -> Vec<State> {
            let cp = Snap {
                old: Old::Live,
                copy: Copy::None,
                covers: false,
                gone: false,
            };
            vec![State {
                old: Old::Live,
                copy: Copy::None,
                gone: false,
                forgot: false,
                step: Step::Idle,
                old_seg: true,
                disk: Disk::None,
                cp,
                taking: None,
                crashed: false,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            let mut push = |f: &dyn Fn(&mut State)| {
                let mut ns = *s;
                f(&mut ns);
                out.push(ns);
            };
            // (the copy's steps, from the check to `moved`, overlap no checkpoint)
            let copying = matches!(s.step, Step::Idle | Step::Checked | Step::Written);
            if !s.crashed && !(self.outside_copy && copying && s.taking.is_some()) {
                match s.step {
                    // Check: `Store::retains`
                    Step::Idle => push(&|ns| {
                        ns.step = if ns.old == Old::Live {
                            Step::Checked
                        } else {
                            Step::Copied
                        }
                    }),
                    // Write: `Wal::copy`
                    Step::Checked => push(&|ns| {
                        ns.copy = Copy::Logged;
                        ns.disk = if self.caching {
                            Disk::Unsynced
                        } else {
                            Disk::Synced
                        };
                        ns.step = Step::Written;
                    }),
                    // Moved: `Store::moved` (Cleaner, Tolerant)
                    Step::Written => push(&|ns| {
                        if ns.old == Old::Live {
                            ns.old = Old::Moved;
                            ns.copy = Copy::Live;
                        } else {
                            ns.copy = Copy::Dead;
                        }
                        ns.step = Step::Copied;
                    }),
                    // the drop's flush, then its manifest (`Log::drop_until_with`): what the
                    // segment holds that is still retained was copied
                    Step::Copied if s.old != Old::Live => push(&|ns| {
                        if self.drop_flushes && ns.disk == Disk::Unsynced {
                            ns.disk = Disk::Synced;
                        }
                        ns.step = Step::Flushed;
                    }),
                    Step::Flushed => push(&|ns| {
                        ns.old_seg = false;
                        ns.step = Step::Dropped;
                    }),
                    _ => {}
                }
            }
            // Forget: another task trims `B` wherever it is served
            if s.old == Old::Live || s.copy == Copy::Live {
                push(&|ns| {
                    if ns.old == Old::Live {
                        ns.old = Old::Forgotten;
                    }
                    if ns.copy == Copy::Live {
                        ns.copy = Copy::Forgotten;
                    }
                    ns.gone = true;
                    ns.forgot = true;
                });
            }
            // the deferred flush (write caching)
            if s.disk == Disk::Unsynced {
                push(&|ns| ns.disk = Disk::Synced);
            }
            // a checkpoint: begin, the log's sync, end
            match s.taking {
                None if !(self.outside_copy && matches!(s.step, Step::Checked | Step::Written)) => {
                    push(&|ns| ns.taking = Some((snap(ns), false)))
                }
                Some((snap, false)) if self.checkpoint_syncs => push(&|ns| {
                    if ns.disk == Disk::Unsynced {
                        ns.disk = Disk::Synced;
                    }
                    ns.taking = Some((snap, true));
                }),
                Some((snap, synced)) if synced || !self.checkpoint_syncs => push(&|ns| {
                    ns.cp = snap;
                    ns.taking = None;
                }),
                _ => {}
            }
            // a crash: what was unsynced reached the disk or not
            if !s.crashed {
                push(&|ns| self.recover(ns));
                if s.disk == Disk::Unsynced {
                    push(&|ns| {
                        ns.disk = Disk::None;
                        self.recover(ns);
                    });
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            let old = s.old == Old::Live;
            let copy = s.copy == Copy::Live;
            // the store points at a record the disk does not have
            if (old && !s.old_seg) || (copy && s.disk == Disk::None) {
                return Err("PointsAtNothing");
            }
            if old && copy {
                return Err("ServedOnce");
            }
            if s.gone && (old || copy) {
                return Err("ForgottenIsNotServed");
            }
            if !s.forgot && !old && !copy {
                return Err("NoLoss");
            }
            Ok(())
        }
    }
}

// ============================================================================
// CopyBound
// ============================================================================

mod copy_bound {
    use super::*;

    const MAX_SEGS: usize = 24;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) enum Rule {
        Taken,
        Pass,
        None,
        /// The root fix of an earlier change: copies go to segments of their own, and a pass drops the
        /// freest segment (the most room the stream does not hold, the oldest of those).
        Emptiest,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    struct SegEntry {
        live: u64,
        used: u8,
    }

    impl SegEntry {
        const ZERO: Self = Self { live: 0, used: 0 };
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        log_len: u8,
        log: [SegEntry; MAX_SEGS],
        next: u8,
        taken: u16,
        copied: u16,
        cut: u16,
        credit: u16,
        starts: u8,
        rewrites: u8,
    }

    pub(super) struct CopyBound {
        /// Deletes' rewrites (`Node::retain_segments`, `copy_forward(whole, true)`): each
        /// copies the whole log, in order, at once (none of it is the cap's to drop).
        pub(super) rewrites: u8,
        /// The rule's switch: a rewrite's copies spend the credit (the code before
        /// `Node::rewritten_bytes`). Must fail `KeepsWhatFits`.
        pub(super) rewrite_spends: bool,
        pub(super) cap: u16,
        pub(super) seg: u16,
        pub(super) retain: u8,
        pub(super) mix: &'static [u8],
        pub(super) steps: u16,
        pub(super) restarts: u8,
        pub(super) seeded: bool,
        pub(super) capped: bool,
        pub(super) rule: Rule,
        pub(super) check_within_cap: bool,
        pub(super) check_writes_once_more: bool,
        pub(super) check_no_hoard: bool,
        pub(super) check_keeps_what_fits: bool,
        pub(super) check_copies_once: bool,
        pub(super) check_keeps_all: bool,
    }

    fn used_sum(segs: &[SegEntry]) -> u16 {
        segs.iter().map(|e| u16::from(e.used)).sum()
    }

    fn live_union(segs: &[SegEntry]) -> u64 {
        segs.iter().fold(0u64, |acc, e| acc | e.live)
    }

    fn newest(mut mask: u64, n: u16) -> u64 {
        let mut out = 0u64;
        let mut left = n;
        while left > 0 && mask != 0 {
            let top = 63 - mask.leading_zeros();
            let bit = 1u64 << top;
            out |= bit;
            mask &= !bit;
            left -= 1;
        }
        out
    }

    fn free(e: &SegEntry) -> u16 {
        u16::from(e.used) - e.live.count_ones() as u16
    }

    /// `Clean` of the spec: drops the freest segment (the oldest of those) and copies what the
    /// stream holds in it to a segment of its own, until the log is within the cap. Returns the
    /// new length and how many events were copied. The stream holds no more than `retain` <=
    /// `cap`, so while the log is over the cap some segment has room and the loop ends.
    fn clean(segs: &mut [SegEntry], mut len: usize, cap: u16) -> (usize, u16) {
        let mut copied = 0u16;
        while used_sum(&segs[..len]) > cap {
            let i = (0..len)
                .max_by_key(|&i| (free(&segs[i]), std::cmp::Reverse(i)))
                .expect("a log over its cap has a segment");
            let g = segs[i];
            segs.copy_within(i + 1..len, i);
            len -= 1;
            let n = g.live.count_ones() as u16;
            if n != 0 {
                segs[len] = SegEntry {
                    live: g.live,
                    used: n as u8,
                };
                len += 1;
                copied += n;
            }
        }
        (len, copied)
    }

    impl CopyBound {
        fn earned(&self, credit: u16) -> u16 {
            if self.capped {
                self.cap.min(credit + self.seg)
            } else {
                credit + self.seg
            }
        }

        fn wanted(&self, segs: &[SegEntry], n: usize, earned: u16) -> u64 {
            let held = live_union(&segs[..n]);
            match self.rule {
                Rule::Taken => newest(held, earned),
                Rule::Pass => newest(held, used_sum(&segs[..n]) / 2),
                Rule::None | Rule::Emptiest => held,
            }
        }

        fn fits(&self, segs: &[SegEntry], n: usize, earned: u16) -> bool {
            let w = self.wanted(segs, n, earned);
            used_sum(&segs[n..]) + w.count_ones() as u16 <= self.cap
        }

        fn drops(&self, segs: &[SegEntry], earned: u16) -> usize {
            for n in 0..=segs.len() {
                if self.fits(segs, n, earned) {
                    return n;
                }
            }
            segs.len()
        }
    }

    impl Model for CopyBound {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                log_len: 0,
                log: [SegEntry::ZERO; MAX_SEGS],
                next: 0,
                taken: 0,
                copied: 0,
                cut: 0,
                credit: self.cap,
                starts: 0,
                rewrites: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // Rewrite: the log, copied whole in its order, is the same log; only the credit
            // can change (`Node::copy_room` leaves out `rewritten_bytes`)
            if s.rewrites < self.rewrites {
                let mut ns = *s;
                ns.rewrites += 1;
                if self.rewrite_spends {
                    ns.credit = s
                        .credit
                        .saturating_sub(used_sum(&s.log[..s.log_len as usize]));
                }
                out.push(ns);
            }

            // Restart
            if s.starts < self.restarts {
                let mut ns = *s;
                ns.starts += 1;
                ns.credit = if self.seeded { self.cap } else { self.seg };
                out.push(ns);
            }

            // Pass(k)
            if s.taken < self.steps * self.seg {
                let earned = self.earned(s.credit);
                for &k in self.mix {
                    let mut own = [SegEntry::ZERO; MAX_SEGS + 1];
                    let old_len = s.log_len as usize;
                    own[..old_len].copy_from_slice(&s.log[..old_len]);
                    let new_live = if k == 0 {
                        0u64
                    } else {
                        ((1u64 << k) - 1) << u32::from(s.next)
                    };
                    own[old_len] = SegEntry {
                        live: new_live,
                        used: self.seg as u8,
                    };
                    let all_len = old_len + 1;

                    let keep = newest(live_union(&own[..all_len]), u16::from(self.retain));
                    for seg in &mut own[..all_len] {
                        seg.live &= keep;
                    }

                    if self.rule == Rule::Emptiest {
                        let (len, c) = clean(&mut own, all_len, self.cap);
                        let mut new_log = [SegEntry::ZERO; MAX_SEGS];
                        new_log[..len].copy_from_slice(&own[..len]);
                        out.push(State {
                            log_len: len as u8,
                            log: new_log,
                            next: s.next + k,
                            taken: s.taken + self.seg,
                            copied: s.copied + c,
                            ..*s
                        });
                        continue;
                    }

                    let n = self.drops(&own[..all_len], earned);
                    let held = live_union(&own[..n]);
                    let wanted = self.wanted(&own[..all_len], n, earned);
                    let rest_used = used_sum(&own[n..all_len]);
                    let kept = newest(wanted, self.cap - rest_used);
                    let kept_count = kept.count_ones() as u16;
                    let cut_count = (held & !kept).count_ones() as u16;

                    let mut new_log = [SegEntry::ZERO; MAX_SEGS];
                    let rest_len = all_len - n;
                    new_log[..rest_len].copy_from_slice(&own[n..all_len]);
                    let mut new_len = rest_len;
                    if kept != 0 {
                        new_log[new_len] = SegEntry {
                            live: kept,
                            used: kept_count as u8,
                        };
                        new_len += 1;
                    }

                    out.push(State {
                        log_len: new_len as u8,
                        log: new_log,
                        next: s.next + k,
                        taken: s.taken + self.seg,
                        copied: s.copied + kept_count,
                        cut: s.cut + cut_count,
                        credit: if self.rule == Rule::Taken {
                            earned - kept_count
                        } else {
                            s.credit
                        },
                        ..*s
                    });
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            if self.check_within_cap && used_sum(&s.log[..s.log_len as usize]) > self.cap {
                return Err("WithinCap");
            }
            if self.check_writes_once_more
                && s.copied > s.taken + self.cap * (u16::from(s.starts) + 1)
            {
                return Err("WritesOnceMore");
            }
            if self.check_no_hoard && s.credit > self.cap {
                return Err("NoHoard");
            }
            if self.check_keeps_what_fits && 4 * u16::from(self.retain) <= self.cap && s.cut != 0 {
                return Err("KeepsWhatFits");
            }
            if self.check_copies_once && s.copied > s.taken {
                return Err("CopiesOnce");
            }
            if self.check_keeps_all && s.cut != 0 {
                return Err("KeepsAll");
            }
            Ok(())
        }
    }
}

// ============================================================================
// Dormant
// ============================================================================

mod dormant {
    use super::*;

    const MAX_STREAMS: usize = 2;

    /// Bitmask of 1-indexed record positions `1..=n` (0 if `n == 0`).
    #[inline]
    const fn up_to(n: u8) -> u8 {
        if n == 0 { 0 } else { (1u8 << (n + 1)) - 2 }
    }

    /// Bitmask of 1-indexed record positions `> n`.
    #[inline]
    const fn above(n: u8) -> u8 {
        !((1u8 << (n + 1)) - 1)
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    struct Cp {
        cold: u8,
        contig: u8,
        ram: u8,
        dead: u8,
    }

    impl Cp {
        const NONE: Self = Self {
            cold: 0,
            contig: 0,
            ram: 0,
            dead: 0,
        };
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    struct Pend {
        active: bool,
        streams: u8,
        sums: [u8; MAX_STREAMS],
        floors: [u8; MAX_STREAMS],
        cp: Cp,
    }

    impl Pend {
        const NONE: Self = Self {
            active: false,
            streams: 0,
            sums: [0; MAX_STREAMS],
            floors: [0; MAX_STREAMS],
            cp: Cp::NONE,
        };
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        log_len: u8,
        /// Bit `i` (for `i in 1..=log_len`) is 0 for stream 0, 1 for stream 1.
        log_stream: u8,
        /// Bit `i` (for `i in 1..=log_len`) is set iff record `i` is marked durable.
        marked: u8,
        /// Bit `i` (for `i in 1..=log_len`) is set iff record `i` was forgotten.
        forgot: u8,
        absorbed: u8,
        hot: u8,
        dirty: u8,
        crashes: u8,
        ram: [u8; MAX_STREAMS],
        floor: [u8; MAX_STREAMS],
        db: [u8; MAX_STREAMS],
        dbfloor: [u8; MAX_STREAMS],
        cp: Cp,
        pend: Pend,
        /// One begun before `pend` and still in flight (`one_at_a_time` off).
        older: Pend,
    }

    impl State {
        #[inline]
        fn stream_of(&self, i: u8) -> usize {
            usize::from((self.log_stream >> i) & 1)
        }

        #[inline]
        fn of(&self, st: usize) -> u8 {
            let idx = up_to(self.log_len);
            if st == 0 {
                idx & !self.log_stream
            } else {
                idx & self.log_stream
            }
        }

        #[inline]
        fn contig(&self) -> u8 {
            let mf = self.marked | self.forgot;
            let mut n = 0u8;
            while n < self.log_len && (mf & (1u8 << (n + 1))) != 0 {
                n += 1;
            }
            n
        }
    }

    pub(super) struct Dormant {
        pub(super) num_streams: usize,
        pub(super) max_len: u8,
        pub(super) max_crashes: u8,
        pub(super) clear_at_collect: bool,
        pub(super) skip_forgotten: bool,
        pub(super) evict_in_flight_guard: bool,
        pub(super) forget_below_floor: bool,
        /// A checkpoint dropped unwritten (`Abandon`: its caller cancelled between
        /// `begin_checkpoint` and `end_checkpoint`, a task aborted mid-pass) counts its streams
        /// as changed again, as a failed write does (`checkpoint::Begun`'s drop). Off: they
        /// stay counted as written, and the next checkpoint covers their records without them.
        pub(super) abandon_restores: bool,
        /// A checkpoint begins once the one before it ended (`Store::begin`). Off: two are in
        /// flight, and the one begun first, written last, undoes the other.
        pub(super) one_at_a_time: bool,
    }

    impl Model for Dormant {
        type State = State;

        fn init(&self) -> Vec<State> {
            debug_assert!(self.max_len <= 6);
            let all_streams = (1u8 << self.num_streams) - 1;
            vec![State {
                log_len: 0,
                log_stream: 0,
                marked: 0,
                forgot: 0,
                absorbed: 0,
                hot: all_streams,
                dirty: 0,
                crashes: 0,
                ram: [0; MAX_STREAMS],
                floor: [0; MAX_STREAMS],
                db: [0; MAX_STREAMS],
                dbfloor: [0; MAX_STREAMS],
                cp: Cp::NONE,
                pend: Pend::NONE,
                older: Pend::NONE,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            let gt_abs = above(s.absorbed);

            // Per-stream actions: Write(st), Evict(st), Wake(st)
            for st in 0..self.num_streams {
                let sbit = 1u8 << st;
                let is_hot = (s.hot & sbit) != 0;

                // Write(st)
                if s.log_len < self.max_len && is_hot {
                    let mut ns = *s;
                    ns.log_len += 1;
                    if st == 1 {
                        ns.log_stream |= 1u8 << ns.log_len;
                    }
                    out.push(ns);
                }

                // Evict(st)
                if (!(s.pend.active || s.older.active) || !self.evict_in_flight_guard)
                    && is_hot
                    && (s.dirty & sbit) == 0
                    && (s.of(st) & gt_abs) == 0
                {
                    let mut ns = *s;
                    ns.hot &= !sbit;
                    ns.ram[st] = 0;
                    ns.floor[st] = 0;
                    out.push(ns);
                }

                // Wake(st)
                if !is_hot {
                    let mut ns = *s;
                    ns.hot |= sbit;
                    ns.ram[st] = s.db[st];
                    ns.floor[st] = s.dbfloor[st];
                    out.push(ns);
                }
            }

            // Per-record actions: Mark(i), Forget(i), Trim(i)
            for i in 1..=s.log_len {
                let ibit = 1u8 << i;
                let st = s.stream_of(i);
                let sbit = 1u8 << st;

                // Mark(i)
                if (s.marked & ibit) == 0 {
                    let mut ns = *s;
                    ns.marked |= ibit;
                    let old = self.forget_below_floor && i <= s.floor[st];
                    if old {
                        ns.forgot |= ibit;
                    } else {
                        ns.ram[st] |= ibit;
                    }
                    ns.dirty |= sbit;
                    out.push(ns);
                }

                // Forget(i) and Trim(i)
                if (s.marked & !s.forgot & ibit) != 0 && (s.hot & sbit) != 0 {
                    // Forget(i)
                    {
                        let mut ns = *s;
                        ns.forgot |= ibit;
                        ns.ram[st] &= !ibit;
                        ns.dirty |= sbit;
                        out.push(ns);
                    }
                    // Trim(i)
                    {
                        let mut ns = *s;
                        let gone = s.of(st) & s.marked & up_to(i);
                        ns.forgot |= gone;
                        ns.ram[st] &= !gone;
                        if i > ns.floor[st] {
                            ns.floor[st] = i;
                        }
                        ns.dirty |= sbit;
                        out.push(ns);
                    }
                }
            }

            // Absorb
            if s.absorbed < s.log_len && ((s.marked | s.forgot) & (1u8 << (s.absorbed + 1))) != 0 {
                let mut ns = *s;
                ns.absorbed += 1;
                for st in 0..self.num_streams {
                    let drop_up_to = ns.absorbed.min(s.floor[st]);
                    ns.ram[st] &= !up_to(drop_up_to);
                }
                out.push(ns);
            }

            // Collect
            if !s.pend.active || (!self.one_at_a_time && !s.older.active) {
                let ch = s.hot & s.dirty;
                let mut sums = [0u8; MAX_STREAMS];
                let mut floors = [0u8; MAX_STREAMS];
                for st in 0..self.num_streams {
                    if (ch & (1u8 << st)) != 0 {
                        sums[st] = s.ram[st];
                        floors[st] = s.floor[st];
                    }
                }
                let mut ns = *s;
                if s.pend.active {
                    ns.older = s.pend;
                }
                ns.pend = Pend {
                    active: true,
                    streams: ch,
                    sums,
                    floors,
                    cp: Cp {
                        cold: s.absorbed,
                        contig: s.contig(),
                        ram: (s.marked & !s.forgot) & gt_abs,
                        dead: s.forgot,
                    },
                };
                if self.clear_at_collect {
                    ns.dirty &= !ch;
                }
                out.push(ns);
            }

            // Commit, of an older one
            if s.older.active {
                let mut ns = *s;
                for st in 0..self.num_streams {
                    if (s.older.streams & (1u8 << st)) != 0 {
                        ns.db[st] = s.older.sums[st];
                        ns.dbfloor[st] = s.older.floors[st];
                    }
                }
                ns.cp = s.older.cp;
                ns.older = Pend::NONE;
                out.push(ns);
            }

            // Commit & CommitFails
            if s.pend.active {
                // Commit
                {
                    let mut ns = *s;
                    for st in 0..self.num_streams {
                        if (s.pend.streams & (1u8 << st)) != 0 {
                            ns.db[st] = s.pend.sums[st];
                            ns.dbfloor[st] = s.pend.floors[st];
                        }
                    }
                    ns.cp = s.pend.cp;
                    ns.pend = Pend::NONE;
                    if !self.clear_at_collect {
                        ns.dirty &= !s.pend.streams;
                    }
                    out.push(ns);
                }
                // CommitFails
                {
                    let mut ns = *s;
                    ns.dirty |= s.pend.streams;
                    ns.pend = Pend::NONE;
                    out.push(ns);
                }
                // Abandon: dropped unwritten (`checkpoint::Begun`'s drop; restoring, it is
                // CommitFails's step)
                if !self.abandon_restores {
                    let mut ns = *s;
                    ns.pend = Pend::NONE;
                    out.push(ns);
                }
            }

            // Crash
            if s.crashes < self.max_crashes {
                let mut ns = *s;
                ns.crashes += 1;
                ns.marked = up_to(s.log_len);
                let gt_min = above(s.cp.cold.max(s.cp.contig));
                let mut new_forgot = s.cp.dead;
                for st in 0..self.num_streams {
                    let mut replayed = s.of(st) & gt_min & !s.cp.ram;
                    if self.skip_forgotten {
                        replayed &= !s.cp.dead;
                    }
                    let old = if self.forget_below_floor {
                        replayed & up_to(s.dbfloor[st])
                    } else {
                        0
                    };
                    new_forgot |= old;
                    ns.ram[st] = s.db[st] | (replayed & !old);
                }
                let all_streams = (1u8 << self.num_streams) - 1;
                ns.forgot = new_forgot;
                ns.absorbed = s.cp.cold;
                ns.hot = all_streams;
                ns.floor = s.dbfloor;
                ns.dirty = all_streams;
                (ns.pend, ns.older) = (Pend::NONE, Pend::NONE);
                out.push(ns);
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            let idx = up_to(s.log_len);
            if (s.marked & !idx) != 0 || (s.forgot & !s.marked) != 0 || s.absorbed > s.log_len {
                return Err("TypeOK");
            }
            for st in 0..self.num_streams {
                if (s.hot & (1u8 << st)) != 0 {
                    let serves = s.of(st) & s.marked & !s.forgot;
                    if s.ram[st] != serves {
                        return Err("Exact");
                    }
                }
            }
            Ok(())
        }
    }
}

// ============================================================================
// LogFloor
// ============================================================================

mod log_floor {
    use super::*;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    enum Step {
        Copy,
        Vacated,
        Dropped,
        Done,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        own: bool,
        prior: u8,
        old: u8,
        retained: u8,
        held: u8,
        forgot: u8,
        copied: u8,
        lo: u8,
        hi: u8,
        gone: u8,
        span: u8,
        awake: bool,
        step: Step,
        trimmed: u8,
    }

    /// Which logs in RAM `vacate` reads the run of (`Store::vacate`).
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) enum RamVacate {
        /// every one with a range in the segment (the code before this rule: an index search each)
        All,
        /// those `unsure`: holding batches outside the segment below its range's end there,
        /// as a stream out of RAM is woken for (`unsure_log`)
        Unsure,
        /// none (the rule turned off: a copy's range end stays and the floor passes it)
        None,
    }

    pub(super) struct LogFloor {
        pub(super) max_seq: u8,
        pub(super) vacate_wakes: bool,
        pub(super) ram_vacate: RamVacate,
        pub(super) floor_at_end: bool,
        pub(super) ranges: bool,
        pub(super) retire_below_held: bool,
        pub(super) check_never_taken_again: bool,
        pub(super) check_floor_is_what_went: bool,
        pub(super) check_never_held_not_gone: bool,
        pub(super) check_cursor_not_stuck: bool,
    }

    #[inline]
    fn max_bit(mask: u8) -> u8 {
        if mask == 0 {
            0
        } else {
            7 - mask.leading_zeros() as u8
        }
    }

    #[inline]
    fn min_bit(mask: u8) -> u8 {
        mask.trailing_zeros() as u8
    }

    /// Bitmask for `{q in Seqs : lo <= q && q < hi}` (empty when `lo >= hi`).
    #[inline]
    fn range_mask(lo: u8, hi: u8) -> u8 {
        if lo >= hi {
            0
        } else {
            (1u8 << hi) - (1u8 << lo)
        }
    }

    fn subsets(mask: u8, out: &mut Vec<u8>) {
        out.clear();
        let mut sub = mask;
        loop {
            out.push(sub);
            if sub == 0 {
                break;
            }
            sub = (sub - 1) & mask;
        }
    }

    impl LogFloor {
        #[inline]
        fn retire(&self, g: u8, h: u8) -> u8 {
            if !self.retire_below_held || g == 0 {
                return g;
            }
            let max_g = max_bit(g);
            let limit = if h == 0 { max_g } else { max_g.min(min_bit(h)) };
            let below = if limit <= 1 { 0 } else { (1u8 << limit) - 2 };
            g | below
        }

        #[inline]
        fn refused(&self, s: &State, q: u8) -> bool {
            if self.ranges {
                (s.gone & (1u8 << q)) != 0
            } else {
                q < s.trimmed
            }
        }
    }

    impl Model for LogFloor {
        type State = State;

        fn init(&self) -> Vec<State> {
            debug_assert!(self.max_seq <= 6);
            let seqs_mask = (1u8 << (self.max_seq + 1)) - 2;
            let mut out = Vec::new();
            let mut old_sets = Vec::new();
            let mut prior_sets = Vec::new();
            let mut never_sets = Vec::new();
            subsets(seqs_mask, &mut old_sets);

            for &old in &old_sets {
                if old == 0 {
                    continue;
                }
                let lo = min_bit(old);
                let hi = max_bit(old) + 1;
                // All prefixes of `old` (empty, plus elements <= q for each q in old)
                let mut wents = Vec::with_capacity(5);
                wents.push(0u8);
                let mut acc = 0u8;
                for q in 1..=self.max_seq {
                    if (old & (1u8 << q)) != 0 {
                        acc |= 1u8 << q;
                        wents.push(acc);
                    }
                }

                subsets(seqs_mask & !old, &mut never_sets);

                for own in [false, true] {
                    for &went in &wents {
                        let rem = old & !went;
                        subsets(rem, &mut prior_sets);
                        let trimmed = if went == 0 { 0 } else { max_bit(went) + 1 };
                        for &prior in &prior_sets {
                            let retained = if own { rem & !prior } else { 0 };
                            for &never in &never_sets {
                                let held = (seqs_mask & !went) & !never;
                                let gone = self.retire(went, held);
                                out.push(State {
                                    own,
                                    prior,
                                    old,
                                    retained,
                                    held,
                                    forgot: went,
                                    copied: prior,
                                    lo,
                                    hi,
                                    gone,
                                    span: 0,
                                    awake: true,
                                    step: Step::Copy,
                                    trimmed,
                                });
                            }
                        }
                    }
                }
            }
            out
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // Copy(q)
            if s.step == Step::Copy {
                let todo = s.retained & !s.copied;
                for q in 1..=self.max_seq {
                    if (todo & (1u8 << q)) != 0 {
                        let mut ns = *s;
                        ns.copied |= 1u8 << q;
                        ns.awake = true;
                        out.push(ns);
                    }
                }
                // Vacate
                if todo == 0 {
                    let mut ns = *s;
                    let lt_hi = if s.hi <= 1 { 0 } else { (1u8 << s.hi) - 2 };
                    let unsure = ((s.held & !s.old) | s.copied) & lt_hi != 0;
                    ns.awake = s.awake || (self.vacate_wakes && unsure);
                    let left = (s.old & s.held) & !s.copied;
                    // (a stream woken for it is read; one in RAM by the rule)
                    let read = match self.ram_vacate {
                        _ if !s.awake => ns.awake,
                        RamVacate::All => true,
                        RamVacate::Unsure => unsure,
                        RamVacate::None => false,
                    };
                    if read {
                        if left == 0 {
                            ns.hi = 0;
                        } else {
                            ns.hi = max_bit(left) + 1;
                            ns.lo = min_bit(left);
                        }
                    }
                    ns.step = Step::Vacated;
                    out.push(ns);
                }
            }

            // Drop
            if s.step == Step::Vacated {
                let mut ns = *s;
                let dropped = (s.old & s.held) & !s.copied;
                ns.forgot |= dropped;
                ns.held &= !dropped;
                ns.span = if dropped == 0 {
                    0
                } else {
                    range_mask(min_bit(dropped), max_bit(dropped) + 1)
                };
                if s.awake {
                    ns.trimmed = s.trimmed.max(s.hi);
                    ns.gone = self.retire(s.gone | range_mask(s.lo, s.hi), ns.held);
                    ns.step = Step::Done;
                } else {
                    ns.step = Step::Dropped;
                }
                out.push(ns);
            }

            // Evict
            if s.awake {
                let mut ns = *s;
                ns.awake = false;
                out.push(ns);
            }

            // Wake
            if !s.awake {
                let mut ns = *s;
                ns.awake = true;
                if s.step == Step::Dropped {
                    ns.trimmed = if self.floor_at_end || s.held == 0 {
                        s.trimmed.max(s.hi)
                    } else {
                        s.trimmed.max(s.hi.min(min_bit(s.held)))
                    };
                    ns.gone = self.retire(s.gone | range_mask(s.lo, s.hi), s.held);
                    ns.step = Step::Done;
                }
                out.push(ns);
            }

            // Retry(q)
            if s.awake && s.step == Step::Done {
                for q in 1..=self.max_seq {
                    if (s.held & (1u8 << q)) == 0 && !self.refused(s, q) {
                        let mut ns = *s;
                        ns.held |= 1u8 << q;
                        out.push(ns);
                    }
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            let seqs_mask = (1u8 << (self.max_seq + 1)) - 2;
            if (s.held & !seqs_mask) != 0
                || (s.forgot & !seqs_mask) != 0
                || (s.copied & !(s.retained | s.prior)) != 0
                || (s.gone & !seqs_mask) != 0
                || (s.span & !seqs_mask) != 0
            {
                return Err("TypeOK");
            }
            if self.check_never_taken_again && (s.held & s.forgot) != 0 {
                return Err("NeverTakenAgain");
            }
            if self.check_floor_is_what_went && s.step != Step::Dropped {
                let bound = if s.forgot == 0 {
                    0
                } else {
                    max_bit(s.forgot) + 1
                };
                if s.trimmed > bound {
                    return Err("FloorIsWhatWent");
                }
            }
            if self.check_never_held_not_gone && s.step != Step::Dropped {
                for q in 1..=self.max_seq {
                    let qbit = 1u8 << q;
                    if ((s.held | s.forgot) & qbit) == 0 && self.refused(s, q) {
                        let in_span = (s.span & qbit) != 0;
                        let below_all_held = s.held == 0 || q < min_bit(s.held);
                        if !in_span && !below_all_held {
                            return Err("NeverHeldNotGone");
                        }
                    }
                }
            }
            if self.check_cursor_not_stuck && s.step != Step::Dropped {
                for q in 1..=self.max_seq {
                    let below_all_held = s.held == 0 || q < min_bit(s.held);
                    let below_some_forgot = s.forgot != 0 && q < max_bit(s.forgot);
                    if below_all_held && below_some_forgot && !self.refused(s, q) {
                        return Err("CursorNotStuck");
                    }
                }
            }
            Ok(())
        }
    }
}

// ============================================================================
// Retire
// ============================================================================

mod retire {
    use super::*;

    const NUM_LOGS: usize = 2;
    const MAX_LEN: usize = 5;
    const NONE: u8 = 0xFF;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    struct Rec {
        f: u8,
        since: u8,
    }

    impl Rec {
        const NONE: Self = Self { f: NONE, since: 0 };
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    struct Pend {
        active: bool,
        sum: [u8; NUM_LOGS],
        out: u8,
        f: [u8; NUM_LOGS],
        since: u8,
        cp: u8,
    }

    impl Pend {
        const NONE: Self = Self {
            active: false,
            sum: [0; NUM_LOGS],
            out: 0,
            f: [0; NUM_LOGS],
            since: 0,
            cp: 0,
        };
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        log_len: u8,
        /// Packed `(log << 4) | seq` per batch.
        log: [u8; MAX_LEN],
        ram: [u8; NUM_LOGS],
        held: u8,
        dirty: bool,
        sum: [u8; NUM_LOGS],
        rec: [Rec; NUM_LOGS],
        /// Bitset of `(l, f, since)` with `l in 0..2`, `f in 0..=5`, `since in 0..=5` (72 bits).
        late: [u8; 9],
        cp: u8,
        pend: Pend,
        since: u8,
        dbsince: u8,
        crashes: u8,
        releases: u8,
    }

    impl State {
        #[inline]
        fn late_bit(l: usize, f: u8, since: u8) -> usize {
            l * 36 + usize::from(f) * 6 + usize::from(since)
        }

        fn late_insert(&mut self, l: usize, f: u8, since: u8) {
            let bit = Self::late_bit(l, f, since);
            self.late[bit / 8] |= 1u8 << (bit % 8);
        }

        fn late_remove(&mut self, l: usize, f: u8, since: u8) {
            let bit = Self::late_bit(l, f, since);
            self.late[bit / 8] &= !(1u8 << (bit % 8));
        }

        fn truth(&self, l: usize) -> u8 {
            let mut seen = 0u8;
            for idx in usize::from(self.since)..usize::from(self.log_len) {
                let entry = self.log[idx];
                if usize::from(entry >> 4) == l {
                    seen |= 1u8 << (entry & 0x0F);
                }
            }
            seen.count_ones() as u8
        }
    }

    #[inline]
    const fn step_frontier(c: u8, seq: u8) -> u8 {
        if seq == c { c + 1 } else { c }
    }

    pub(super) struct Retire {
        pub(super) max_len: u8,
        pub(super) max_crashes: u8,
        pub(super) max_releases: u8,
        pub(super) unchanged: bool,
        pub(super) atomic: bool,
        pub(super) by_since: bool,
        pub(super) restore_on_replay: bool,
    }

    impl Retire {
        #[inline]
        fn valid(&self, s: &State, l: usize) -> bool {
            s.rec[l].f != NONE && (s.rec[l].since == s.since || !self.by_since)
        }

        #[inline]
        fn answer(&self, s: &State, l: usize) -> u8 {
            if s.ram[l] != NONE {
                s.ram[l]
            } else if self.valid(s, l) {
                s.rec[l].f
            } else {
                0
            }
        }
    }

    impl Model for Retire {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                log_len: 0,
                log: [0; MAX_LEN],
                ram: [NONE; NUM_LOGS],
                held: 0,
                dirty: false,
                sum: [NONE; NUM_LOGS],
                rec: [Rec::NONE; NUM_LOGS],
                late: [0; 9],
                cp: 0,
                pend: Pend::NONE,
                since: 0,
                dbsince: 0,
                crashes: 0,
                releases: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // Write(l) & Forget(l)
            for l in 0..NUM_LOGS {
                let lbit = 1u8 << l;
                if s.log_len < self.max_len {
                    let mut ns = *s;
                    let seq = s.truth(l);
                    ns.log[usize::from(s.log_len)] = ((l as u8) << 4) | seq;
                    ns.log_len += 1;
                    ns.ram[l] = step_frontier(self.answer(s, l), seq);
                    ns.held |= lbit;
                    ns.dirty = true;
                    out.push(ns);
                }
                if (s.held & lbit) != 0 {
                    let mut ns = *s;
                    ns.held &= !lbit;
                    ns.dirty = true;
                    out.push(ns);
                }
            }

            // Collect
            if !s.pend.active && s.dirty {
                let mut out_mask = 0u8;
                let mut psum = s.ram;
                for (l, slot) in psum.iter_mut().enumerate() {
                    if *slot != NONE && (s.held & (1u8 << l)) == 0 {
                        out_mask |= 1u8 << l;
                        *slot = NONE;
                    }
                }
                let mut ns = *s;
                ns.pend = Pend {
                    active: true,
                    sum: psum,
                    out: out_mask,
                    f: s.ram,
                    since: s.since,
                    cp: s.log_len,
                };
                ns.dirty = false;
                out.push(ns);
            }

            // Commit & CommitFails
            if s.pend.active {
                // Commit
                {
                    let mut ns = *s;
                    ns.sum = s.pend.sum;
                    ns.dbsince = s.pend.since;
                    ns.cp = s.pend.cp;
                    for l in 0..NUM_LOGS {
                        let lbit = 1u8 << l;
                        if (s.pend.out & lbit) != 0 {
                            let r = Rec {
                                f: s.pend.f[l],
                                since: s.pend.since,
                            };
                            if self.atomic {
                                ns.rec[l] = r;
                            } else {
                                ns.late_insert(l, r.f, r.since);
                            }
                            if !self.unchanged
                                || (s.ram[l] == s.pend.f[l]
                                    && (s.held & lbit) == 0
                                    && s.since == s.pend.since)
                            {
                                ns.ram[l] = NONE;
                            }
                        }
                    }
                    ns.pend = Pend::NONE;
                    out.push(ns);
                }
                // CommitFails
                {
                    let mut ns = *s;
                    ns.pend = Pend::NONE;
                    ns.dirty = true;
                    out.push(ns);
                }
            }

            // WriteLate
            for byte_idx in 0..9 {
                let mut b = s.late[byte_idx];
                while b != 0 {
                    let tz = b.trailing_zeros() as usize;
                    b &= b - 1;
                    let bit = byte_idx * 8 + tz;
                    let l = bit / 36;
                    let rem = bit % 36;
                    let f = (rem / 6) as u8;
                    let since = (rem % 6) as u8;
                    let mut ns = *s;
                    ns.rec[l] = Rec { f, since };
                    ns.late_remove(l, f, since);
                    out.push(ns);
                }
            }

            // Release
            if s.releases < self.max_releases {
                let mut ns = *s;
                ns.releases += 1;
                ns.since = s.log_len;
                for slot in &mut ns.ram {
                    if *slot != NONE {
                        *slot = 0;
                    }
                }
                ns.held = 0;
                ns.dirty = true;
                out.push(ns);
            }

            // Crash
            if s.crashes < self.max_crashes {
                let mut ns = *s;
                ns.crashes += 1;
                ns.since = s.dbsince;
                let mut r = s.sum;
                for i in (s.cp + 1)..=s.log_len {
                    if i <= s.dbsince {
                        continue;
                    }
                    let entry = s.log[usize::from(i - 1)];
                    let l = usize::from(entry >> 4);
                    let seq = entry & 0x0F;
                    let base = if r[l] != NONE {
                        r[l]
                    } else if self.restore_on_replay
                        && s.rec[l].f != NONE
                        && (s.rec[l].since == s.dbsince || !self.by_since)
                    {
                        s.rec[l].f
                    } else {
                        0
                    };
                    r[l] = step_frontier(base, seq);
                }
                ns.ram = r;
                ns.held = 0;
                for (l, &v) in r.iter().enumerate() {
                    if v != NONE {
                        ns.held |= 1u8 << l;
                    }
                }
                ns.dirty = true;
                ns.pend = Pend::NONE;
                ns.late = [0; 9];
                out.push(ns);
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            if s.cp > s.log_len || s.since > s.log_len {
                return Err("TypeOK");
            }
            for l in 0..NUM_LOGS {
                if self.answer(s, l) != s.truth(l) {
                    return Err("Exact");
                }
            }
            Ok(())
        }
    }
}

// ============================================================================
// Case registration
// ============================================================================

const MIX_012: &[u8] = &[0, 1, 2];
const MIX_02: &[u8] = &[0, 2];

fn run_dormant(
    num_streams: usize,
    max_len: u8,
    max_crashes: u8,
    clear_at_collect: bool,
    skip_forgotten: bool,
    evict_in_flight_guard: bool,
    forget_below_floor: bool,
) -> CheckResult {
    run_dormant_with(
        num_streams,
        max_len,
        max_crashes,
        [
            clear_at_collect,
            skip_forgotten,
            evict_in_flight_guard,
            forget_below_floor,
            true,
            true,
        ],
    )
}

/// `run_dormant`'s rules, `abandon_restores` and `one_at_a_time` last.
fn run_dormant_with(
    num_streams: usize,
    max_len: u8,
    max_crashes: u8,
    rules: [bool; 6],
) -> CheckResult {
    let [
        clear_at_collect,
        skip_forgotten,
        evict_in_flight_guard,
        forget_below_floor,
        abandon_restores,
        one_at_a_time,
    ] = rules;
    check_safety(&dormant::Dormant {
        num_streams,
        max_len,
        max_crashes,
        clear_at_collect,
        skip_forgotten,
        evict_in_flight_guard,
        forget_below_floor,
        abandon_restores,
        one_at_a_time,
    })
}

fn run_retire(
    max_len: u8,
    max_crashes: u8,
    max_releases: u8,
    unchanged: bool,
    atomic: bool,
    by_since: bool,
    restore_on_replay: bool,
) -> CheckResult {
    check_safety(&retire::Retire {
        max_len,
        max_crashes,
        max_releases,
        unchanged,
        atomic,
        by_since,
        restore_on_replay,
    })
}

pub fn cases() -> Vec<Case> {
    vec![
        // Cleaner
        Case {
            name: "store/MC_cleaner",
            spec: "Cleaner",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&cleaner::Cleaner {
                    tolerant: true,
                    check_all: true,
                })
            },
        },
        Case {
            name: "store/MC_cleaner_strict",
            spec: "Cleaner",
            source_file: file!(),
            expect: Some("TaskLives"),
            nightly: false,
            run: || {
                check_safety(&cleaner::Cleaner {
                    tolerant: false,
                    check_all: false,
                })
            },
        },
        // CleanerCrash
        Case {
            name: "store/MC_cleaner_crash",
            spec: "CleanerCrash",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&cleaner_crash::CleanerCrash {
                    caching: true,
                    drop_flushes: true,
                    checkpoint_syncs: true,
                    replay_drops_gone: true,
                    replay_dup_dead: true,
                    outside_copy: true,
                })
            },
        },
        Case {
            name: "store/MC_cleaner_crash_synced",
            spec: "CleanerCrash",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&cleaner_crash::CleanerCrash {
                    caching: false,
                    drop_flushes: true,
                    checkpoint_syncs: true,
                    replay_drops_gone: true,
                    replay_dup_dead: true,
                    outside_copy: true,
                })
            },
        },
        Case {
            name: "store/MC_cleaner_crash_drop_unflushed",
            spec: "CleanerCrash",
            source_file: file!(),
            expect: Some("NoLoss"),
            nightly: false,
            run: || {
                check_safety(&cleaner_crash::CleanerCrash {
                    caching: true,
                    drop_flushes: false,
                    checkpoint_syncs: true,
                    replay_drops_gone: true,
                    replay_dup_dead: true,
                    outside_copy: true,
                })
            },
        },
        Case {
            name: "store/MC_cleaner_crash_checkpoint_unsynced",
            spec: "CleanerCrash",
            source_file: file!(),
            expect: Some("PointsAtNothing"),
            nightly: false,
            run: || {
                check_safety(&cleaner_crash::CleanerCrash {
                    caching: true,
                    drop_flushes: true,
                    checkpoint_syncs: false,
                    replay_drops_gone: true,
                    replay_dup_dead: true,
                    outside_copy: true,
                })
            },
        },
        Case {
            name: "store/MC_cleaner_crash_replay_keeps_gone",
            spec: "CleanerCrash",
            source_file: file!(),
            expect: Some("PointsAtNothing"),
            nightly: false,
            run: || {
                check_safety(&cleaner_crash::CleanerCrash {
                    caching: true,
                    drop_flushes: true,
                    checkpoint_syncs: true,
                    replay_drops_gone: false,
                    replay_dup_dead: true,
                    outside_copy: true,
                })
            },
        },
        Case {
            name: "store/MC_cleaner_crash_replay_dup_live",
            spec: "CleanerCrash",
            source_file: file!(),
            expect: Some("ServedOnce"),
            nightly: false,
            run: || {
                check_safety(&cleaner_crash::CleanerCrash {
                    caching: true,
                    drop_flushes: true,
                    checkpoint_syncs: true,
                    replay_drops_gone: true,
                    replay_dup_dead: false,
                    outside_copy: true,
                })
            },
        },
        Case {
            name: "store/MC_cleaner_crash_checkpoint_in_copy",
            spec: "CleanerCrash",
            source_file: file!(),
            expect: Some("ForgottenIsNotServed"),
            nightly: false,
            run: || {
                check_safety(&cleaner_crash::CleanerCrash {
                    caching: true,
                    drop_flushes: true,
                    checkpoint_syncs: true,
                    replay_drops_gone: true,
                    replay_dup_dead: true,
                    outside_copy: false,
                })
            },
        },
        // CopyBound
        Case {
            name: "store/MC_copybound",
            spec: "CopyBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 0,
                    rewrite_spends: false,
                    cap: 8,
                    seg: 2,
                    retain: 7,
                    mix: MIX_012,
                    steps: 9,
                    restarts: 1,
                    seeded: true,
                    capped: true,
                    rule: copy_bound::Rule::Taken,
                    check_within_cap: true,
                    check_writes_once_more: true,
                    check_no_hoard: true,
                    check_keeps_what_fits: false,
                    check_copies_once: false,
                    check_keeps_all: false,
                })
            },
        },
        Case {
            name: "store/MC_copybound_by_pass",
            spec: "CopyBound",
            source_file: file!(),
            expect: Some("KeepsWhatFits"),
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 0,
                    rewrite_spends: false,
                    cap: 8,
                    seg: 2,
                    retain: 2,
                    mix: MIX_012,
                    steps: 9,
                    restarts: 0,
                    seeded: true,
                    capped: true,
                    rule: copy_bound::Rule::Pass,
                    check_within_cap: false,
                    check_writes_once_more: false,
                    check_no_hoard: false,
                    check_keeps_what_fits: true,
                    check_copies_once: false,
                    check_keeps_all: false,
                })
            },
        },
        Case {
            name: "store/MC_copybound_fits",
            spec: "CopyBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 2,
                    rewrite_spends: false,
                    cap: 24,
                    seg: 2,
                    retain: 6,
                    mix: MIX_02,
                    steps: 16,
                    restarts: 1,
                    seeded: true,
                    capped: true,
                    rule: copy_bound::Rule::Taken,
                    check_within_cap: true,
                    check_writes_once_more: true,
                    check_no_hoard: true,
                    check_keeps_what_fits: true,
                    check_copies_once: false,
                    check_keeps_all: false,
                })
            },
        },
        // A delete's rewrite that spends the credit: the passes after it cut what fits.
        Case {
            name: "store/MC_copybound_rewrite_spends",
            spec: "CopyBound",
            source_file: file!(),
            expect: Some("KeepsWhatFits"),
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 2,
                    rewrite_spends: true,
                    cap: 24,
                    seg: 2,
                    retain: 6,
                    mix: MIX_02,
                    steps: 16,
                    restarts: 0,
                    seeded: true,
                    capped: true,
                    rule: copy_bound::Rule::Taken,
                    check_within_cap: false,
                    check_writes_once_more: false,
                    check_no_hoard: false,
                    check_keeps_what_fits: true,
                    check_copies_once: false,
                    check_keeps_all: false,
                })
            },
        },
        Case {
            name: "store/MC_copybound_hoard",
            spec: "CopyBound",
            source_file: file!(),
            expect: Some("NoHoard"),
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 0,
                    rewrite_spends: false,
                    cap: 8,
                    seg: 2,
                    retain: 7,
                    mix: MIX_012,
                    steps: 9,
                    restarts: 0,
                    seeded: true,
                    capped: false,
                    rule: copy_bound::Rule::Taken,
                    check_within_cap: false,
                    check_writes_once_more: false,
                    check_no_hoard: true,
                    check_keeps_what_fits: false,
                    check_copies_once: false,
                    check_keeps_all: false,
                })
            },
        },
        Case {
            name: "store/MC_copybound_restart",
            spec: "CopyBound",
            source_file: file!(),
            expect: Some("KeepsWhatFits"),
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 0,
                    rewrite_spends: false,
                    cap: 24,
                    seg: 2,
                    retain: 6,
                    mix: MIX_02,
                    steps: 16,
                    restarts: 1,
                    seeded: false,
                    capped: true,
                    rule: copy_bound::Rule::Taken,
                    check_within_cap: false,
                    check_writes_once_more: false,
                    check_no_hoard: false,
                    check_keeps_what_fits: true,
                    check_copies_once: false,
                    check_keeps_all: false,
                })
            },
        },
        Case {
            name: "store/MC_copybound_unbounded",
            spec: "CopyBound",
            source_file: file!(),
            expect: Some("WritesOnceMore"),
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 0,
                    rewrite_spends: false,
                    cap: 8,
                    seg: 2,
                    retain: 7,
                    mix: MIX_012,
                    steps: 14,
                    restarts: 0,
                    seeded: true,
                    capped: true,
                    rule: copy_bound::Rule::None,
                    check_within_cap: false,
                    check_writes_once_more: true,
                    check_no_hoard: false,
                    check_keeps_what_fits: false,
                    check_copies_once: false,
                    check_keeps_all: false,
                })
            },
        },
        // The root fix of an earlier change (an earlier change): copies in segments of their own, the freest dropped.
        Case {
            name: "store/MC_copybound_emptiest",
            spec: "CopyBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 0,
                    rewrite_spends: false,
                    cap: 8,
                    seg: 2,
                    retain: 7,
                    mix: MIX_012,
                    steps: 14,
                    restarts: 0,
                    seeded: true,
                    capped: true,
                    rule: copy_bound::Rule::Emptiest,
                    check_within_cap: true,
                    check_writes_once_more: false,
                    check_no_hoard: false,
                    check_keeps_what_fits: false,
                    check_copies_once: true,
                    check_keeps_all: true,
                })
            },
        },
        // The same bounds with today's oldest-first drop and everything retained copied.
        Case {
            name: "store/MC_copybound_oldest",
            spec: "CopyBound",
            source_file: file!(),
            expect: Some("CopiesOnce"),
            nightly: false,
            run: || {
                check_safety(&copy_bound::CopyBound {
                    rewrites: 0,
                    rewrite_spends: false,
                    cap: 8,
                    seg: 2,
                    retain: 7,
                    mix: MIX_012,
                    steps: 14,
                    restarts: 0,
                    seeded: true,
                    capped: true,
                    rule: copy_bound::Rule::None,
                    check_within_cap: true,
                    check_writes_once_more: false,
                    check_no_hoard: false,
                    check_keeps_what_fits: false,
                    check_copies_once: true,
                    check_keeps_all: true,
                })
            },
        },
        // Dormant
        Case {
            name: "store/MC_dormant",
            spec: "Dormant",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_dormant(2, 3, 2, true, true, true, true),
        },
        Case {
            name: "store/MC_dormant_clear_at_commit",
            spec: "Dormant",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_dormant(2, 3, 0, false, true, true, true),
        },
        Case {
            name: "store/MC_dormant_evict_in_flight",
            spec: "Dormant",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_dormant(1, 2, 0, true, true, false, true),
        },
        Case {
            name: "store/MC_dormant_mark_below_floor",
            spec: "Dormant",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_dormant(1, 2, 0, true, true, true, false),
        },
        // a checkpoint cancelled between its begin and its write, then another, then a
        // crash: the first's streams counted as written, and the record is lost
        Case {
            name: "store/MC_dormant_abandon_unrestored",
            spec: "Dormant",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_dormant_with(1, 2, 1, [true, true, true, true, false, true]),
        },
        // two checkpoints in flight, the one begun first written last, then a crash
        Case {
            name: "store/MC_dormant_two_at_once",
            spec: "Dormant",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_dormant_with(1, 2, 1, [true, true, true, true, true, false]),
        },
        Case {
            name: "store/MC_dormant_replay_forgotten",
            spec: "Dormant",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_dormant(1, 3, 1, true, false, true, true),
        },
        Case {
            name: "store/Nightly_dormant",
            spec: "Dormant",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_dormant(2, 4, 2, true, true, true, true),
        },
        // LogFloor
        Case {
            name: "store/MC_logfloor",
            spec: "LogFloor",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&log_floor::LogFloor {
                    max_seq: 4,
                    vacate_wakes: true,
                    ram_vacate: log_floor::RamVacate::Unsure,
                    floor_at_end: true,
                    ranges: true,
                    retire_below_held: true,
                    check_never_taken_again: true,
                    check_floor_is_what_went: true,
                    check_never_held_not_gone: true,
                    check_cursor_not_stuck: true,
                })
            },
        },
        Case {
            name: "store/MC_logfloor_held",
            spec: "LogFloor",
            source_file: file!(),
            expect: Some("NeverTakenAgain"),
            nightly: false,
            run: || {
                check_safety(&log_floor::LogFloor {
                    max_seq: 3,
                    vacate_wakes: true,
                    ram_vacate: log_floor::RamVacate::Unsure,
                    floor_at_end: false,
                    ranges: false,
                    retire_below_held: true,
                    check_never_taken_again: true,
                    check_floor_is_what_went: false,
                    check_never_held_not_gone: false,
                    check_cursor_not_stuck: false,
                })
            },
        },
        Case {
            name: "store/MC_logfloor_held_apart",
            spec: "LogFloor",
            source_file: file!(),
            expect: Some("CursorNotStuck"),
            nightly: false,
            run: || {
                check_safety(&log_floor::LogFloor {
                    max_seq: 3,
                    vacate_wakes: true,
                    ram_vacate: log_floor::RamVacate::Unsure,
                    floor_at_end: true,
                    ranges: true,
                    retire_below_held: false,
                    check_never_taken_again: true,
                    check_floor_is_what_went: false,
                    check_never_held_not_gone: false,
                    check_cursor_not_stuck: true,
                })
            },
        },
        Case {
            name: "store/MC_logfloor_one_floor",
            spec: "LogFloor",
            source_file: file!(),
            expect: Some("NeverHeldNotGone"),
            nightly: false,
            run: || {
                check_safety(&log_floor::LogFloor {
                    max_seq: 3,
                    vacate_wakes: true,
                    ram_vacate: log_floor::RamVacate::Unsure,
                    floor_at_end: true,
                    ranges: false,
                    retire_below_held: true,
                    check_never_taken_again: true,
                    check_floor_is_what_went: false,
                    check_never_held_not_gone: true,
                    check_cursor_not_stuck: false,
                })
            },
        },
        Case {
            name: "store/MC_logfloor_vacate_ram_only",
            spec: "LogFloor",
            source_file: file!(),
            expect: Some("FloorIsWhatWent"),
            nightly: false,
            run: || {
                check_safety(&log_floor::LogFloor {
                    max_seq: 3,
                    vacate_wakes: false,
                    ram_vacate: log_floor::RamVacate::Unsure,
                    floor_at_end: true,
                    ranges: true,
                    retire_below_held: true,
                    check_never_taken_again: false,
                    check_floor_is_what_went: true,
                    check_never_held_not_gone: false,
                    check_cursor_not_stuck: false,
                })
            },
        },
        Case {
            name: "store/MC_logfloor_vacate_ram_none",
            spec: "LogFloor",
            source_file: file!(),
            expect: Some("FloorIsWhatWent"),
            nightly: false,
            run: || {
                check_safety(&log_floor::LogFloor {
                    max_seq: 3,
                    vacate_wakes: true,
                    ram_vacate: log_floor::RamVacate::None,
                    floor_at_end: true,
                    ranges: true,
                    retire_below_held: true,
                    check_never_taken_again: false,
                    check_floor_is_what_went: true,
                    check_never_held_not_gone: false,
                    check_cursor_not_stuck: false,
                })
            },
        },
        Case {
            name: "store/MC_logfloor_vacate_ram_all",
            spec: "LogFloor",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&log_floor::LogFloor {
                    max_seq: 4,
                    vacate_wakes: true,
                    ram_vacate: log_floor::RamVacate::All,
                    floor_at_end: true,
                    ranges: true,
                    retire_below_held: true,
                    check_never_taken_again: true,
                    check_floor_is_what_went: true,
                    check_never_held_not_gone: true,
                    check_cursor_not_stuck: true,
                })
            },
        },
        // Retire
        Case {
            name: "store/MC_retire",
            spec: "Retire",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_retire(3, 2, 1, true, true, true, true),
        },
        Case {
            name: "store/MC_retire_late_record",
            spec: "Retire",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_retire(3, 2, 1, true, false, true, true),
        },
        Case {
            name: "store/MC_retire_replay",
            spec: "Retire",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_retire(3, 2, 1, true, true, true, false),
        },
        Case {
            name: "store/MC_retire_since",
            spec: "Retire",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_retire(3, 2, 1, true, true, false, true),
        },
        Case {
            name: "store/MC_retire_unchanged",
            spec: "Retire",
            source_file: file!(),
            expect: Some("Exact"),
            nightly: false,
            run: || run_retire(3, 2, 1, false, true, true, true),
        },
        Case {
            name: "store/Nightly_retire",
            spec: "Retire",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_retire(5, 2, 2, true, true, true, true),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Of the checkpoint's model (`dormant`), the design pinned to the states it reaches too: a step
    /// the model stops taking breaks no invariant.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let reached = [
            ("store/MC_dormant", 1_420_576),
            ("store/MC_dormant_two_at_once", 1214),
        ];
        let of = |c: &Case| c.name.starts_with("store/MC_dormant") && !c.nightly;
        for c in cases().into_iter().filter(of) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            // (two at once: what the older one writes is only of the streams it began with)
            if let Some((_, n)) = reached.iter().find(|(name, _)| *name == c.name) {
                assert_eq!(r.distinct, *n, "{}", c.name);
            }
        }
    }
}
