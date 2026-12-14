//! A capped log that drops its emptiest segment, not its oldest (an earlier change): the cleaner's
//! copies go to segments of their own, and a pass drops the sealed segment that holds the least
//! the node would copy, from the middle of the log when that is where it lies.
//!
//! Two streams: `S` keeps its newest `retain` batches (a stream with a byte budget of its own),
//! `B` keeps what the cap leaves (none). A pass (`Node::retain_segments`) picks its victim
//! (`Rule::emptiest`, `Node::victim`), seals the active segment (`own_segments`,
//! `Log::seal_active`), copies one batch a group (`Node::copy_forward`; appends go on between
//! the groups, into the copies' segment), seals again, makes the copies durable
//! (`durable_before_drop`, `Wal::sync` and the seal's own sync), writes the manifest without the
//! victim (`Log::begin_drop`) and then removes its file (`DropFiles::finish`). A crash may come
//! at any step: the log reopens (`Log::open`) at what was synced, sweeping a middle segment's
//! file that the manifest no longer lists (`sweep_holes`, `Log::sweep_dir`), from a manifest
//! with a gap in it (`manifest_gaps`, `Manifest::whole`).
//!
//! The cap forgets each writer log from the log's old end: a batch of `B` is the cap's to drop
//! with its segment when no older segment holds one of its log below it, and the drop raises
//! `B`'s floor past it (`Inner::trimmed`). In the oldest segment that is every batch of `B`, as
//! the oldest-first drop always had it. In one from the middle, `B`'s batches may lie above
//! others of its log in older segments: dropped, they would raise the floor past those too (or,
//! with no raise, leave a hole repair fetches back). So a victim has every batch still served
//! copied but those (`whole_middle`, `Node::victim`'s copy list), and the emptiest is the one
//! with the most it would not copy. With that, `B` is copied only where a pass's appends landed
//! among the copies, and a run of `S` stays where it is until `S` forgets it.

//! Invariants: `NothingRetainedLost` (every batch `S` retains reads), `RepairFetchesNoHole`
//! (every batch of `B` at or past its floor reads), `CapForgetsOldestFirst` (a drop raises a
//! floor past no batch an older segment holds), `FloorNeverBack` (a step, a crash included,
//! never lowers `B`'s floor), `RecoversWithHoles` (the open never refuses the log a pass
//! leaves), `FloorRisesToTheVictim` (a drop raises `B`'s floor to just past
//! a batch the victim holds and no later segment holds a copy of), `CopiesOnce` (copied <= taken in) and, at a steady mix, `CopiesSettle` (copied <=
//! the cap, however long the run).

use crate::checker::{Case, Model, check_safety};

const MAXS: usize = 32;
const SEGMAX: usize = 2;
/// A batch of `B` (else of `S`), its sequence in the low bits: fewer than 64 of each.
const B: u8 = 0x40;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Seg {
    recs: [u8; SEGMAX],
    n: u8,
    /// How many of `recs` are on disk (the rest go at a crash).
    synced: u8,
    /// The next listed segment does not start where this one ends: a middle one went.
    gap_after: bool,
    /// Opened by a pass for its copies (`Node::copy_runs`): what appends put in it between
    /// the copies' groups is there too.
    copies: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Phase {
    Idle,
    /// Copying what the victim holds: the slots left in `pending`.
    Copying,
    Drop,
    /// The manifest no longer lists the victim, a middle one: its file is still there.
    Remove,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) struct State {
    segs: [Seg; MAXS],
    len: u8,
    /// The last listed segment takes appends.
    active: bool,
    s_next: u8,
    b_next: u8,
    b_floor: u8,
    /// What a restart finds `B`'s floor at: the checkpoint's, raised by the ranges of dropped
    /// segments the store sees as gone (`Inner::trimmed`).
    derived: u8,
    phase: Phase,
    victim: u8,
    pending: u8,
    orphan: bool,
    taken: u8,
    copied: u8,
    crashes: u8,
    refused: bool,
    /// A drop raised a writer log's floor past a batch an older segment holds.
    raised_past: bool,
    /// A drop raised a writer log's floor to past a batch the victim did not hold, or one it
    /// copied.
    overshot: bool,
}

pub(crate) struct Emptiest {
    pub(crate) seg: u8,
    pub(crate) cap: u8,
    pub(crate) retain: u8,
    pub(crate) appends: u8,
    pub(crate) crashes: u8,
    /// The streams the appends are of, in turn (`B` where true); empty: either, each time.
    pub(crate) order: &'static [bool],
    /// Appends go on while a pass copies (between its groups). Off: a pass runs whole between
    /// two appends, so a long run is a few states (the copy bound's configs).
    pub(crate) interleave: bool,
    /// Copies go to segments of their own: the active segment is sealed before the first group
    /// and after the last (`Log::seal_active`). Off: they land among new batches.
    pub(crate) own_segments: bool,
    /// The victim is the sealed segment with the most the node would not copy, the oldest of
    /// those (`Node::victim`). Off: the oldest, as before.
    pub(crate) emptiest: bool,
    /// A victim has every batch still served copied (`Store::retained_whole`) but those that are
    /// the oldest their log holds (`B`'s, the cap's to drop). Off: only what streams with a
    /// retention of their own retain, as before (fine while the victim is the oldest).
    pub(crate) whole_middle: bool,
    /// The copies are durable before the manifest drops the victim (`Wal::sync`, the seal).
    pub(crate) durable_before_drop: bool,
    /// The open removes an unlisted segment file that lies in a gap of the manifest.
    pub(crate) sweep_holes: bool,
    /// The manifest may list segments with a gap between them (format 2).
    pub(crate) manifest_gaps: bool,
    /// The store takes a range in a segment the log no longer lists as gone (`Reader::gone`),
    /// not only one below the log's first LSN. Off: a restart before the next checkpoint
    /// derives a writer log's floor without what a middle drop took.
    pub(crate) gone_by_listing: bool,
    pub(crate) copies: Copies,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Copies {
    /// No more than taken in (`CopiesOnce`): the issue's bound, under any mix.
    Once,
    /// No more than a cap's worth, however long the run (`CopiesSettle`): at a steady mix the
    /// copies stop, where the oldest-first drop copies what streams retain every turn.
    Settle,
}

impl Emptiest {
    fn s_live(&self, s: &State, seq: u8) -> bool {
        seq < s.s_next && seq + self.retain >= s.s_next
    }

    fn live(&self, s: &State, r: u8) -> bool {
        match r & B {
            0 => self.s_live(s, r),
            _ => (r & !B) >= s.b_floor,
        }
    }

    /// Live, and no later record holds the same batch (a copy of it).
    fn current(&self, s: &State, i: usize, k: usize) -> bool {
        let r = s.segs[i].recs[k];
        if !self.live(s, r) {
            return false;
        }
        let later_in = (k + 1..s.segs[i].n as usize).any(|j| s.segs[i].recs[j] == r);
        let later =
            (i + 1..s.len as usize).any(|j| s.segs[j].recs[..s.segs[j].n as usize].contains(&r));
        !(later_in || later)
    }

    /// No segment before `i` holds a batch of `B` below `q`: dropping `B`'s batches up to `q`
    /// with `i` forgets nothing an older segment holds (the cap forgets the log from its old
    /// end, `Node::victim`'s stream whose first range is the victim's). A copy of an older
    /// batch at the head may go below the floor with them: the oldest-first drop let it go
    /// before.
    ///
    /// A batch of `B` in a segment of copies (one appends put there between
    /// the copies' groups) is the cap's wherever it is, and no older one holds it back: it is
    /// among `B`'s oldest, and goes below the floor with the next of `B`'s that the cap drops
    /// (`Store::copy_costs`' `copies`).
    fn oldest_of_log(&self, s: &State, i: usize, q: u8) -> bool {
        let skip = |j: usize| s.segs[j].copies;
        if skip(i) {
            return true;
        }
        let before =
            |r: u8| (0..i).any(|j| !skip(j) && s.segs[j].recs[..s.segs[j].n as usize].contains(&r));
        !(s.b_floor..q).any(|p| before(B | p))
    }

    /// The slots of segment `i` a pass copies when it drops it: what `S` retains, and with
    /// `whole_middle` any batch of `B` still served that is not the oldest of its log.
    fn to_copy(&self, s: &State, i: usize) -> u8 {
        let mut m = 0u8;
        for k in 0..s.segs[i].n as usize {
            let r = s.segs[i].recs[k];
            let wanted = r & B == 0 || (self.whole_middle && !self.oldest_of_log(s, i, r & !B));
            if wanted && self.current(s, i, k) {
                m |= 1 << k;
            }
        }
        m
    }

    fn total(s: &State) -> u8 {
        s.segs[..s.len as usize].iter().map(|g| g.n).sum()
    }

    fn sealed(s: &State) -> usize {
        s.len as usize - usize::from(s.active)
    }

    fn victim(&self, s: &State) -> usize {
        if !self.emptiest {
            return 0;
        }
        (0..Self::sealed(s))
            .max_by_key(|&i| {
                let free = s.segs[i].n - self.to_copy(s, i).count_ones() as u8;
                (free, std::cmp::Reverse(i))
            })
            .expect("a sealed segment")
    }

    fn seal(&self, s: &mut State, sync: bool) {
        if s.active {
            let a = &mut s.segs[s.len as usize - 1];
            if sync {
                a.synced = a.n;
            }
            s.active = false;
        }
    }

    /// Writes `r` at the head, rolling to a new segment if the active one is full or sealed.
    fn write(&self, s: &mut State, r: u8, synced: bool) {
        let full = s.active && s.segs[s.len as usize - 1].n == self.seg;
        if full {
            // (a roll syncs the segment it seals)
            self.seal(s, true);
        }
        if !s.active {
            assert!(
                (s.len as usize) < MAXS,
                "more segments than the model has room for"
            );
            s.segs[s.len as usize] = Seg {
                copies: self.own_segments && s.phase == Phase::Copying,
                ..Seg::default()
            };
            s.len += 1;
            s.active = true;
        }
        let a = &mut s.segs[s.len as usize - 1];
        a.recs[a.n as usize] = r;
        a.n += 1;
        if synced {
            // (an append is acknowledged once synced, and the sync takes what precedes it)
            a.synced = a.n;
        }
    }

    fn remove(s: &mut State, i: usize) {
        let len = s.len as usize;
        s.segs.copy_within(i + 1..len, i);
        s.segs[len - 1] = Seg::default();
        s.len -= 1;
    }
}

impl Model for Emptiest {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            segs: [Seg::default(); MAXS],
            len: 0,
            active: false,
            s_next: 0,
            b_next: 0,
            b_floor: 0,
            derived: 0,
            phase: Phase::Idle,
            victim: 0,
            pending: 0,
            orphan: false,
            taken: 0,
            copied: 0,
            crashes: 0,
            refused: false,
            raised_past: false,
            overshot: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.refused {
            return;
        }
        let over = Self::total(s) > self.cap;
        // Append, of either stream (the pass is due first once the log is over its cap; appends
        // go on while it copies)
        let between = match s.phase {
            Phase::Idle => !over,
            _ => self.interleave,
        };
        if s.taken < self.appends && between {
            let turn =
                (!self.order.is_empty()).then(|| self.order[s.taken as usize % self.order.len()]);
            for b in [false, true] {
                if turn.is_some_and(|t| t != b) {
                    continue;
                }
                let mut ns = *s;
                let r = match b {
                    true => B | ns.b_next,
                    false => ns.s_next,
                };
                assert!(r & !B < B - 1, "a sequence past the stream's bit");
                self.write(&mut ns, r, true);
                match b {
                    true => ns.b_next += 1,
                    false => ns.s_next += 1,
                }
                ns.taken += 1;
                out.push(ns);
            }
        }
        // Checkpoint, between passes: the store's floors as they are
        if s.phase == Phase::Idle && s.derived != s.b_floor {
            let mut ns = *s;
            ns.derived = s.b_floor;
            out.push(ns);
        }
        match s.phase {
            // Begin: the victim, and the copies' own segment
            Phase::Idle if over && Self::sealed(s) > 0 => {
                let mut ns = *s;
                let v = self.victim(s);
                ns.victim = v as u8;
                ns.pending = self.to_copy(s, v);
                // (only for copies: a pass that copies nothing leaves the active one be)
                if self.own_segments && ns.pending != 0 {
                    self.seal(&mut ns, true);
                }
                ns.phase = Phase::Copying;
                out.push(ns);
            }
            // Copy one group: a batch the victim holds, still served (`Store::retains`)
            Phase::Copying if s.pending != 0 => {
                let mut ns = *s;
                let (v, k) = (s.victim as usize, s.pending.trailing_zeros() as usize);
                ns.pending &= !(1 << k);
                if self.current(s, v, k) {
                    let r = s.segs[v].recs[k];
                    self.write(&mut ns, r, false);
                    ns.copied = ns.copied.saturating_add(1);
                }
                out.push(ns);
            }
            // The copies done: their segment sealed
            Phase::Copying => {
                let mut ns = *s;
                if self.own_segments {
                    self.seal(&mut ns, self.durable_before_drop);
                }
                ns.phase = Phase::Drop;
                out.push(ns);
            }
            // The manifest without the victim; what it held of B and was not copied raises B's
            // floor
            Phase::Drop => {
                let mut ns = *s;
                if self.durable_before_drop {
                    for g in &mut ns.segs[..ns.len as usize] {
                        g.synced = g.n;
                    }
                }
                let v = s.victim as usize;
                let first = v == 0;
                let mut hi = None;
                for k in 0..s.segs[v].n as usize {
                    let r = s.segs[v].recs[k];
                    if r & B != 0 && self.current(s, v, k) {
                        hi = hi.max(Some((r & !B) + 1));
                    }
                }
                // (the pass's checkpoint, before the drop: `Node::checkpoint`)
                ns.derived = s.b_floor;
                if let Some(hi) = hi.filter(|&h| h > s.b_floor) {
                    // (what the rise forgets that the victim does not hold: a batch the cap
                    // takes out of order; read from the segments here, not by
                    // `oldest_of_log`, which picks what the victim copies and so could not
                    // catch itself)
                    let older = s.segs[..v].iter().filter(|g| !g.copies);
                    ns.raised_past |= !s.segs[v].copies
                        && older
                            .flat_map(|g| &g.recs[..g.n as usize])
                            .any(|&r| r & B != 0 && (s.b_floor..hi - 1).contains(&(r & !B)));
                    // (the rise ends just past a batch the victim holds and nothing later
                    // holds a copy of)
                    let top = B | (hi - 1);
                    let at = |g: &Seg| g.recs[..g.n as usize].contains(&top);
                    ns.overshot |= !at(&s.segs[v]) || s.segs[v + 1..s.len as usize].iter().any(at);
                    ns.b_floor = hi;
                    if first || self.gone_by_listing {
                        ns.derived = hi;
                    }
                }
                if !first {
                    ns.segs[v - 1].gap_after = true;
                }
                // (a drop of the first is the log's first LSN moving up, and a gap after it goes
                // with it; one after a middle victim is now after the segment before it)
                Self::remove(&mut ns, v);
                ns.orphan = !first;
                ns.phase = match first {
                    true => Phase::Idle,
                    false => Phase::Remove,
                };
                out.push(ns);
            }
            Phase::Remove => {
                let mut ns = *s;
                ns.orphan = false;
                ns.phase = Phase::Idle;
                out.push(ns);
            }
            _ => {}
        }
        // Crash, at any step: what was not synced is gone; the open reads the manifest
        if s.crashes < self.crashes {
            let mut ns = *s;
            ns.crashes += 1;
            for g in &mut ns.segs[..ns.len as usize] {
                g.n = g.synced;
                g.recs[g.n as usize..].fill(0);
            }
            let gaps = ns.segs[..ns.len as usize].iter().any(|g| g.gap_after);
            if (gaps && !self.manifest_gaps) || (ns.orphan && !self.sweep_holes) {
                ns.refused = true;
            }
            ns.orphan = false;
            // (a segment left with nothing is dropped by the open, `Log::open`'s empty ones)
            let mut i = 0;
            while i < ns.len as usize {
                if ns.segs[i].n == 0 && !(ns.active && i == ns.len as usize - 1) {
                    if i > 0 && ns.segs[i].gap_after {
                        ns.segs[i - 1].gap_after = true;
                    }
                    Self::remove(&mut ns, i);
                } else {
                    i += 1;
                }
            }
            ns.phase = Phase::Idle;
            ns.pending = 0;
            ns.b_floor = s.derived;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.refused {
            return Err("RecoversWithHoles");
        }
        let held = |r: u8| {
            s.segs[..s.len as usize]
                .iter()
                .any(|g| g.recs[..g.n as usize].contains(&r))
        };
        let kept = s.s_next.saturating_sub(self.retain)..s.s_next;
        if !kept.clone().all(held) {
            return Err("NothingRetainedLost");
        }
        if !(s.b_floor..s.b_next).all(|q| held(B | q)) {
            return Err("RepairFetchesNoHole");
        }
        if s.raised_past {
            return Err("CapForgetsOldestFirst");
        }
        if s.overshot {
            return Err("FloorRisesToTheVictim");
        }
        if s.copied > s.taken {
            return Err("CopiesOnce");
        }
        if self.copies == Copies::Settle && s.copied > self.cap {
            return Err("CopiesSettle");
        }
        Ok(())
    }

    fn check_step(&self, prev: &State, next: &State) -> Result<(), &'static str> {
        // B's floor never goes back, through a crash included
        if next.b_floor < prev.b_floor {
            return Err("FloorNeverBack");
        }
        Ok(())
    }
}

fn base() -> Emptiest {
    Emptiest {
        seg: 2,
        cap: 6,
        retain: 4,
        appends: 11,
        crashes: 1,
        order: &[],
        interleave: true,
        own_segments: true,
        emptiest: true,
        whole_middle: true,
        durable_before_drop: true,
        sweep_holes: true,
        manifest_gaps: true,
        gone_by_listing: true,
        copies: Copies::Once,
    }
}

/// One batch of `S` to two of `B`: the backlog scenario's `raw.small` at 15k/s against
/// `raw.big` at 30k/s (`results/copy-forward.md`).
const SBB: &[bool] = &[false, true, true];

/// `base`, at the backlog scenario's mix for a long run, passes between appends.
fn steady() -> Emptiest {
    Emptiest {
        cap: 8,
        retain: 7,
        appends: 90,
        crashes: 0,
        order: SBB,
        interleave: false,
        copies: Copies::Settle,
        ..base()
    }
}

macro_rules! off {
    ($name:literal, $expect:expr, STEADY $(, $f:ident: $v:expr)*) => {
        Case {
            name: $name,
            spec: "Emptiest",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || check_safety(&Emptiest { $($f: $v,)* ..steady() }),
        }
    };
    ($name:literal, $expect:expr, $($f:ident: $v:expr),*) => {
        Case {
            name: $name,
            spec: "Emptiest",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || check_safety(&Emptiest { $($f: $v,)* ..base() }),
        }
    };
}

pub(crate) fn cases() -> Vec<Case> {
    vec![
        // Any mix, appends between the copies' groups, a crash at any step
        off!("emptiest/MC_emptiest", None,),
        off!("emptiest/MC_emptiest_retained_only", Some("CapForgetsOldestFirst"), whole_middle: false),
        off!("emptiest/MC_emptiest_drop_unsynced", Some("NothingRetainedLost"), durable_before_drop: false),
        off!("emptiest/MC_emptiest_no_sweep", Some("RecoversWithHoles"), sweep_holes: false),
        off!("emptiest/MC_emptiest_manifest_v1", Some("RecoversWithHoles"), manifest_gaps: false),
        off!("emptiest/MC_emptiest_gone_below_first", Some("FloorNeverBack"), gone_by_listing: false),
        // The backlog scenario's mix, a long run
        off!("emptiest/MC_emptiest_steady", None, STEADY),
        off!("emptiest/MC_emptiest_steady_mixed", Some("CopiesSettle"), STEADY, own_segments: false),
        // Appends among a pass's copies: a segment of copies they land in is worth dropping
        // again, and what it holds of `S` is copied again, so the bound is what is taken in,
        // not a cap's worth (`CopiesSettle` fails at 20 appends). Its `B` counted as the cap's
        // (`Node::copy_runs`) is not needed for `CopiesOnce` at this bound: the node's
        // `props_classes` test is what holds that rule.
        off!("emptiest/MC_emptiest_steady_interleaved", None, STEADY, interleave: true, appends: 20, copies: Copies::Once),
        off!("emptiest/MC_emptiest_steady_oldest", Some("CopiesOnce"), STEADY, emptiest: false, copies: Copies::Once),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The holding cases pinned to the states they reach: a rule that copies more (or less)
    /// than the design without breaking an invariant at these bounds reaches others (the
    /// copies' own segments skipped by `oldest_of_log`, a victim's B copied wherever an older
    /// segment is).
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let reached = [
            ("emptiest/MC_emptiest", 5_361_324),
            ("emptiest/MC_emptiest_steady", 394),
            ("emptiest/MC_emptiest_steady_interleaved", 41_668_923),
        ];
        for c in cases().into_iter().filter(|c| !c.nightly) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if let Some((_, n)) = reached.iter().find(|(name, _)| *name == c.name) {
                assert_eq!(r.distinct, *n, "{}", c.name);
            }
        }
    }
}
