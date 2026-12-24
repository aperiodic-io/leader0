//! Equivalence checks for `owned::decide` (spec/OWNED.md §8): randomized event traces through
//! both the extracted pure functions and independent copies of the previous inline logic.
//! The oracle helpers below are deliberately separate: no quorum or ranking helper is shared
//! between the implementation and its oracle.

use super::*;
use crate::owned::Copy as Replica;
use crate::owned::decide;
use crate::owner::Copy as Snapshot;
use leader0_wire::proto::{LogId, OWNER, Refused};
use proptest::prelude::*;
use std::cell::Cell;

fn valid_log() -> impl Strategy<Value = Vec<(u64, u64)>> {
    prop::collection::vec((1u64..4, 1u64..4), 0..4).prop_map(|steps| {
        let (mut e, mut s, mut log) = (0u64, 0u64, vec![]);
        for (i, (de, ds)) in steps.into_iter().enumerate() {
            e += de;
            log.push((e, if i == 0 { 0 } else { s }));
            s += ds;
        }
        log
    })
}

fn raw_log() -> impl Strategy<Value = Vec<(u64, u64)>> {
    prop::collection::vec((0u64..5, 0u64..5), 0..4)
}

fn raw_nonempty_log() -> impl Strategy<Value = Vec<(u64, u64)>> {
    prop::collection::vec((1u64..5, 0u64..5), 1..4)
}

fn copies() -> impl Strategy<Value = Replica> {
    (
        valid_log(),
        0u64..3,
        0u64..16,
        prop::option::of(0u64..16),
        0u64..16,
    )
        .prop_map(|(log, up, acked, ckpt, gone)| {
            let rank = log.last().map_or(0, |r| r.0);
            let last_start = log.last().map_or(0, |r| r.1);
            let bound = last_start.max(acked);
            let ckpt = ckpt.filter(|&k| k < acked);
            Replica {
                fence: rank + up,
                log,
                acked,
                ckpt,
                gone: gone.min(bound),
            }
        })
}

fn snapshots() -> impl Strategy<Value = Vec<Snapshot>> {
    prop::collection::vec(
        (
            0usize..10,
            valid_log(),
            0u64..16,
            prop::option::of(0u64..16),
        ),
        0..6,
    )
    .prop_map(|v| {
        v.into_iter()
            .map(|(node, log, held, ckpt)| Snapshot {
                node,
                log,
                held,
                ckpt,
            })
            .collect()
    })
}

fn accept_event() -> impl Strategy<Value = (u64, Vec<(u64, u64)>, u64)> {
    let valid = (
        prop::collection::vec((1u64..4, 1u64..4), 0..4),
        1u64..4,
        0u64..6,
    )
        .prop_map(|(steps, de, floor)| {
            let (mut e, mut s, mut log) = (0u64, 0u64, vec![]);
            for (i, (de, ds)) in steps.into_iter().enumerate() {
                e += de;
                log.push((e, if i == 0 { 0 } else { s }));
                s += ds;
            }
            let epoch = e + de;
            log.push((epoch, s));
            (epoch, log, floor)
        });
    // (raw runs, half of them offered by the epoch of their last run: else nearly every one is
    // refused as another owner's before the runs are looked at)
    let raw = (any::<u64>(), raw_log(), 0u64..6, any::<bool>()).prop_map(|(e, log, f, own)| {
        let e = match (own, log.last()) {
            (true, Some(r)) => r.0,
            _ => e,
        };
        (e, log, f)
    });
    prop_oneof![3 => valid, 1 => raw]
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct OldCopy {
    fence: u64,
    log: Vec<(u64, u64)>,
    acked: u64,
    ckpt: Option<u64>,
    gone: u64,
}

impl From<&Replica> for OldCopy {
    fn from(c: &Replica) -> OldCopy {
        OldCopy {
            fence: c.fence,
            log: c.log.clone(),
            acked: c.acked,
            ckpt: c.ckpt,
            gone: c.gone,
        }
    }
}

fn old_carry(old: &[(u64, u64)], old_mark: u64, new: &[(u64, u64)], acked: u64) -> u64 {
    let below = |log: &[(u64, u64)]| -> Vec<(u64, u64)> {
        log.iter().copied().filter(|r| r.1 < old_mark).collect()
    };
    match old == new || below(old) == below(new) {
        true => old_mark.max(acked),
        false => acked,
    }
}

fn old_is_log(log: &[(u64, u64)]) -> bool {
    let rising = log.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 < w[1].1);
    log.first().is_some_and(|r| r.0 > 0 && r.1 == 0) && rising
}

impl OldCopy {
    fn rank(&self) -> u64 {
        self.log.last().map_or(0, |r| r.0)
    }
    fn runs_held(&self, held: u64) -> Vec<(u64, u64)> {
        self.log.iter().copied().filter(|r| r.1 <= held).collect()
    }
    fn epoch_at(&self, seq: u64) -> Option<u64> {
        self.log.iter().rev().find(|r| r.1 <= seq).map(|r| r.0)
    }
    fn held(&self, from: u64, mut next: impl FnMut(u64, u64) -> Option<u64>) -> u64 {
        let mut seq = from;
        for (i, &(epoch, _)) in self.log.iter().enumerate() {
            let end = self.log.get(i + 1).map_or(u64::MAX, |r| r.1);
            while seq < end {
                match next(epoch, seq) {
                    Some(e) if e > seq && e <= end => seq = e,
                    _ => return seq,
                }
            }
        }
        seq
    }
    fn trimmed_to(&self, trimmed: impl Fn(u64) -> u64) -> u64 {
        let mut seq = 0;
        for (i, &(epoch, _)) in self.log.iter().enumerate() {
            let end = self.log.get(i + 1).map_or(u64::MAX, |r| r.1);
            let t = trimmed(epoch);
            if t < end {
                return seq.max(t);
            }
            seq = end;
        }
        seq
    }
    fn visible_end(&self, epoch: u64, committed: u64) -> u64 {
        let Some(i) = self.log.iter().position(|r| r.0 == epoch) else {
            return 0;
        };
        self.log.get(i + 1).map_or(u64::MAX, |r| r.1).min(committed)
    }
    fn live(&self, floor: u64) -> OldCopy {
        match self.log.iter().any(|r| r.0 < floor) {
            true => OldCopy {
                fence: self.fence,
                ..Default::default()
            },
            false => self.clone(),
        }
    }
    fn promise(&mut self, epoch: u64, floor: u64) -> Result<OldCopy, Refused> {
        if epoch < floor {
            return Err(Refused::Deleted(floor));
        }
        if epoch <= self.fence {
            return Err(Refused::Fenced(self.fence));
        }
        self.fence = epoch;
        Ok(self.live(floor))
    }
    fn accept(&mut self, epoch: u64, log: &[(u64, u64)], floor: u64) -> Result<bool, Refused> {
        self.accept_as(epoch, log, floor, false)
    }
    /// `handed`: a copy handed off or pulled, refused only if this one has another log as new.
    fn accept_as(
        &mut self,
        epoch: u64,
        log: &[(u64, u64)],
        floor: u64,
        handed: bool,
    ) -> Result<bool, Refused> {
        if !old_is_log(log) || log.last().is_none_or(|r| r.0 != epoch) {
            return Err(Refused::Malformed);
        }
        if log.iter().any(|r| r.0 < floor) {
            return Err(Refused::Deleted(floor));
        }
        let newer = self.log.iter().all(|r| r.0 < epoch) || self.log[..] == *log;
        if epoch < self.fence && !(handed && newer) {
            return Err(Refused::Fenced(self.fence));
        }
        if self.log == log {
            return Ok(false);
        }
        let ckpt = old_carry(&self.log, self.ckpt.map_or(0, |k| k + 1), log, 0);
        self.ckpt = ckpt.checked_sub(1);
        self.gone = old_carry(&self.log, self.gone, log, 0);
        self.acked = old_carry(&self.log, self.acked, log, 0).max(ckpt);
        self.fence = self.fence.max(epoch);
        self.log = log.to_vec();
        Ok(true)
    }
    fn go(&mut self, gone: u64) -> Result<bool, Refused> {
        let bound = self.log.last().map_or(0, |r| r.1).max(self.acked);
        if gone == u64::MAX || gone > bound {
            return Err(Refused::Malformed);
        }
        let grew = gone > self.gone;
        self.gone = self.gone.max(gone);
        Ok(grew)
    }
    fn mark(
        &mut self,
        acked: u64,
        ckpt: Option<u64>,
        still: impl Fn(u64) -> bool,
        keeps: impl Fn(u64) -> bool,
    ) -> bool {
        let old = (self.acked, self.ckpt);
        self.acked = self.acked.max(acked);
        let mine = self.ckpt.filter(|&k| still(k));
        let told = ckpt.filter(|&k| k < self.acked && (mine == Some(k) || keeps(k)));
        self.ckpt = mine.max(told);
        old != (self.acked, self.ckpt)
    }
}

pub(crate) fn old_best(copies: &[Snapshot]) -> Option<&Snapshot> {
    let rank = |c: &Snapshot| {
        c.log
            .iter()
            .rev()
            .find(|r| r.1 <= c.held)
            .map_or(0, |r| r.0)
    };
    copies.iter().max_by_key(|c| (rank(c), c.held))
}

pub(crate) fn old_handed(live: &[Snapshot], log: &[(u64, u64)], len: u64) -> Option<Snapshot> {
    let writer = |log: &[(u64, u64)], k| log.iter().rev().find(|r| r.1 <= k).map(|r| r.0);
    live.iter()
        .filter(|c| {
            c.ckpt
                .is_some_and(|k| k < len && writer(&c.log, k) == writer(log, k))
        })
        .max_by_key(|c| c.ckpt)
        .cloned()
}

pub(crate) fn old_from_zero(log: &[(u64, u64)]) -> bool {
    log.first().is_none_or(|r| r.1 == 0)
}

pub(crate) fn old_runs(c: &Snapshot, epoch: u64) -> Vec<(u64, u64)> {
    let mut log: Vec<_> = c.log.iter().copied().filter(|r| r.1 < c.held).collect();
    log.push((epoch, c.held));
    log
}

pub(crate) fn old_run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    let i = log
        .iter()
        .rposition(|r| r.1 <= seq)
        .expect("a log starts at 0");
    (log[i].0, log.get(i + 1).map_or(u64::MAX, |r| r.1))
}

pub(crate) fn old_fetch_bound(
    log: &[(u64, u64)],
    len: u64,
    seq: u64,
) -> anyhow::Result<(u64, u64)> {
    let start = log.first().map_or(0, |r| r.1);
    ensure!(
        seq >= start,
        "{seq} is below the log, which starts at {start}"
    );
    let (epoch, end) = old_run_of(log, seq);
    Ok((epoch, end.min(len)))
}

pub(crate) struct OldAdopted {
    pub(crate) source: Snapshot,
    pub(crate) log: Vec<(u64, u64)>,
    pub(crate) len: u64,
    pub(crate) ckpt: Option<u64>,
    pub(crate) ckpt_node: Option<usize>,
}

pub(crate) fn old_adopt(copies: &[Snapshot], floor: u64, epoch: u64) -> OldAdopted {
    let live: Vec<Snapshot> = copies
        .iter()
        .filter(|c| c.log.iter().all(|r| r.0 >= floor))
        .cloned()
        .collect();
    let empty = Snapshot {
        node: 0,
        log: vec![],
        held: 0,
        ckpt: None,
    };
    let b = old_best(&live).cloned().unwrap_or(empty);
    let (log, len) = (old_runs(&b, epoch), b.held);
    let c = old_handed(&live, &log, len);
    OldAdopted {
        source: b,
        log,
        len,
        ckpt: c.as_ref().and_then(|c| c.ckpt),
        ckpt_node: c.map(|c| c.node),
    }
}

pub(crate) fn old_current(epoch: u64, said: &[(usize, u64, u64)]) -> bool {
    said.iter()
        .all(|&(_, fence, deleted)| fence <= epoch && deleted <= epoch)
}

pub(crate) fn old_missing_owner(epoch: u64, newest: Option<(u64, u64)>) -> MissingOwner {
    match newest {
        Some((_, floor)) if floor > epoch => MissingOwner::Deleted(floor),
        Some((fence, _)) if fence > epoch => MissingOwner::Fenced(fence),
        _ => MissingOwner::Reclaim,
    }
}

fn old_reply_log(copy: &Replica, held: u64, own: bool) -> Vec<(u64, u64)> {
    match own {
        true => copy.log.clone(),
        false => copy.log.iter().copied().filter(|r| r.1 <= held).collect(),
    }
}

fn old_acked_of(copy: &Replica, mark: Option<&(Vec<(u64, u64)>, u64)>) -> u64 {
    let mark = mark.filter(|m| m.0 == copy.log);
    mark.map_or(0, |m| m.1).max(copy.acked)
}

fn old_handoff(log: &[(u64, u64)], held: u64, acked: u64) -> Option<(u64, u64)> {
    let &(epoch, start) = log.last()?;
    Some((epoch, held.min(start.max(acked))))
}

fn old_gone_ranges(log: &[(u64, u64)], gone: u64) -> Vec<(u64, u64)> {
    let mut out = vec![];
    for (i, &(epoch, start)) in log.iter().enumerate() {
        let end = log.get(i + 1).map_or(u64::MAX, |r| r.1);
        if start < gone {
            out.push((epoch, end.min(gone)));
        }
    }
    out
}

fn old_batch_fits(copy: &Replica, stream: &str, log: &LogId, first_seq: u64, end_seq: u64) -> bool {
    let run_end = copy
        .log
        .iter()
        .find(|r| r.1 > first_seq)
        .map_or(u64::MAX, |r| r.1);
    log.stream == stream
        && log.writer == OWNER
        && copy
            .log
            .iter()
            .rev()
            .find(|r| r.1 <= first_seq)
            .map(|r| r.0)
            == Some(log.epoch)
        && end_seq <= run_end
}

fn same_snapshot(a: &Snapshot, b: &Snapshot) -> bool {
    a.node == b.node && a.log == b.log && a.held == b.held && a.ckpt == b.ckpt
}

fn probe_held(old: &OldCopy, copy: &Replica) -> bool {
    let next = |_: u64, s: u64| match s % 4 {
        0 => Some(s),
        1 => Some(s + 1),
        2 => Some(s + 2),
        _ => None,
    };
    for from in 0..4 {
        if old.held(from, next) != decide::held(&copy.log, from, next) {
            return false;
        }
    }
    true
}

/// `Copy::accept`, of a copy handed off or pulled if `handed` (`decide::accept`).
fn accept_as(
    copy: &mut Replica,
    epoch: u64,
    log: &[(u64, u64)],
    floor: u64,
    handed: bool,
) -> Result<bool, Refused> {
    let next = decide::accept(copy, epoch, log, floor, handed)?;
    if let Some(n) = &next {
        copy.fence = n.fence;
        copy.log = n.log.clone();
        copy.acked = n.acked;
        copy.ckpt = n.ckpt;
        copy.gone = n.gone;
    }
    Ok(next.is_some())
}

#[derive(Clone, Debug)]
enum Ev {
    Promise(u64, u64),
    Accept(u64, Vec<(u64, u64)>, u64, bool),
    AcceptSame(u64),
    Go(u64),
    Mark {
        told_acked: u64,
        told_ckpt: Option<u64>,
        from: u64,
        ok: bool,
    },
}

fn events() -> impl Strategy<Value = Ev> {
    prop_oneof![
        (0u64..12, 0u64..8).prop_map(|(e, f)| Ev::Promise(e, f)),
        (accept_event(), any::<bool>()).prop_map(|((e, l, f), h)| Ev::Accept(e, l, f, h)),
        (0u64..6).prop_map(Ev::AcceptSame),
        prop_oneof![0u64..24, Just(u64::MAX)].prop_map(Ev::Go),
        (
            0u64..24,
            prop::option::of(0u64..24),
            0u64..12,
            any::<bool>()
        )
            .prop_map(|(told_acked, told_ckpt, from, ok)| Ev::Mark {
                told_acked,
                told_ckpt,
                from,
                ok,
            }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: replica promises, accepts, marks, gone points and prefix queries are ballot and
    /// prefix decisions (`Promise`, `Adopt`, `CatchUp`); the extracted functions must agree
    /// with the previous inline logic after every event of a random replica trace.
    #[test]
    fn replica_traces_match_the_old_inline_decisions(
        seed in copies(),
        events in prop::collection::vec(events(), 1..30),
    ) {
        let mut old = OldCopy::from(&seed);
        let mut seed = seed;
        for ev in events {
            match ev {
                Ev::Promise(epoch, floor) => {
                    let old_r = old.promise(epoch, floor);
                    let new_r = seed.promise(epoch, floor);
                    prop_assert_eq!(old_r.as_ref().err(), new_r.as_ref().err());
                    prop_assert_eq!(&old, &OldCopy::from(&seed));
                    if let (Ok(a), Ok(b)) = (old_r, new_r) {
                        prop_assert_eq!(a, OldCopy::from(&b));
                    }
                }
                Ev::Accept(epoch, log, floor, handed) => {
                    let old_r = old.accept_as(epoch, &log, floor, handed);
                    let new_r = accept_as(&mut seed, epoch, &log, floor, handed);
                    prop_assert_eq!(old_r, new_r);
                    prop_assert_eq!(&old, &OldCopy::from(&seed));
                }
                Ev::AcceptSame(floor) => {
                    if let Some(&(epoch, _)) = old.log.last() {
                        let old_log = old.log.clone();
                        let new_log = seed.log.clone();
                        let old_r = old.accept(epoch, &old_log, floor);
                        let new_r = seed.accept(epoch, &new_log, floor);
                        prop_assert_eq!(old_r, new_r);
                        prop_assert_eq!(&old, &OldCopy::from(&seed));
                    }
                }
                Ev::Go(gone) => {
                    let old_r = old.go(gone);
                    let new_r = seed.go(gone);
                    prop_assert_eq!(old_r, new_r);
                    prop_assert_eq!(&old, &OldCopy::from(&seed));
                }
                Ev::Mark {
                    told_acked,
                    told_ckpt,
                    from,
                    ok,
                } => {
                    let (old_asks, new_asks) = (Cell::new(0usize), Cell::new(0usize));
                    let (old_looks, new_looks) = (Cell::new(0usize), Cell::new(0usize));
                    let old_r = old.mark(
                        told_acked,
                        told_ckpt,
                        |k| {
                            old_looks.set(old_looks.get() + 1);
                            k >= from
                        },
                        |k| {
                            old_asks.set(old_asks.get() + 1);
                            ok && k >= from
                        },
                    );
                    let new_r = seed.mark(
                        told_acked,
                        told_ckpt,
                        |k| {
                            new_looks.set(new_looks.get() + 1);
                            k >= from
                        },
                        |k| {
                            new_asks.set(new_asks.get() + 1);
                            ok && k >= from
                        },
                    );
                    prop_assert_eq!(old_r, new_r);
                    // (each callback a retention look: asked as often as before, `keeps`
                    // pins retention)
                    prop_assert_eq!(old_asks.get(), new_asks.get());
                    prop_assert_eq!(old_looks.get(), new_looks.get());
                    prop_assert_eq!(&old, &OldCopy::from(&seed));
                }
            }
            prop_assert_eq!(decide::rank(&seed.log), old.rank());
            prop_assert_eq!(
                decide::runs_held(&seed.log, seed.acked),
                old.runs_held(seed.acked)
            );
            prop_assert_eq!(
                decide::epoch_at(&seed.log, seed.fence),
                old.epoch_at(seed.fence)
            );
            prop_assert_eq!(
                decide::trimmed_to(&seed.log, |e| (e * 3 + 1) % 9),
                old.trimmed_to(|e| (e * 3 + 1) % 9)
            );
            for epoch in 0..6 {
                prop_assert_eq!(
                    decide::visible_end(&seed.log, epoch, seed.fence),
                    old.visible_end(epoch, seed.fence)
                );
            }
            prop_assert_eq!(decide::is_log(&seed.log), old_is_log(&seed.log));
            prop_assert_eq!(
                decide::names_deleted(&seed.log, seed.gone),
                seed.log.iter().any(|r| r.0 < seed.gone)
            );
            prop_assert!(probe_held(&old, &seed));
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: takeover ranking, adopted prefix, checkpoint choice and delete-floor retry are
    /// an owner's ballot and prefix decisions (`Promise`, `Own`); every result must
    /// match the old inline decision on the same random copies, floors and epochs.
    #[test]
    fn takeover_decisions_match_the_old_inline_logic(
        copies in snapshots(),
        floor in 0u64..10,
        epoch in 1u64..12,
    ) {
        let new_best = decide::best(&copies);
        let old_b = old_best(&copies);
        prop_assert_eq!(new_best.is_some(), old_b.is_some());
        if let (Some(a), Some(b)) = (new_best, old_b) {
            prop_assert!(same_snapshot(a, b));
        }
        let new_adopted = decide::adopt(&copies, floor, epoch);
        let old_adopted = old_adopt(&copies, floor, epoch);
        prop_assert!(same_snapshot(&new_adopted.source, &old_adopted.source));
        prop_assert_eq!(new_adopted.log, old_adopted.log);
        prop_assert_eq!(new_adopted.len, old_adopted.len);
        prop_assert_eq!(new_adopted.ckpt, old_adopted.ckpt);
        prop_assert_eq!(new_adopted.ckpt_node, old_adopted.ckpt_node);
        prop_assert_eq!(
            decide::adoptable(&copies, floor).len(),
            copies.iter().filter(|c| c.log.iter().all(|r| r.0 >= floor)).count()
        );
        let live = decide::adoptable(&copies, floor);
        // (a log `runs` cuts at `held`, then appends the epoch)
        for c in &copies {
            let new_runs = decide::runs(c, epoch);
            let old_runs = old_runs(c, epoch);
            prop_assert_eq!(&new_runs, &old_runs);
            let old_h = old_handed(&live, &new_runs, c.held);
            let new_h = decide::handed(&live, &new_runs, c.held);
            prop_assert_eq!(new_h.is_some(), old_h.is_some());
            if let (Some(a), Some(b)) = (new_h, old_h) {
                prop_assert!(same_snapshot(&a, &b));
            }
        }
        prop_assert_eq!(
            decide::from_zero(&valid_log_value(epoch)),
            old_from_zero(&valid_log_value(epoch))
        );
    }
}

fn valid_log_value(epoch: u64) -> Vec<(u64, u64)> {
    vec![(epoch, 0)]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: fetch bounds, current-owner and forgotten-claim checks are fence and prefix
    /// decisions; compare them with the old inline formulas.
    #[test]
    fn ballot_and_prefix_decisions_match_the_old_inline_logic(
        epoch in 0u64..10,
        len in 0u64..10,
        seq in 0u64..10,
        log in raw_nonempty_log(),
        said in prop::collection::vec((0usize..5, 0u64..12, 0u64..12), 0..5),
        newest in prop::option::of((0u64..12, 0u64..12)),
    ) {
        prop_assert_eq!(decide::current(epoch, &said), old_current(epoch, &said));
        prop_assert_eq!(
            decide::missing_owner(epoch, newest),
            old_missing_owner(epoch, newest)
        );
        // logs for fetch_bound, and run_of
        let fb_new = decide::fetch_bound(&log, len, seq);
        let fb_old = old_fetch_bound(&log, len, seq);
        prop_assert_eq!(fb_new.is_ok(), fb_old.is_ok());
        match (fb_new, fb_old) {
            (Ok(a), Ok(b)) => prop_assert_eq!(a, b),
            (Err(a), Err(b)) => prop_assert_eq!(format!("{a:#}"), format!("{b:#}")),
            _ => prop_assert!(false),
        }
        let start = log.first().map_or(0, |r| r.1);
        let at = start + seq % 3;
        prop_assert_eq!(decide::run_of(&log, at), old_run_of(&log, at));
        prop_assert_eq!(decide::expect_matches(Some(seq), len), seq == len);
        prop_assert_eq!(decide::expect_matches(None, len), true);
        prop_assert_eq!(decide::told_gone(true, seq), seq);
        prop_assert_eq!(decide::told_gone(false, seq), 0);
        prop_assert_eq!(decide::checkpoint_still(seq, len), seq >= len);
        prop_assert_eq!(decide::from_zero(&log), old_from_zero(&log));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: the node adapter chooses reply runs, marks, checkpoints, gone ranges and hand-off
    /// copies before feeding the owner; the extracted functions must equal the old inline
    /// logic for every copy, mark and batch shape.
    #[test]
    fn adapter_decisions_match_the_old_inline_logic(
        copy in copies(),
        held in 0u64..16,
        acked in 0u64..16,
        gone in 0u64..16,
        own in any::<bool>(),
        mark in prop::option::of((valid_log(), 0u64..16)),
        new_log in valid_log(),
        new_acked in 0u64..16,
        old_log in valid_log(),
        old_mark in 0u64..16,
        stream in prop_oneof![Just("s"), Just("t")],
        batch_stream in prop_oneof![Just("s"), Just("t")],
        batch_writer in prop_oneof![Just(OWNER), Just("w")],
        batch_epoch in 0u64..6,
        owner_epoch in 0u64..6,
        first_seq in 0u64..8,
        end_seq in 0u64..8,
        marked in any::<bool>(),
        write_mark in any::<bool>(),
        changed in any::<bool>(),
        ckpt_changed in any::<bool>(),
        went in any::<bool>(),
        asked in any::<bool>(),
        before in prop::option::of(prop::option::of(0u64..8)),
        after in prop::option::of(0u64..8),
    ) {
        let want_carry = old_carry(&old_log, old_mark, &new_log, new_acked);
        prop_assert_eq!(decide::carry(&old_log, old_mark, &new_log, new_acked), want_carry);
        prop_assert_eq!(crate::owned::carry(&old_log, old_mark, &new_log, new_acked), want_carry);
        let (got, grew) = decide::carried_mark(&old_log, old_mark, &new_log, new_acked);
        let want = old_carry(&old_log, old_mark, &new_log, new_acked);
        prop_assert_eq!(got, want);
        prop_assert_eq!(grew, want > old_mark);
        prop_assert_eq!(decide::reply_log(copy.clone(), held, own), old_reply_log(&copy, held, own));
        let old_live = OldCopy::from(&copy).live(gone);
        prop_assert_eq!(decide::live(&copy, gone), Replica {
            fence: old_live.fence,
            log: old_live.log,
            acked: old_live.acked,
            ckpt: old_live.ckpt,
            gone: old_live.gone,
        });
        let mark_ref = mark.as_ref();
        prop_assert_eq!(decide::acked_of(&copy, mark_ref), old_acked_of(&copy, mark_ref));
        let copy_for_handoff = copy.clone();
        let new_handoff = decide::handoff(&copy.log, held, acked).map(|h| (h.epoch, h.gone));
        prop_assert_eq!(new_handoff, old_handoff(&copy_for_handoff.log, held, acked));
        prop_assert_eq!(
            decide::gone_ranges(&copy.log, gone).collect::<Vec<_>>(),
            old_gone_ranges(&copy.log, gone)
        );
        let log = LogId { stream: batch_stream.into(), writer: batch_writer.into(), epoch: batch_epoch };
        prop_assert_eq!(
            decide::batch_fits(&copy, stream, &log, first_seq, end_seq),
            old_batch_fits(&copy, stream, &log, first_seq, end_seq)
        );
        prop_assert_eq!(
            decide::accept_writes(marked, write_mark, changed, ckpt_changed, went),
            (marked && write_mark) || changed || ckpt_changed || went
        );
        prop_assert_eq!(
            decide::checkpoint_kept(asked, before, after),
            asked || before.is_some_and(|b| b != after)
        );
        let want_forgotten = Replica { fence: copy.fence, ..Default::default() };
        prop_assert_eq!(decide::forgotten(&copy), want_forgotten);
        prop_assert_eq!(
            decide::checkpoint_still(held, gone),
            held >= gone
        );
        // (owner batch identity: stream, writer, epoch and next sequence number)
        let matches = log.stream == stream
            && log.writer == OWNER
            && log.epoch == owner_epoch
            && first_seq == held;
        prop_assert_eq!(
            decide::owner_batch_matches(stream, owner_epoch, held, &log, first_seq),
            matches
        );
    }
}

/// The mark callbacks and same-log accept in one deterministic edge pair (the random traces
/// cover them; these name the branches the old inline logic guarded).
#[test]
fn a_mark_asks_keeps_only_for_a_new_told_checkpoint() {
    for (old_ckpt, told_ckpt, still, keeps_ok) in [
        (Some(3), Some(3), true, false),
        (Some(3), Some(4), true, true),
        (None, Some(4), true, false),
        (Some(5), Some(4), false, true),
    ] {
        let copy = Replica {
            fence: 2,
            log: vec![(1, 0)],
            acked: 7,
            ckpt: old_ckpt,
            gone: 0,
        };
        let mut old = OldCopy::from(&copy);
        let mut new = copy.clone();
        let old_asks = Cell::new(0usize);
        let new_asks = Cell::new(0usize);
        let old_r = old.mark(
            8,
            told_ckpt,
            |_| still,
            |k| {
                old_asks.set(old_asks.get() + 1);
                keeps_ok && k < 8
            },
        );
        let new_r = new.mark(
            8,
            told_ckpt,
            |_| still,
            |k| {
                new_asks.set(new_asks.get() + 1);
                keeps_ok && k < 8
            },
        );
        assert_eq!(old_r, new_r);
        assert_eq!(old_asks.get(), new_asks.get());
        assert_eq!(old, OldCopy::from(&new));
    }
}

#[test]
fn a_same_log_accept_is_a_noop() {
    let mut c = Replica {
        fence: 3,
        log: vec![(1, 0), (3, 2)],
        acked: 3,
        ckpt: Some(1),
        gone: 1,
    };
    let mut old = OldCopy::from(&c);
    let log = c.log.clone();
    assert_eq!(c.accept(3, &log, 0), Ok(false));
    assert_eq!(old.accept(3, &log, 0), Ok(false));
    assert_eq!(old, OldCopy::from(&c));
}

#[test]
fn malformed_logs_and_empty_logs_follow_the_old_predicates() {
    for log in [
        vec![],
        vec![(0, 0)],
        vec![(1, 1)],
        vec![(1, 0), (2, 2), (3, 1)],
        vec![(1, 0), (2, 2), (2, 3)],
        vec![(1, 0), (2, 1)],
        vec![(1, 0), (2, 0)],
        vec![(1, 0), (2, 3), (4, 3)],
    ] {
        assert_eq!(decide::is_log(&log), old_is_log(&log));
        assert_eq!(decide::from_zero(&log), old_from_zero(&log));
    }
    let log = vec![(2, 4), (3, 6)];
    assert!(decide::fetch_bound(&log, 10, 2).is_err());
    assert_eq!(
        decide::fetch_bound(&log, 10, 5).unwrap(),
        old_fetch_bound(&log, 10, 5).unwrap()
    );
}

/// Why: the ballot boundaries are where a refactor drifts unseen (`<` for `<=`): a promise at
/// the fence, at the floor and against fence 0, and an accept at the fence and the floor, must
/// refuse or take exactly as the inline checks did (model rules `fence`, `delete_refuses`).
#[test]
fn ballot_boundaries_match_the_old_inline_checks() {
    let copies = [
        Replica::default(),
        Replica {
            fence: 3,
            log: vec![(1, 0), (3, 2)],
            acked: 3,
            ckpt: Some(1),
            gone: 1,
        },
    ];
    for copy in copies {
        let f = copy.fence;
        for epoch in [0, f.saturating_sub(1), f, f + 1, f + 2] {
            for floor in [0, epoch.saturating_sub(1), epoch, epoch + 1, 2] {
                let (mut old, mut new) = (OldCopy::from(&copy), copy.clone());
                let (a, b) = (old.promise(epoch, floor), new.promise(epoch, floor));
                assert_eq!(
                    a.as_ref().err(),
                    b.as_ref().err(),
                    "promise {epoch} at {floor}"
                );
                if let (Ok(a), Ok(b)) = (a, b) {
                    assert_eq!(a, OldCopy::from(&b));
                }
                assert_eq!(old, OldCopy::from(&new));
                let log = [(1, 0), (epoch.max(2), 4)];
                let (mut old, mut new) = (OldCopy::from(&copy), copy.clone());
                assert_eq!(
                    old.accept(epoch, &log, floor),
                    new.accept(epoch, &log, floor),
                    "accept {epoch} at {floor}"
                );
                assert_eq!(old, OldCopy::from(&new));
                let (mut old, mut new) = (OldCopy::from(&copy), copy.clone());
                assert_eq!(
                    old.accept_as(epoch, &log, floor, true),
                    accept_as(&mut new, epoch, &log, floor, true),
                    "handed {epoch} at {floor}"
                );
                assert_eq!(old, OldCopy::from(&new));
            }
        }
    }
}

/// Why (OwnedSettle rules `under_fence`, `newest_wins`): a node a failed claim fenced at 5
/// takes a handed log of epoch 3 over its own of epoch 2 and keeps the fence, so the owner of
/// epoch 3 still gets no answer it counts; it takes its own log again (for how far it is held:
/// nothing of the log changes), and no older one nor another of its epoch, and an owner's own
/// write below the fence is refused as ever.
#[test]
fn a_handed_log_is_taken_under_a_newer_fence_and_the_fence_stays() {
    let mut c = Replica {
        fence: 5,
        log: vec![(2, 0)],
        ..Default::default()
    };
    let newer = [(2, 0), (3, 4)];
    assert_eq!(c.accept(3, &newer, 0), Err(Refused::Fenced(5)));
    assert_eq!(accept_as(&mut c, 3, &newer, 0, true), Ok(true));
    assert_eq!((c.fence, &c.log[..]), (5, &newer[..]));
    assert_eq!(accept_as(&mut c, 3, &newer, 0, true), Ok(false));
    for (epoch, log) in [(2, &[(2, 0)][..]), (3, &[(3, 0)][..])] {
        let r = accept_as(&mut c, epoch, log, 0, true);
        assert_eq!(r, Err(Refused::Fenced(5)));
    }
    assert_eq!(c.accept(3, &newer, 0), Err(Refused::Fenced(5)));
    assert_eq!(c.log, newer);
}

/// Why: ties in the takeover's ranking pick the same copy as before (`max_by_key` keeps the
/// last of equals; model rules `stamp_epoch`, `rank_held`), and an empty set adopts nothing.
#[test]
fn ranking_ties_pick_the_old_copy() {
    let c = |node, log: &[(u64, u64)], held, ckpt| Snapshot {
        node,
        log: log.to_vec(),
        held,
        ckpt,
    };
    let sets = [
        vec![],
        vec![c(0, &[(1, 0)], 2, None), c(1, &[(1, 0)], 2, None)],
        vec![
            c(2, &[(1, 0), (4, 3)], 2, Some(1)),
            c(0, &[(1, 0)], 2, Some(1)),
            c(1, &[(1, 0), (4, 5)], 2, Some(0)),
        ],
    ];
    for copies in sets {
        let (a, b) = (decide::best(&copies), old_best(&copies));
        assert_eq!(a.map(|c| c.node), b.map(|c| c.node));
        for floor in 0..5 {
            let (a, b) = (
                decide::adopt(&copies, floor, 9),
                old_adopt(&copies, floor, 9),
            );
            assert!(same_snapshot(&a.source, &b.source));
            assert_eq!(
                (a.log, a.len, a.ckpt, a.ckpt_node),
                (b.log, b.len, b.ckpt, b.ckpt_node)
            );
        }
    }
}

/// Why: a log's runs start at rising numbers (`is_log`): one whose two runs start at the same
/// number names two owners' entries at one number, and an owner offering it is refused as
/// malformed, the copy left as it was (model `Adopt`; the mutant `<=` for `<` in `is_log` went
/// unseen by the random traces, whose malformed logs were refused for their epoch first).
#[test]
fn a_log_with_two_runs_at_one_number_is_refused() {
    for log in [vec![(1, 0), (2, 0)], vec![(1, 0), (2, 3), (4, 3)]] {
        let epoch = log.last().unwrap().0;
        let copy = Replica::default();
        let (mut old, mut new) = (OldCopy::from(&copy), copy.clone());
        assert_eq!(new.accept(epoch, &log, 0), Err(Refused::Malformed));
        assert_eq!(old.accept(epoch, &log, 0), Err(Refused::Malformed));
        assert_eq!(new, copy);
    }
}

fn looked(log: &[(u64, u64)], held: u64, acked: u64, ckpt: Option<u64>) -> decide::Looked {
    let log = log.to_vec();
    decide::Looked {
        log,
        held,
        acked,
        ckpt,
    }
}

/// Why (OwnedSettle rule `keeps_ckpt`): the best copy may be of a node that was down as the owner
/// told the others its mark and its checkpoint, or of an owner that took the stream over on that
/// node alone and told nothing. A mark cut to that one's refuses the checkpoint (it lies past
/// it), and says the log is held no further than it.
#[test]
fn a_pulled_copy_has_the_mark_and_the_checkpoint_of_the_others_that_agree() {
    let log = [(1, 0)];
    let (told, lags) = (looked(&log, 9, 9, Some(5)), looked(&log, 9, 5, None));
    for copies in [[told.clone(), lags.clone()], [lags, told.clone()]] {
        assert_eq!(decide::pulled(&copies), Some(told.clone()));
    }
    // (a newer owner's runs, from where the log before it ends)
    let newer = [(1, 0), (2, 9)];
    let copies = [told.clone(), looked(&newer, 9, 0, None)];
    assert_eq!(decide::pulled(&copies), Some(looked(&newer, 9, 9, Some(5))));
    // (one whose runs part from the older's below the checkpoint takes neither)
    let parted = [(1, 0), (3, 4)];
    let copies = [told, looked(&parted, 6, 2, None)];
    assert_eq!(decide::pulled(&copies), Some(looked(&parted, 4, 2, None)));
    assert_eq!(decide::pulled(&[looked(&[], 0, 0, None)]), None);
}

proptest! {
    /// Why: of any copies, what a settling node takes is one a node of the replica engine takes
    /// (`go`, a mark past the checkpoint), of the newest log, and against a reference that asks of
    /// each number whether the copies agree on who wrote it.
    #[test]
    fn a_pulled_copy_is_the_newest_with_what_the_agreeing_ones_were_told(
        raw in prop::collection::vec(
            (prop::collection::btree_map(1u64..5, 0u64..6, 0..4), 0u64..8, 0u64..8, prop::option::of(0u64..8)),
            0..5,
        ),
    ) {
        let copies: Vec<decide::Looked> = raw
            .into_iter()
            .map(|(runs, held, acked, ckpt)| {
                let mut log: Vec<(u64, u64)> = vec![];
                for (e, at) in runs {
                    let at = if log.is_empty() { 0 } else { at };
                    if log.last().is_none_or(|l| l.1 < at) {
                        log.push((e, at));
                    }
                }
                looked(&log, held, acked, ckpt.filter(|k| *k < acked))
            })
            .collect();
        let writer = |log: &[(u64, u64)], k: u64| log.iter().rev().find(|r| r.1 <= k).map(|r| r.0);
        let Some(to) = decide::pulled(&copies) else {
            prop_assert!(copies.iter().all(|c| c.log.is_empty()));
            return Ok(());
        };
        // (as an owner ranks a copy: by the runs it holds)
        let runs = |c: &decide::Looked| -> Vec<(u64, u64)> {
            c.log.iter().copied().filter(|r| r.1 <= c.held).collect()
        };
        let newest = copies.iter().map(|c| decide::rank(&runs(c))).max().unwrap();
        prop_assert_eq!(decide::rank(&to.log), newest);
        let of = |c: &&decide::Looked| runs(c) == to.log;
        let start = to.log.last().unwrap().1;
        // (what a copy says of the first `n` numbers holds where the logs agree on each of them)
        let agrees = |c: &decide::Looked, n: u64| {
            !c.log.is_empty() && (0..n).all(|k| writer(&c.log, k) == writer(&to.log, k))
        };
        let acked = copies.iter().filter(|c| agrees(c, c.acked)).map(|c| c.acked).max();
        prop_assert!(to.acked >= acked.unwrap_or(0));
        // (a checkpoint is acknowledged, so the mark is past it)
        let marks = |c: &decide::Looked| c.acked == to.acked && (c.log == to.log || agrees(c, to.acked));
        prop_assert!(to.acked == to.ckpt.map_or(0, |k| k + 1) || copies.iter().any(marks));
        for k in copies.iter().filter_map(|c| c.ckpt.filter(|k| agrees(c, k + 1))) {
            prop_assert!(to.ckpt >= Some(k), "checkpoint {}", k);
        }
        if let Some(k) = to.ckpt {
            prop_assert!(k < to.acked);
            prop_assert!(copies.iter().any(|c| c.ckpt == Some(k) && agrees(c, k + 1)));
        }
        let most = copies.iter().filter(of).map(|c| c.held).max().unwrap_or(0);
        prop_assert!(to.held <= most && to.held <= start.max(to.acked));
    }
}
