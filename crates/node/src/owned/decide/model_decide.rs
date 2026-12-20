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

fn refusal() -> impl Strategy<Value = Refused> {
    prop_oneof![
        Just(Refused::Malformed),
        Just(Refused::Written),
        (0u64..10).prop_map(Refused::Fenced),
        (0u64..10).prop_map(Refused::Deleted),
    ]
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
        if !old_is_log(log) || log.last().is_none_or(|r| r.0 != epoch) {
            return Err(Refused::Malformed);
        }
        if log.iter().any(|r| r.0 < floor) {
            return Err(Refused::Deleted(floor));
        }
        if epoch < self.fence {
            return Err(Refused::Fenced(self.fence));
        }
        if self.log == log {
            return Ok(false);
        }
        let ckpt = old_carry(&self.log, self.ckpt.map_or(0, |k| k + 1), log, 0);
        self.ckpt = ckpt.checked_sub(1);
        self.gone = old_carry(&self.log, self.gone, log, 0);
        self.acked = old_carry(&self.log, self.acked, log, 0).max(ckpt);
        self.fence = epoch;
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

pub(crate) fn old_source(held: &[(usize, u64)], len: u64, round: usize) -> Option<usize> {
    let holders: Vec<usize> = (0..held.len()).filter(|&i| held[i].1 >= len).collect();
    holders.get(round % holders.len().max(1)).copied()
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

pub(crate) fn old_refused(why: &[Refused], got: usize, need: usize) -> anyhow::Error {
    let worst = why.iter().max_by_key(|r| match r {
        Refused::Deleted(e) => (2, *e),
        Refused::Fenced(e) => (1, *e),
        Refused::Written => (0, 1),
        Refused::Malformed => (0, 0),
    });
    match worst {
        Some(r) => anyhow::Error::new(*r).context(format!("{got} of the {need} nodes needed")),
        None => anyhow::anyhow!("{got} of the {need} nodes needed answered"),
    }
}

pub(crate) fn old_not_taken(
    why: &[Refused],
    unsent: usize,
    nodes: usize,
    got: usize,
    need: usize,
) -> anyhow::Error {
    match !why.is_empty() && why.len() + unsent == nodes {
        true => old_refused(why, got, need),
        false => anyhow::anyhow!(
            "{got} of the {need} nodes needed took the log, {} of {nodes} refused it: outcome unknown",
            why.len()
        ),
    }
}

pub(crate) fn old_enough(ids: &[u32], took: &[usize], need: usize, lists: &[u32]) -> bool {
    let mask = (took.iter())
        .filter_map(|&i| ids.get(i))
        .fold(0u32, |m, &id| m | 1u32.checked_shl(id).unwrap_or(0));
    took.len() >= need
        && (lists.iter()).all(|&l| l == 0 || (mask & l).count_ones() * 2 > l.count_ones())
}

pub(crate) fn old_with_unknown(e: anyhow::Error, ids: &[u32], lists: &[u32]) -> anyhow::Error {
    let known = ids
        .iter()
        .fold(0u32, |m, &id| m | 1u32.checked_shl(id).unwrap_or(0));
    match lists.iter().any(|&l| l & !known != 0) {
        true => {
            e.context("a list of the stream names a node added since the takeover: take over again")
        }
        false => e,
    }
}

pub(crate) fn old_not_promised(
    why: &[Refused],
    ids: &[u32],
    lists: &[u32],
    promised: usize,
    need: usize,
) -> anyhow::Error {
    if promised < need {
        return old_refused(why, promised, need);
    }
    let e = anyhow::anyhow!(
        "{promised} of the stream's nodes promised, not a majority of each list its nodes name: \
         its nodes changed under the takeover"
    );
    old_with_unknown(e, ids, lists)
}

pub(crate) enum OldAnswer {
    Copy(Snapshot),
    Refused(Refused),
    None,
}

pub(crate) fn old_promise_answer(node: usize, answer: Option<PromiseReply>) -> OldAnswer {
    match answer {
        Some((log, _, None, _)) if !old_from_zero(&log) => OldAnswer::Refused(Refused::Malformed),
        Some((log, held, None, ckpt)) => OldAnswer::Copy(Snapshot {
            node,
            log,
            held,
            ckpt,
        }),
        Some((_, _, Some(r), _)) => OldAnswer::Refused(r),
        None => OldAnswer::None,
    }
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

pub(crate) fn old_newer_of_answers(said: &[(u64, u64)], node_count: usize) -> Option<(u64, u64)> {
    (said.len() > node_count / 2).then(|| {
        let newest = |f: fn(&(u64, u64)) -> u64| said.iter().map(f).max().unwrap_or(0);
        (newest(|s| s.0), newest(|s| s.1))
    })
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

fn same_err(a: anyhow::Error, b: anyhow::Error) -> bool {
    format!("{a:#}") == format!("{b:#}")
        && a.downcast_ref::<Refused>() == b.downcast_ref::<Refused>()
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

#[derive(Clone, Debug)]
enum Ev {
    Promise(u64, u64),
    Accept(u64, Vec<(u64, u64)>, u64),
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
        accept_event().prop_map(|(e, l, f)| Ev::Accept(e, l, f)),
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
                Ev::Accept(epoch, log, floor) => {
                    let old_r = old.accept(epoch, &log, floor);
                    let new_r = seed.accept(epoch, &log, floor);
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
    /// the coordinator's ballot and prefix decisions (`Promise`, `Own`); every result must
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

/// Why: a node a claim's answers name twice is one node: it covers its list once, and two of
/// its answers are not two nodes of it (cargo-mutants: `^` for `|` in `claimed`'s mask).
#[test]
fn a_node_named_twice_covers_its_list_once() {
    assert!(decide::claimed(&[1], &[0, 0], 1, &[0b10], false));
    assert!(!decide::claimed(&[1, 2], &[0, 0], 2, &[0b110], false));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why (crates/models/src/owned_writer.rs, rules `fence_set`, `owned_log`): a claim's
    /// quorum is what keeps a plain writer's acknowledged batch and an owner apart. Against
    /// a reference written from the rule, not from `decide`: with no owner's log handed over,
    /// every node of the stream and of each list named (`n - k + 1` with `k = 1`); with one, a
    /// majority of each (the old `enough`). Its reason is told only when it needed more than a
    /// majority.
    #[test]
    fn a_claim_needs_every_node_until_an_owner_s_log_is_handed_over(
        ids in prop::collection::vec(0u32..40, 0..6),
        took in prop::collection::vec(0usize..6, 0..6),
        nodes in 0usize..7,
        lists in prop::collection::vec(prop_oneof![Just(0u32), any::<u32>(), 0u32..64], 0..4),
        owned in any::<bool>(),
    ) {
        let majority = nodes / 2 + 1;
        let mask = (took.iter())
            .filter_map(|&i| ids.get(i))
            .fold(0u32, |m, &id| m | 1u32.checked_shl(id).unwrap_or(0));
        let want = match owned {
            true => old_enough(&ids, &took, majority, &lists),
            false => took.len() >= nodes.max(majority) && lists.iter().all(|&l| l & !mask == 0),
        };
        prop_assert_eq!(decide::claimed(&ids, &took, nodes, &lists, owned), want);
        prop_assert_eq!(decide::claim_need(nodes, owned), if owned { majority } else { nodes.max(1) });
        let said = format!("{:#}", decide::unclaimed(anyhow::anyhow!("x"), owned, nodes));
        prop_assert_eq!(said.contains("no owner has held"), !owned && nodes > 2, "{}", said);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: quorum counting, list-majority checks, refusal classification and the errors a
    /// takeover or append returns are the coordinator's quorum decisions (`Own`, `Append`,
    /// `Refuse`, `Serve`); they must match the old inline logic on every mask and answer set.
    #[test]
    fn quorum_and_refusal_decisions_match_the_old_inline_logic(
        ids in prop::collection::vec(0u32..40, 0..6),
        took in prop::collection::vec(0usize..6, 0..6),
        need in 0usize..6,
        lists in prop::collection::vec(prop_oneof![Just(0u32), any::<u32>()], 0..4),
        why in prop::collection::vec(refusal(), 0..5),
        unsent in 0usize..5,
        nodes in 0usize..6,
        got in 0usize..6,
        promised in 0usize..6,
    ) {
        prop_assert_eq!(decide::enough(&ids, &took, need, &lists), old_enough(&ids, &took, need, &lists));
        prop_assert!(same_err(
            decide::not_promised(why.clone(), &ids, &lists, promised, need),
            old_not_promised(&why, &ids, &lists, promised, need),
        ));
        prop_assert!(same_err(
            decide::not_taken(why.clone(), unsent, nodes, got, need),
            old_not_taken(&why, unsent, nodes, got, need),
        ));
        prop_assert!(same_err(
            decide::with_unknown(anyhow::anyhow!("x"), &ids, &lists),
            old_with_unknown(anyhow::anyhow!("x"), &ids, &lists),
        ));
        prop_assert!(same_err(
            decide::refused(why.clone(), got, need),
            old_refused(&why, got, need),
        ));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: promise-answer classification, catch-up bounds, current-owner and forgotten-claim
    /// checks are ballot/fence/prefix decisions; compare them with the old inline formulas.
    #[test]
    fn ballot_and_prefix_decisions_match_the_old_inline_logic(
        answer in prop::option::of((
            prop_oneof![Just(vec![(1u64, 0)]), raw_log()],
            0u64..12,
            prop::option::of(refusal()),
            prop::option::of(0u64..12),
        )),
        node in 0usize..10,
        epoch in 0u64..10,
        len in 0u64..10,
        seq in 0u64..10,
        log in raw_nonempty_log(),
        held in prop::collection::vec((0usize..5, 0u64..8), 0..5),
        round in 0usize..10,
        said in prop::collection::vec((0usize..5, 0u64..12, 0u64..12), 0..5),
        pairs in prop::collection::vec((0u64..12, 0u64..12), 0..5),
        node_count in 0usize..6,
        newest in prop::option::of((0u64..12, 0u64..12)),
        why in prop::collection::vec(refusal(), 0..4),
    ) {
        let old_ans = old_promise_answer(node, answer.clone());
        let new_ans = decide::promise_answer(node, answer);
        match (new_ans, old_ans) {
            (PromiseAnswer::Copy(a), OldAnswer::Copy(b)) => prop_assert!(same_snapshot(&a, &b)),
            (PromiseAnswer::Refused(a), OldAnswer::Refused(b)) => prop_assert_eq!(a, b),
            (PromiseAnswer::None, OldAnswer::None) => {}
            _ => prop_assert!(false, "classification differs"),
        }
        prop_assert_eq!(decide::source(&held, len, round), old_source(&held, len, round));
        prop_assert_eq!(decide::current(epoch, &said), old_current(epoch, &said));
        prop_assert_eq!(
            decide::newer_of_answers(&pairs, node_count),
            old_newer_of_answers(&pairs, node_count)
        );
        prop_assert_eq!(
            decide::missing_owner(epoch, newest),
            old_missing_owner(epoch, newest)
        );
        prop_assert_eq!(decide::current(epoch, &said), old_current(epoch, &said));
        // logs for fetch_bound, run_of and catch-up bounds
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
        let first = decide::sync_first(&log, at, Some(seq));
        prop_assert_eq!(first, Some(seq).map_or(old_run_of(&log, at).1, |f| f));
        let none_first = decide::sync_first(&log, at, None);
        prop_assert_eq!(none_first, old_run_of(&log, at).1);
        prop_assert_eq!(decide::sync_gone(seq, len), seq.min(len));
        prop_assert_eq!(decide::sync_takes_gone(seq, held.len() as u64), seq > held.len() as u64);
        prop_assert_eq!(
            decide::fenced(&why),
            why.iter().any(|r| matches!(r, Refused::Fenced(_)))
        );
        prop_assert_eq!(decide::took(seq, len), seq >= len);
        prop_assert_eq!(decide::append_needs_catch_up(seq >= len), seq < len);
        prop_assert_eq!(
            decide::source_index(&held, len),
            held.iter().position(|h| h.1 >= len)
        );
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

/// Why: majority counting is the quorum rule (`Own`, `Append`, `OldAck`; `majority_tail`,
/// `joint`): every mask, need and list boundary must agree with the old formula, including
/// duplicate and out-of-range ids and a list naming an id the cluster no longer has.
#[test]
fn quorum_rules_cover_canonical_masks() {
    for ids in [
        vec![0u32, 1, 2, 3, 4],
        vec![0, 0, 1, 2],
        vec![0, 31, 32, 33],
    ] {
        for mask in 0u32..32 {
            let took: Vec<usize> = (0..5).filter(|i| mask & (1 << i) != 0).collect();
            for need in 0usize..=5 {
                for l in [0u32, 1, 2, 3, 7, 15, 31, u32::MAX] {
                    for lists in [vec![], vec![l], vec![l, 31], vec![l, u32::MAX]] {
                        assert_eq!(
                            decide::enough(&ids, &took, need, &lists),
                            old_enough(&ids, &took, need, &lists),
                            "ids {ids:?}, took {took:?}, need {need}, lists {lists:?}"
                        );
                    }
                }
            }
        }
    }
    for (ids, lists) in [
        (vec![1u32, 2, 3], vec![1 << 1]),
        (vec![1, 1, 2], vec![1 << 1]),
        (vec![1, 2, 3], vec![(1 << 1) | (1 << 4)]),
        (vec![1, 2, 3], vec![1 << 4]),
        (vec![33, 2], vec![1 << 2]),
        (vec![33, 2], vec![1 << 5]),
        (vec![], vec![1]),
        (vec![1, 2], vec![0]),
    ] {
        let new = decide::with_unknown(anyhow::anyhow!("x"), &ids, &lists);
        let old = old_with_unknown(anyhow::anyhow!("x"), &ids, &lists);
        assert_eq!(format!("{new:#}"), format!("{old:#}"));
    }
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
            }
        }
    }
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
