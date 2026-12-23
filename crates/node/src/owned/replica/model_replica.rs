//! Differential model of the owned replica state machine (`spec/OWNED.md` §9): random traces
//! of replica requests, crashes and cancellations through the new `Replica::step` host
//! adapter and an independent reference of the previous `LocalNode::owned_control` /
//! `Copies::drive` inline path. The reference shares no decision helper with the engine (it
//! carries its own old `Copy` operations, like `owned::decide::model_decide`).
//!
//! Every trace compares after each step: the reply, the stored `Copy`, the RAM owned fence,
//! the committed mark, the retention keep and pin side effects, and the gone ranges. Crash and
//! cancel points are injected at every boundary: after receive, after the decision and before
//! the write, after `db.durable` and before the reply, and after a reply.

use super::*;
use crate::owned::Copy;
use leader0_wire::proto::Refused;
use proptest::prelude::*;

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
    prop::collection::vec((0u64..4, 0u64..4), 0..4)
}

// ---------------------------------------------------------------------------
// Independent reference: the previous inline `Copy` / `Copies` / `owned_control` path.
// ---------------------------------------------------------------------------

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

fn old_live(copy: &Copy, floor: u64) -> Copy {
    match copy.log.iter().any(|r| r.0 < floor) {
        true => Copy {
            fence: copy.fence,
            log: Vec::new(),
            acked: 0,
            ckpt: None,
            gone: 0,
        },
        false => copy.clone(),
    }
}

fn old_promise(copy: &Copy, epoch: u64, floor: u64) -> Result<(Copy, Copy), Refused> {
    if epoch < floor {
        return Err(Refused::Deleted(floor));
    }
    if epoch <= copy.fence {
        return Err(Refused::Fenced(copy.fence));
    }
    let mut handed = old_live(copy, floor);
    handed.fence = epoch;
    let mut stored = copy.clone();
    stored.fence = epoch;
    Ok((stored, handed))
}

fn old_accept(
    copy: &Copy,
    epoch: u64,
    log: &[(u64, u64)],
    floor: u64,
    handed: bool,
) -> Result<Option<Copy>, Refused> {
    if !old_is_log(log) || log.last().is_none_or(|r| r.0 != epoch) {
        return Err(Refused::Malformed);
    }
    if log.iter().any(|r| r.0 < floor) {
        return Err(Refused::Deleted(floor));
    }
    // (a copy handed off or pulled: refused only if the node has another log as new)
    let past = match handed {
        true => copy.log[..] != *log && copy.log.iter().any(|r| r.0 >= epoch),
        false => true,
    };
    if epoch < copy.fence && past {
        return Err(Refused::Fenced(copy.fence));
    }
    if copy.log == log {
        return Ok(None);
    }
    let mark = old_carry(&copy.log, copy.ckpt.map_or(0, |k| k + 1), log, 0);
    let ckpt = mark.checked_sub(1);
    let gone = old_carry(&copy.log, copy.gone, log, 0);
    let acked = old_carry(&copy.log, copy.acked, log, 0).max(mark);
    Ok(Some(Copy {
        fence: copy.fence.max(epoch),
        log: log.to_vec(),
        acked,
        ckpt,
        gone,
    }))
}

fn old_go(copy: &Copy, gone: u64) -> Result<(bool, u64), Refused> {
    let bound = copy.log.last().map_or(0, |r| r.1).max(copy.acked);
    if gone == u64::MAX || gone > bound {
        return Err(Refused::Malformed);
    }
    Ok((gone > copy.gone, copy.gone.max(gone)))
}

fn old_checkpoint_still(k: u64, gone: u64) -> bool {
    k >= gone
}

fn old_keep_candidate(
    old_acked: u64,
    old_ckpt: Option<u64>,
    told_acked: u64,
    told_ckpt: Option<u64>,
    old_still: bool,
) -> Option<u64> {
    let acked = old_acked.max(told_acked);
    let mine = old_ckpt.filter(|_| old_still);
    told_ckpt.filter(|&k| k < acked && mine != Some(k))
}

fn old_mark(
    old_acked: u64,
    old_ckpt: Option<u64>,
    told_acked: u64,
    told_ckpt: Option<u64>,
    old_still: bool,
    told_kept: bool,
) -> (bool, u64, Option<u64>) {
    let old = (old_acked, old_ckpt);
    let acked = old_acked.max(told_acked);
    let mine = old_ckpt.filter(|_| old_still);
    let told = told_ckpt.filter(|&k| k < acked && (mine == Some(k) || told_kept));
    let ckpt = mine.max(told);
    (old != (acked, ckpt), acked, ckpt)
}

fn old_accept_writes(
    marked: bool,
    write_mark: bool,
    changed: bool,
    ckpt_changed: bool,
    went: bool,
) -> bool {
    (marked && write_mark) || changed || ckpt_changed || went
}

fn old_checkpoint_kept(asked: bool, before: Option<Option<u64>>, after: Option<u64>) -> bool {
    asked || before.is_some_and(|b| b != after)
}

fn old_told_gone(no_batch: bool, gone: u64) -> u64 {
    match no_batch {
        true => gone,
        false => 0,
    }
}

fn old_forgotten(copy: &Copy) -> Copy {
    Copy {
        fence: copy.fence,
        log: Vec::new(),
        acked: 0,
        ckpt: None,
        gone: 0,
    }
}

fn old_reply_log(copy: &Copy, held: u64, own: bool) -> Vec<(u64, u64)> {
    match own {
        true => copy.log.clone(),
        false => copy.log.iter().copied().filter(|r| r.1 <= held).collect(),
    }
}

fn old_acked_of(copy: &Copy, mark: Option<&(Vec<(u64, u64)>, u64)>) -> u64 {
    let mark = mark.filter(|m| m.0 == copy.log);
    mark.map_or(0, |m| m.1).max(copy.acked)
}

fn old_carried_mark(
    old_log: &[(u64, u64)],
    old_mark: u64,
    new_log: &[(u64, u64)],
    acked: u64,
) -> (u64, bool) {
    let mark = old_carry(old_log, old_mark, new_log, acked);
    (mark, mark > old_mark)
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

// ---------------------------------------------------------------------------
// Host simulation (store observations for both paths)
// ---------------------------------------------------------------------------

#[derive(Clone, Default, Debug, PartialEq, Eq)]
struct Host {
    committed: Option<(Vec<(u64, u64)>, u64)>,
    keep: Option<u64>,
    pinned: Option<u64>,
    gone_ranges: Vec<(u64, u64)>,
}

impl Host {
    fn held_of(&self, copy: &Copy) -> u64 {
        // A deterministic store observation over the copy's fields: a wrong reply copy (or a
        // wrong log/mark) changes `held`, as a real `held_copy` would.
        copy.gone
            .max(copy.acked)
            .max(copy.log.last().map_or(0, |r| r.1))
    }

    fn acked_of(&self, copy: &Copy) -> u64 {
        old_acked_of(copy, self.committed.as_ref())
    }

    fn mark(&mut self, log: &[(u64, u64)], acked: u64) {
        let old = self.committed.clone().unwrap_or_default();
        let (mark, _) = old_carried_mark(&old.0, old.1, log, acked);
        self.committed = Some((log.to_vec(), mark));
    }

    fn pin(&mut self, k: u64, ok: bool) -> bool {
        if ok {
            let at = self.pinned.get_or_insert(k);
            *at = (*at).min(k);
        }
        ok
    }

    fn keep(&mut self, ckpt: Option<u64>) {
        self.keep = ckpt;
    }

    fn gone_below(&mut self, copy: &Copy, gone: u64) {
        for (e, end) in old_gone_ranges(&copy.log, gone) {
            self.gone_ranges.push((e, end));
        }
    }

    fn release_cleanup(&mut self) {
        self.committed = None;
        self.keep = None;
    }

    /// The host's in-RAM state after a crash and restart: the store's summaries reload the
    /// copy's mark and checkpoint; pins (RAM only) are lost; the RAM owned fence reloads from
    /// the copies' durable fences.
    fn recover_store(&mut self, disk: &Copy) {
        self.committed = (!disk.log.is_empty()).then(|| (disk.log.clone(), disk.acked));
        self.keep = (!disk.log.is_empty()).then_some(disk.ckpt).flatten();
        self.pinned = None;
        self.gone_ranges = if disk.gone > 0 {
            old_gone_ranges(&disk.log, disk.gone)
        } else {
            Vec::new()
        };
    }
}

#[derive(Clone, Debug)]
enum Req {
    Promise {
        epoch: u64,
        floor: u64,
        /// The node holds a writer's log of the stream (the host's `Store::ends` look).
        written: bool,
    },
    Own {
        epoch: u64,
        log: Vec<(u64, u64)>,
        batch: Option<Vec<u8>>,
        batch_refused: Option<Refused>,
        gone: u64,
        acked: u64,
        ckpt: Option<u64>,
        floor: u64,
        pin_ok: bool,
        handed: bool,
    },
    Owned,
    /// `handed`: it names the log handed off, the copy's own (true) or another.
    Release {
        handed: Option<bool>,
    },
}

impl Req {
    fn fence_epoch(&self) -> Option<u64> {
        match self {
            // (a writer's stream's promise raises nothing in RAM: the host looks first)
            Req::Promise { written: true, .. } => None,
            Req::Promise { epoch, .. } | Req::Own { epoch, .. } => Some(*epoch),
            Req::Owned | Req::Release { .. } => None,
        }
    }
    fn pin_ok(&self) -> bool {
        match self {
            Req::Own { pin_ok, .. } => *pin_ok,
            _ => false,
        }
    }
    fn batch_refused(&self) -> Option<Refused> {
        match self {
            Req::Own { batch_refused, .. } => *batch_refused,
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    None,
    CancelReceive,
    CrashReceive,
    CancelDecision,
    CrashDecision,
    CancelPersist,
    CrashPersist,
}

impl Fault {
    fn cancel(self) -> bool {
        matches!(
            self,
            Fault::CancelReceive | Fault::CancelDecision | Fault::CancelPersist
        )
    }
    fn crash(self) -> bool {
        matches!(
            self,
            Fault::CrashReceive | Fault::CrashDecision | Fault::CrashPersist
        )
    }
}

fn op() -> impl Strategy<Value = (Req, Fault)> {
    let log = prop_oneof![2 => valid_log(), 1 => raw_log()];
    let refused = prop::option::of(prop_oneof![
        Just(Refused::Malformed),
        (0u64..4).prop_map(Refused::Fenced),
        (0u64..4).prop_map(Refused::Deleted),
    ]);
    let req = prop_oneof![
        (0u64..4, 0u64..4, prop::bool::weighted(0.3)).prop_map(|(epoch, floor, written)| {
            Req::Promise {
                epoch,
                floor,
                written,
            }
        }),
        (
            any::<u64>(),
            log,
            prop::option::of(prop::collection::vec(any::<u8>(), 0..4)),
            refused,
            0u64..8,
            0u64..6,
            prop::option::of(0u64..4),
            0u64..4,
            any::<(bool, bool)>(),
        )
            .prop_map(
                |(epoch, log, batch, batch_refused, gone, acked, ckpt, floor, (pin_ok, handed))| {
                    Req::Own {
                        epoch: epoch % 5,
                        log,
                        batch,
                        batch_refused,
                        gone,
                        acked,
                        ckpt,
                        floor,
                        pin_ok,
                        handed,
                    }
                }
            ),
        Just(Req::Owned),
        any::<Option<bool>>().prop_map(|handed| Req::Release { handed }),
    ];
    let fault = prop_oneof![
        6 => Just(Fault::None),
        1 => Just(Fault::CancelReceive),
        1 => Just(Fault::CrashReceive),
        1 => Just(Fault::CancelDecision),
        1 => Just(Fault::CrashDecision),
        1 => Just(Fault::CancelPersist),
        1 => Just(Fault::CrashPersist),
    ];
    (req, fault)
}

// ---------------------------------------------------------------------------
// Old path
// ---------------------------------------------------------------------------

struct OldHost {
    disk: Copy,
    ram_fence: u64,
    store: Host,
}

impl OldHost {
    fn new() -> OldHost {
        OldHost {
            disk: Copy::default(),
            ram_fence: 0,
            store: Host::default(),
        }
    }

    fn recover(&mut self) {
        self.ram_fence = self.disk.fence;
        self.store.recover_store(&self.disk);
    }

    fn answer(&self, copy: &Copy, held: u64, own: bool, refused: Option<Refused>) -> Answer {
        let acked = self.store.acked_of(copy);
        Answer::Copy {
            fence: copy.fence,
            log: old_reply_log(copy, held, own),
            held,
            acked,
            refused,
            ckpt: copy.ckpt,
            gone: copy.gone,
        }
    }

    fn apply(&mut self, req: Req, fault: Fault) -> Option<Answer> {
        if let Some(e) = req.fence_epoch() {
            self.ram_fence = self.ram_fence.max(e);
        }
        if fault.cancel() || fault.crash() {
            match fault {
                Fault::CancelReceive => return None,
                Fault::CrashReceive => {
                    self.recover();
                    return None;
                }
                _ => {}
            }
        }
        match req {
            Req::Promise {
                epoch,
                floor,
                written,
            } => self.promise(epoch, floor, written, fault),
            Req::Own {
                epoch,
                log,
                batch,
                batch_refused,
                gone,
                acked,
                ckpt,
                floor,
                pin_ok,
                handed,
            } => self.own(
                epoch,
                log,
                batch,
                batch_refused,
                gone,
                acked,
                ckpt,
                floor,
                pin_ok,
                handed,
                fault,
            ),
            Req::Owned => {
                if matches!(
                    fault,
                    Fault::CancelDecision
                        | Fault::CrashDecision
                        | Fault::CancelPersist
                        | Fault::CrashPersist
                ) {
                    if fault.crash() {
                        self.recover();
                    }
                    return None;
                }
                let copy = self.disk.clone();
                let held = self.store.held_of(&copy);
                Some(self.answer(&copy, held, false, None))
            }
            Req::Release { handed } => {
                let kept = handed == Some(false);
                let next = old_forgotten(&self.disk);
                let writes = !kept && next != self.disk;
                if writes {
                    if matches!(fault, Fault::CancelDecision | Fault::CrashDecision) {
                        if fault.crash() {
                            self.recover();
                        }
                        return None;
                    }
                    self.disk = next;
                }
                if matches!(
                    fault,
                    Fault::CancelDecision
                        | Fault::CrashDecision
                        | Fault::CancelPersist
                        | Fault::CrashPersist
                ) {
                    if fault.crash() {
                        self.recover();
                    }
                    return None;
                }
                if kept {
                    return Some(Answer::Kept);
                }
                self.store.release_cleanup();
                Some(Answer::Released)
            }
        }
    }

    fn promise(&mut self, epoch: u64, floor: u64, written: bool, fault: Fault) -> Option<Answer> {
        // (a writer's stream, OwnedWriter `refuse_written`/`by_log`: a node holding a writer's
        // log and no live owner's log refuses, storing nothing)
        // (and of the promise it gave before, asked again: OwnedWriter `asks_twice`)
        let live = self.disk.log.iter().all(|r| r.0 >= floor) && !self.disk.log.is_empty();
        let again = epoch == self.disk.fence && epoch >= floor;
        let decision = match old_promise(&self.disk, epoch, floor) {
            Err(Refused::Fenced(_)) if written && again && !live => Err(Refused::Written),
            Ok((_, handed)) if written && handed.log.is_empty() => Err(Refused::Written),
            d => d,
        };
        let writes = decision.is_ok();
        if writes && matches!(fault, Fault::CancelDecision | Fault::CrashDecision) {
            if fault.crash() {
                self.recover();
            }
            return None;
        }
        let (handed, refused) = match decision {
            Ok((stored, handed)) => {
                self.disk = stored;
                (handed, None)
            }
            Err(r) => (self.disk.clone(), Some(r)),
        };
        if matches!(
            fault,
            Fault::CancelDecision
                | Fault::CrashDecision
                | Fault::CancelPersist
                | Fault::CrashPersist
        ) {
            if fault.crash() {
                self.recover();
            }
            return None;
        }
        let held = self.store.held_of(&handed);
        Some(self.answer(&handed, held, false, refused))
    }

    #[allow(clippy::too_many_arguments)]
    fn own(
        &mut self,
        epoch: u64,
        log: Vec<(u64, u64)>,
        batch: Option<Vec<u8>>,
        batch_refused: Option<Refused>,
        gone: u64,
        acked: u64,
        ckpt: Option<u64>,
        floor: u64,
        pin_ok: bool,
        handed: bool,
        fault: Fault,
    ) -> Option<Answer> {
        let old = self.disk.clone();
        let before_ckpt = Some(old.ckpt);
        let mut accepted = old_accept(&old, epoch, &log, floor, handed);
        // (an older owner's copy, handed: its marks where every run below one is in both logs)
        let (mut gone, mut acked, mut ckpt) = (gone, acked, ckpt);
        if handed && matches!(accepted, Err(Refused::Fenced(_))) {
            let agree = |mark: u64| {
                let runs = |log: &[(u64, u64)]| log.iter().filter(|r| r.1 < mark).count();
                runs(&old.log) == runs(&log)
                    && old
                        .log
                        .iter()
                        .zip(&log)
                        .take(runs(&log))
                        .all(|(a, b)| a == b)
            };
            gone = if agree(gone) { gone } else { 0 };
            acked = if agree(acked) { acked } else { 0 };
            ckpt = ckpt.filter(|k| agree(k + 1));
            if gone > 0 || acked > 0 || ckpt.is_some() {
                accepted = Ok(None);
            }
        }
        let mut staged = old.clone();
        let mut accepted_flag = false;
        let mut changed = false;
        let mut refused = None;
        let mut keep_now: Option<Option<u64>> = None;
        match accepted {
            Err(r) => refused = Some(r),
            Ok(opt) => {
                accepted_flag = true;
                if let Some(next) = opt {
                    staged = next;
                    changed = true;
                }
                // (a copy handed off or pulled: held that far, not gone)
                let ckpt_ok = |k| handed || old_checkpoint_still(k, gone);
                let old_still = staged.ckpt.is_some_and(ckpt_ok);
                let candidate =
                    old_keep_candidate(staged.acked, staged.ckpt, acked, ckpt, old_still);
                let asked = candidate.is_some();
                let told_kept = match candidate {
                    Some(k) if ckpt_ok(k) => self.store.pin(k, pin_ok),
                    _ => false,
                };
                let (marked, na, nc) =
                    old_mark(staged.acked, staged.ckpt, acked, ckpt, old_still, told_kept);
                staged.acked = na;
                staged.ckpt = nc;
                let ckpt_changed = Some(staged.ckpt) != before_ckpt;
                let write_mark = batch.is_none();
                let told_gone = old_told_gone(write_mark, gone);
                let mut went = false;
                if told_gone > 0 {
                    match old_go(&staged, told_gone) {
                        Ok((grew, gone)) => {
                            went = grew;
                            staged.gone = gone;
                        }
                        Err(r) => {
                            refused = Some(r);
                            accepted_flag = false;
                            if old_checkpoint_kept(asked, before_ckpt, old.ckpt) {
                                keep_now = Some(old.ckpt);
                            }
                        }
                    }
                }
                if refused.is_none() {
                    let writes = old_accept_writes(marked, write_mark, changed, ckpt_changed, went);
                    if writes {
                        // write path: execute keep after the durable write below
                        let keep = old_checkpoint_kept(asked, before_ckpt, staged.ckpt)
                            .then_some(staged.ckpt);
                        if matches!(fault, Fault::CancelDecision | Fault::CrashDecision) {
                            if fault.crash() {
                                self.recover();
                            }
                            return None;
                        }
                        self.disk = staged.clone();
                        if let Some(k) = keep {
                            self.store.keep(k);
                        }
                        if matches!(fault, Fault::CancelPersist | Fault::CrashPersist) {
                            if fault.crash() {
                                self.recover();
                            }
                            return None;
                        }
                        return Some(self.own_reply(staged, batch, batch_refused, told_gone));
                    } else {
                        if old_checkpoint_kept(asked, before_ckpt, staged.ckpt) {
                            keep_now = Some(staged.ckpt);
                        }
                    }
                }
            }
        }
        if let Some(k) = keep_now {
            self.store.keep(k);
        }
        if matches!(
            fault,
            Fault::CancelDecision
                | Fault::CrashDecision
                | Fault::CancelPersist
                | Fault::CrashPersist
        ) {
            if fault.crash() {
                self.recover();
            }
            return None;
        }
        if !accepted_flag {
            let copy = self.disk.clone();
            let held = self.store.held_of(&copy);
            return Some(self.answer(&copy, held, true, refused));
        }
        let told_gone = old_told_gone(batch.is_none(), gone);
        Some(self.own_reply(staged, batch, batch_refused, told_gone))
    }

    fn own_answer(&self, copy: Copy, refused: Option<Refused>) -> Answer {
        let held = self.store.held_of(&copy);
        self.answer(&copy, held, true, refused)
    }

    fn own_reply(
        &mut self,
        staged: Copy,
        batch: Option<Vec<u8>>,
        batch_refused: Option<Refused>,
        told_gone: u64,
    ) -> Answer {
        self.store.mark(&staged.log, staged.acked);
        let mut reply_copy = staged.clone();
        let mut refused = None;
        if let Some(_batch) = batch {
            if let Some(r) = batch_refused {
                refused = Some(r);
                reply_copy = self.disk.clone();
            }
        } else if told_gone > 0 {
            self.store.gone_below(&staged, told_gone);
        }
        self.own_answer(reply_copy, refused)
    }
}

// ---------------------------------------------------------------------------
// New path: the engine driven by the host adapter's action sequence
// ---------------------------------------------------------------------------

struct NewHost {
    disk: Copy,
    ram_fence: u64,
    store: Host,
    incarnation: u64,
    next_seq: u64,
    /// A stale completion from an old incarnation, offered to the next engine.
    ghost: Option<Id>,
}

impl NewHost {
    fn new() -> NewHost {
        NewHost {
            disk: Copy::default(),
            ram_fence: 0,
            store: Host::default(),
            incarnation: 1,
            next_seq: 0,
            ghost: None,
        }
    }

    fn recover(&mut self, ghost: Option<Id>) {
        if ghost.is_some() {
            self.ghost = ghost;
        }
        self.incarnation = self.incarnation.wrapping_add(1);
        self.next_seq = 0;
        self.ram_fence = self.disk.fence;
        self.store.recover_store(&self.disk);
    }

    fn apply(&mut self, req: Req, fault: Fault) -> Option<Answer> {
        if let Some(e) = req.fence_epoch() {
            self.ram_fence = self.ram_fence.max(e);
        }
        match fault {
            Fault::CancelReceive => return None,
            Fault::CrashReceive => {
                self.recover(None);
                return None;
            }
            _ => {}
        }
        let id = Id::new(self.incarnation, self.next_seq);
        self.next_seq = self.next_seq.wrapping_add(1);
        let mut engine = Replica::new(self.incarnation, self.disk.clone());
        let pin_ok = req.pin_ok();
        let batch_refused = req.batch_refused();
        let event = match &req {
            Req::Promise { epoch, written, .. } => Event::Promise {
                id,
                epoch: *epoch,
                written: *written,
            },
            Req::Own {
                epoch,
                log,
                batch,
                gone,
                acked,
                ckpt,
                handed,
                ..
            } => Event::Own {
                id,
                epoch: *epoch,
                log: log.clone(),
                batch: batch.clone(),
                gone: *gone,
                acked: *acked,
                ckpt: *ckpt,
                handed: *handed,
            },
            Req::Owned => Event::Owned { id, whole: false },
            Req::Release { handed } => {
                let log = handed.map(|its| {
                    let other = (!its).then_some((9, 9));
                    self.disk.log.iter().copied().chain(other).collect()
                });
                Event::Release { id, log }
            }
        };
        let floor = match &req {
            Req::Promise { floor, .. } | Req::Own { floor, .. } => *floor,
            _ => 0,
        };
        let mut queue: std::collections::VecDeque<Action> = engine.step(event).into();
        // A stale completion of an earlier incarnation arrives while this request waits: it
        // must release no reply and leave the new request's state alone.
        if let Some(old) = self.ghost.take() {
            let stale = engine.step(Event::Persisted { id: old });
            assert!(stale.is_empty(), "a stale completion released actions");
        }
        let mut wrote = false;
        loop {
            let Some(action) = queue.pop_front() else {
                panic!("the replica answered nothing");
            };
            match action {
                Action::Observe(Observe::Floor { id }) => {
                    let next = engine.step(Event::Floor { id, floor });
                    for a in next.into_iter().rev() {
                        queue.push_front(a);
                    }
                }
                Action::Observe(Observe::Pin { id, k, log: _ }) => {
                    let kept = self.store.pin(k, pin_ok);
                    let next = engine.step(Event::Pin { id, kept });
                    for a in next.into_iter().rev() {
                        queue.push_front(a);
                    }
                }
                Action::Keep(ckpt) => self.store.keep(ckpt),
                Action::Persist { id, record } => {
                    if matches!(fault, Fault::CancelDecision | Fault::CrashDecision) {
                        if fault.crash() {
                            self.recover(Some(id));
                        }
                        return None;
                    }
                    self.disk = record;
                    wrote = true;
                    let next = engine.step(Event::Persisted { id });
                    for a in next.into_iter().rev() {
                        queue.push_front(a);
                    }
                }
                action @ (Action::Acked { .. }
                | Action::GoneBelow { .. }
                | Action::StoreBatch { .. }
                | Action::Observe(Observe::Held { .. })
                | Action::Reply { .. }) => {
                    let stop = match fault {
                        Fault::CancelDecision | Fault::CrashDecision => !wrote,
                        Fault::CancelPersist | Fault::CrashPersist => true,
                        _ => false,
                    };
                    if stop {
                        if fault.crash() {
                            self.recover(None);
                        }
                        return None;
                    }
                    match action {
                        Action::Acked { id } => {
                            let copy = engine.awaiting_copy(id).expect("a staged copy");
                            self.store.mark(&copy.log, copy.acked)
                        }
                        Action::GoneBelow { id, gone } => {
                            let copy = engine.awaiting_copy(id).expect("a staged copy");
                            self.store.gone_below(copy, gone)
                        }
                        Action::StoreBatch { id, copy, .. } => {
                            // (the old path's `acked` before its batch store; the engine's
                            // host updates it from the same copy the store will use)
                            self.store.mark(&copy.log, copy.acked);
                            let next = engine.step(Event::Stored {
                                id,
                                refused: batch_refused,
                                copy,
                            });
                            for a in next.into_iter().rev() {
                                queue.push_front(a);
                            }
                        }
                        Action::Observe(Observe::Held { id }) => {
                            let (held, acked) = {
                                let copy = engine.awaiting_copy(id).expect("a held copy");
                                (self.store.held_of(copy), self.store.acked_of(copy))
                            };
                            let next = engine.step(Event::Held { id, held, acked });
                            for a in next.into_iter().rev() {
                                queue.push_front(a);
                            }
                        }
                        Action::Reply { answer, .. } => {
                            if let Answer::Released = answer {
                                self.store.release_cleanup();
                            }
                            return Some(answer);
                        }
                        _ => unreachable!(),
                    }
                }
                Action::FenceNode => panic!("a healthy store fenced the node"),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
/// Why: the engine takes its pending request out and puts it back on every step, and most
/// owner requests (the no-write `Own`) cost only these steps: a request held by value moved
/// several hundred bytes six times a request (memcpy was 1,350 instructions of its 20,000,
/// 24% over the code before the engine). A pointer in the engine keeps it a pointer.
fn the_engine_moves_a_pointer_not_its_request_at_each_step() {
    let mut r = Replica::new(1, Copy::default());
    let id = Id::new(1, 0);
    r.step(Event::Owned { id, whole: false });
    // (the field the engine holds is one pointer wide)
    assert_eq!(
        std::mem::size_of_val(&r.pending),
        std::mem::size_of::<usize>()
    );
}

#[test]
/// Why: stale/mismatched observations and the `Copy`/`Released` answer shape are part of the
/// adapter boundary; a dead engine answers nothing, and every defensive branch is reached.
fn awaiting_phase_and_answer_shapes_are_covered() {
    // awaiting_copy only for a held observation of the pending request
    let copy = Copy {
        fence: 1,
        log: vec![(1, 0)],
        ..Default::default()
    };
    let id = Id::new(3, 0);
    let mut r = Replica::new(3, copy.clone());
    assert!(
        !r.step(Event::Promise {
            id,
            epoch: 2,
            written: false
        })
        .is_empty()
    );
    assert!(r.awaiting_copy(id).is_none(), "not a held observation yet");
    assert!(r.awaiting_copy(Id::new(3, 1)).is_none(), "not this request");
    // a promise while one is pending is ignored by receive
    assert!(
        r.step(Event::Promise {
            id: Id::new(3, 1),
            epoch: 3,
            written: false
        })
        .is_empty()
    );
    // a floor observation on a non-Promise/Own pending kind is a no-op branch
    let id2 = Id::new(3, 2);
    let mut r2 = Replica::new(3, copy.clone());
    r2.pending = Some(Pending::new(id2, Kind::Owned));
    assert!(r2.step(Event::Floor { id: id2, floor: 0 }).is_empty());
    // Answer shapes
    assert!(Answer::Released.copy_fields().is_none());
    assert!(Answer::Kept.copy_fields().is_none());
    assert!(
        Answer::Copy {
            fence: 1,
            log: vec![(1, 0)],
            held: 1,
            acked: 1,
            refused: None,
            ckpt: None,
            gone: 0,
        }
        .copy_fields()
        .is_some()
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]
    /// Why: moving replica decisions into a returning-actions engine must not change any
    /// reply, stored `Copy`, RAM fence or store side effect, at any crash or cancellation
    /// boundary (after receive, after the decision, after `db.durable`, and after a reply).
    #[test]
    fn the_engine_matches_the_old_path_over_crashes_and_cancellations(
        ops in prop::collection::vec(op(), 1..14),
    ) {
        let (mut old, mut new) = (OldHost::new(), NewHost::new());
        for (i, (req, fault)) in ops.into_iter().enumerate() {
            let old_reply = old.apply(req.clone(), fault);
            let new_reply = new.apply(req, fault);
            prop_assert_eq!(&old_reply, &new_reply, "step {}: replies", i);
            prop_assert_eq!(&old.disk, &new.disk, "step {}: stored Copy", i);
            prop_assert_eq!(old.ram_fence, new.ram_fence, "step {}: RAM fence", i);
            prop_assert_eq!(&old.store, &new.store, "step {}: store effects", i);
        }
    }
}

#[test]
/// Why: the engine calls only `owned::decide` but a host can still feed it a completion or
/// observation with a stale id, another incarnation, or out of phase; each must be ignored.
/// A failure fences the node and no further event answers. `Replica::restart` preserves the
/// request across a changed durable copy.
fn stale_events_fence_and_restart_cover_every_shape() {
    let copy = Copy {
        fence: 1,
        log: vec![(1, 0)],
        acked: 1,
        ckpt: None,
        gone: 0,
    };
    let id = Id::new(2, 7);
    let other = Id::new(2, 8);
    let old = Id::new(1, 7);

    // Every request shape can be restarted from a pending engine.
    for event in [
        Event::Promise {
            id,
            epoch: 2,
            written: false,
        },
        Event::Own {
            id,
            epoch: 1,
            log: vec![(1, 0)],
            batch: Some(vec![1]),
            gone: 0,
            acked: 1,
            ckpt: None,
            handed: false,
        },
        Event::Owned { id, whole: false },
        Event::Release { id, log: None },
    ] {
        let mut r = Replica::new(2, copy.clone());
        assert!(!r.step(event).is_empty());
        assert!(r.restart(copy.clone()).is_some());
        assert!(r.copy == copy);
        assert!(r.restart(copy.clone()).is_none());
    }

    // Mismatched/stale observations and completions, and a second request while one is
    // pending, change nothing and emit no action.
    let mut r = Replica::new(2, copy.clone());
    assert!(
        !r.step(Event::Promise {
            id,
            epoch: 2,
            written: false
        })
        .is_empty()
    );
    assert!(
        r.step(Event::Own {
            id: other,
            epoch: 2,
            log: vec![(2, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        })
        .is_empty()
    );
    assert!(
        r.step(Event::Owned {
            id: other,
            whole: false
        })
        .is_empty()
    );
    assert!(
        r.step(Event::Release {
            id: other,
            log: None
        })
        .is_empty()
    );
    assert!(
        r.step(Event::Floor {
            id: other,
            floor: 0
        })
        .is_empty()
    );
    assert!(r.step(Event::Floor { id: old, floor: 0 }).is_empty());
    assert!(
        r.step(Event::Pin {
            id: other,
            kept: true
        })
        .is_empty()
    );
    assert!(
        r.step(Event::Held {
            id: other,
            held: 0,
            acked: 0
        })
        .is_empty()
    );
    assert!(
        r.step(Event::Stored {
            id: other,
            refused: None,
            copy: Copy::default()
        })
        .is_empty()
    );
    assert!(r.step(Event::Persisted { id: other }).is_empty());
    assert!(r.step(Event::Persisted { id: old }).is_empty());
    assert!(r.step(Event::PersistFailed { id: old }).is_empty());
    assert!(r.step(Event::PersistFailed { id: other }).is_empty());
    // current floor -> Persist action
    assert!(
        r.step(Event::Floor { id, floor: 0 })
            .iter()
            .any(|a| matches!(a, Action::Persist { .. }))
    );
    let persisted = r.step(Event::Persisted { id });
    assert!(
        persisted
            .iter()
            .any(|a| matches!(a, Action::Observe(Observe::Held { .. })))
    );
    let held = persisted
        .into_iter()
        .find_map(|a| match a {
            Action::Observe(Observe::Held { id }) => Some(id),
            _ => None,
        })
        .unwrap();
    assert!(
        !r.step(Event::Held {
            id: held,
            held: 0,
            acked: 0
        })
        .is_empty()
    );

    // A failed persistence fences the node and ignores every later event.
    let mut r = Replica::new(2, Copy::default());
    let id = Id::new(2, 1);
    assert!(
        !r.step(Event::Promise {
            id,
            epoch: 1,
            written: false
        })
        .is_empty()
    );
    assert!(matches!(
        r.step(Event::Floor { id, floor: 0 }).as_slice(),
        [Action::Persist { .. }]
    ));
    assert!(
        r.step(Event::PersistFailed { id: old }).is_empty(),
        "stale failure"
    );
    assert!(
        r.step(Event::PersistFailed { id: Id::new(2, 99) })
            .is_empty(),
        "another request's failure"
    );
    let failed = r.step(Event::PersistFailed { id });
    assert!(matches!(failed.as_slice(), [Action::FenceNode]));
    assert!(
        r.step(Event::Promise {
            id: Id::new(2, 2),
            epoch: 2,
            written: false
        })
        .is_empty()
    );
    assert!(r.step(Event::Persisted { id }).is_empty());
}

#[test]
/// Why: a malformed gone point refuses the write and answers from the old copy, but the mark
/// already asked retention about a checkpoint; the old path ran `kept` on that error, so the
/// engine emits `Keep` on the refusal before its held look.
fn a_go_refusal_still_keeps_the_checkpoint_it_asked_about() {
    let copy = Copy {
        fence: 1,
        log: vec![(1, 0)],
        acked: 0,
        ckpt: None,
        gone: 0,
    };
    let id = Id::new(1, 0);
    let mut r = Replica::new(1, copy);
    assert!(
        !r.step(Event::Own {
            id,
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 99,
            acked: 1,
            ckpt: Some(0),
            handed: false,
        })
        .is_empty()
    );
    let next = r.step(Event::Floor { id, floor: 0 });
    assert!(
        next.iter().any(|a| matches!(a, Action::Keep(None))),
        "{next:?}"
    );
    assert!(
        next.iter()
            .any(|a| matches!(a, Action::Observe(Observe::Held { .. })))
    );
}

#[test]
/// Why: `Persisted` and `PersistFailed` only match a request waiting on its persistence, by
/// the full correlation id; a completion in another phase or after the reply changes
/// nothing, and a stale failure after a reply does not fence the engine.
fn completions_only_match_a_waiting_persist() {
    let id = Id::new(1, 0);
    let empty = Copy::default();
    // WaitFloor
    let mut r = Replica::new(1, empty.clone());
    assert!(
        !r.step(Event::Promise {
            id,
            epoch: 1,
            written: false
        })
        .is_empty()
    );
    assert!(r.step(Event::Persisted { id }).is_empty());
    assert!(r.step(Event::PersistFailed { id }).is_empty());
    assert_eq!(r.copy, empty);
    // WaitPin (an own whose told checkpoint is a candidate)
    let copy = Copy {
        fence: 1,
        log: vec![(1, 0)],
        ..Default::default()
    };
    let mut r = Replica::new(1, copy.clone());
    assert!(
        !r.step(Event::Own {
            id: Id::new(1, 1),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 2,
            ckpt: Some(1),
            handed: false,
        })
        .is_empty()
    );
    let pin_id = Id::new(1, 1);
    let actions = r.step(Event::Floor {
        id: pin_id,
        floor: 0,
    });
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::Observe(Observe::Pin { .. })))
    );
    assert!(r.step(Event::Persisted { id: pin_id }).is_empty());
    assert!(r.step(Event::PersistFailed { id: pin_id }).is_empty());
    // WaitStored
    let mut r = Replica::new(1, copy.clone());
    let stored_id = Id::new(1, 2);
    assert!(
        !r.step(Event::Own {
            id: stored_id,
            epoch: 1,
            log: vec![(1, 0)],
            batch: Some(vec![1, 2]),
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        })
        .is_empty()
    );
    let actions = r.step(Event::Floor {
        id: stored_id,
        floor: 0,
    });
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::StoreBatch { .. }))
    );
    assert!(r.step(Event::Persisted { id: stored_id }).is_empty());
    assert!(r.step(Event::PersistFailed { id: stored_id }).is_empty());
    // WaitHeld (and a duplicate Persisted after its reply)
    let mut r = Replica::new(1, empty.clone());
    let held_id = Id::new(1, 3);
    assert!(
        !r.step(Event::Owned {
            id: held_id,
            whole: false
        })
        .is_empty()
    );
    assert!(r.step(Event::Persisted { id: held_id }).is_empty());
    assert!(
        !r.step(Event::Held {
            id: held_id,
            held: 0,
            acked: 0
        })
        .is_empty()
    );
    // after Reply, a stale failure of another id is ignored and the engine still answers
    assert!(
        r.step(Event::PersistFailed { id: Id::new(1, 99) })
            .is_empty()
    );
    assert!(
        !r.step(Event::Owned {
            id: Id::new(1, 4),
            whole: false
        })
        .is_empty()
    );
    // duplicate Persisted after a Promise reply
    let mut r = Replica::new(1, empty);
    let p = Id::new(1, 5);
    assert!(
        !r.step(Event::Promise {
            id: p,
            epoch: 1,
            written: false
        })
        .is_empty()
    );
    assert!(!r.step(Event::Floor { id: p, floor: 0 }).is_empty());
    assert!(!r.step(Event::Persisted { id: p }).is_empty());
    assert!(
        !r.step(Event::Held {
            id: p,
            held: 0,
            acked: 0
        })
        .is_empty()
    );
    assert!(r.step(Event::Persisted { id: p }).is_empty());
    assert!(
        !r.step(Event::Owned {
            id: Id::new(1, 6),
            whole: false
        })
        .is_empty()
    );
}

#[test]
/// Why: an accepted `Own` with no gone point emits no `GoneBelow`; the action for a zero gone
/// point would append nothing but still makes the host clear its held cache and is not part
/// of the no-write path (`told_gone > 0`).
fn a_zero_gone_point_emits_no_gone_below() {
    let copy = Copy {
        fence: 1,
        log: vec![(1, 0)],
        acked: 0,
        ckpt: None,
        gone: 0,
    };
    let id = Id::new(1, 0);
    let mut r = Replica::new(1, copy);
    assert!(
        !r.step(Event::Own {
            id,
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        })
        .is_empty()
    );
    let actions = r.step(Event::Floor { id, floor: 0 });
    assert!(
        !actions
            .iter()
            .any(|a| matches!(a, Action::GoneBelow { .. })),
        "{actions:?}"
    );
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::Observe(Observe::Held { .. })))
    );
}

#[test]
/// Why: a promise on a deleted-back log stores a record that keeps its old runs (fence
/// raised alone) but hands, and replies with, the live blank copy. Both the held observation
/// and the reply must read the handed copy, never the stored record's old log.
fn a_promise_after_a_delete_hands_and_replies_the_live_blank_copy() {
    let copy = Copy {
        fence: 1,
        log: vec![(1, 0)],
        acked: 1,
        ckpt: None,
        gone: 0,
    };
    let id = Id::new(1, 0);
    let mut r = Replica::new(1, copy.clone());
    assert!(
        !r.step(Event::Promise {
            id,
            epoch: 2,
            written: false
        })
        .is_empty()
    );
    let persist = r.step(Event::Floor { id, floor: 2 });
    match persist.as_slice() {
        [Action::Persist { record, .. }] => {
            assert_eq!(record.fence, 2);
            assert_eq!(record.log, vec![(1, 0)]);
        }
        other => panic!("expected a persist, got {other:?}"),
    }
    let actions = r.step(Event::Persisted { id });
    assert!(matches!(
        actions.as_slice(),
        [Action::Observe(Observe::Held { .. })]
    ));
    let live = r.awaiting_copy(id).expect("the promise is waiting on held");
    assert_eq!(live.fence, 2);
    assert!(live.log.is_empty());
    assert_eq!(live.acked, 0);
    let reply = r.step(Event::Held {
        id,
        held: 0,
        acked: 0,
    });
    match reply.as_slice() {
        [
            Action::Reply {
                answer:
                    Answer::Copy {
                        fence,
                        log,
                        held,
                        acked,
                        refused: None,
                        ckpt: None,
                        gone: 0,
                    },
                ..
            },
        ] => {
            assert_eq!((*fence, *held, *acked), (2, 0, 0));
            assert!(log.is_empty());
        }
        other => panic!("expected a blank copy reply, got {other:?}"),
    }
}

#[test]
/// Why: the no-write `Own` is most of an owner's requests, and its `Acked`/`GoneBelow` actions
/// each carried a clone of the staged log or copy the host read once. They name the request
/// and the host reads the staged copy it already holds (`Replica::awaiting_copy`): the mark
/// is what the copy says, and the gone point's copy is the staged one.
fn acked_and_gone_actions_name_the_staged_copy_by_id() {
    // no write: the same log, the mark already told
    let id = Id::new(1, 0);
    let copy = Copy {
        fence: 2,
        log: vec![(2, 0)],
        acked: 3,
        ckpt: None,
        gone: 0,
    };
    let mut r = Replica::new(1, copy.clone());
    r.step(Event::Own {
        id,
        epoch: 2,
        log: vec![(2, 0)],
        batch: None,
        gone: 0,
        acked: 3,
        ckpt: None,
        handed: false,
    });
    let actions = r.step(Event::Floor { id, floor: 0 });
    assert!(
        matches!(actions[0], Action::Acked { id: a } if a == id),
        "{actions:?}"
    );
    let staged = r.awaiting_copy(id).expect("the staged copy");
    assert_eq!((staged.log.clone(), staged.acked), (vec![(2, 0)], 3));
    // a gone point grows the copy: stored first, then named with the same request
    let id = Id::new(1, 1);
    let copy = Copy {
        fence: 2,
        log: vec![(1, 0), (2, 5)],
        acked: 6,
        ckpt: None,
        gone: 0,
    };
    let mut r = Replica::new(1, copy);
    r.step(Event::Own {
        id,
        epoch: 2,
        log: vec![(1, 0), (2, 5)],
        batch: None,
        gone: 4,
        acked: 6,
        ckpt: None,
        handed: false,
    });
    let actions = r.step(Event::Floor { id, floor: 0 });
    assert!(
        matches!(actions[..], [Action::Persist { .. }]),
        "{actions:?}"
    );
    let actions = r.step(Event::Persisted { id });
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::GoneBelow { id: g, gone: 4 } if *g == id)),
        "{actions:?}"
    );
    assert_eq!(r.awaiting_copy(id).expect("staged").gone, 4);
}
