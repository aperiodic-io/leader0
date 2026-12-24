//! Pure ballot and prefix decisions for owned streams (`spec/OWNED.md` §8).
//!
//! The replica decisions are the actions of an owned copy (`Promise`, `Adopt`, `Trim`, `CatchUp`
//! and `Release`); an owner's, those of one owner's log and its claim, which a node alone
//! (`owner::Local`, crates/models/src/owned_local.rs) and a cluster's owner (`Ext::owner`) both take.
//! The functions read only their arguments (and supplied observation callbacks): no I/O, no async,
//! no locks, no clock and no tasks. Callers keep persistence, transport, scheduling and retention.

use crate::owned::Copy as Replica;
use crate::owner::Copy as Snapshot;
use anyhow::{Result, ensure};
use leader0_wire::proto::{LogId, OWNER, Refused};

/// A node's mark when it takes log `new` in place of `old`, whose mark was `old_mark`, from an
/// owner that says `acked` of `new` is acknowledged (model rule `reads_committed`): the old
/// mark carries over where `new` holds what it covered (the same runs below it), as every
/// later owner holds an acknowledged entry at its number. So a takeover that is not yet held
/// by a majority, or never is, hides nothing acknowledged; a new stream of the name after a
/// delete (other runs) carries nothing.
pub(crate) fn carry(old: &[(u64, u64)], old_mark: u64, new: &[(u64, u64)], acked: u64) -> u64 {
    let below = |log: &[(u64, u64)]| -> Vec<(u64, u64)> {
        log.iter().copied().filter(|r| r.1 < old_mark).collect()
    };
    match old == new || below(old) == below(new) {
        true => old_mark.max(acked),
        false => acked,
    }
}

/// The epoch a copy ranks by when it is handed over: the epoch of the owner whose log it took,
/// not that of its last entry's writer (model rule `stamp_epoch`).
pub(crate) fn rank(log: &[(u64, u64)]) -> u64 {
    log.last().map_or(0, |r| r.0)
}

/// The runs a promise or a read of the copy hands over: those that start at or below `held`
/// (model rule `rank_held`).
pub fn runs_held(log: &[(u64, u64)], held: u64) -> Vec<(u64, u64)> {
    log.iter().copied().filter(|r| r.1 <= held).collect()
}

/// The epoch of the owner log that holds sequence number `seq` on this copy's log.
pub(crate) fn epoch_at(log: &[(u64, u64)], seq: u64) -> Option<u64> {
    log.iter().rev().find(|r| r.1 <= seq).map(|r| r.0)
}

/// How far this copy holds its log without a gap, known to hold it to `from` (0, or what an
/// earlier call gave for the same log): `next(epoch, seq)` is the end of the batch of that
/// owner log that starts at `seq`, if the node holds one.
pub(crate) fn held(
    log: &[(u64, u64)],
    from: u64,
    mut next: impl FnMut(u64, u64) -> Option<u64>,
) -> u64 {
    let mut seq = from;
    for (i, &(epoch, _)) in log.iter().enumerate() {
        let end = log.get(i + 1).map_or(u64::MAX, |r| r.1);
        while seq < end {
            match next(epoch, seq) {
                Some(e) if e > seq && e <= end => seq = e,
                _ => return seq,
            }
        }
    }
    seq
}

/// How far from 0 this copy's log is held or went with retention (F1-2): `trimmed(epoch)` is
/// where that owner log here stops being so. What retention took is held.
pub(crate) fn trimmed_to(log: &[(u64, u64)], trimmed: impl Fn(u64) -> u64) -> u64 {
    let mut seq = 0;
    for (i, &(epoch, _)) in log.iter().enumerate() {
        let end = log.get(i + 1).map_or(u64::MAX, |r| r.1);
        let t = trimmed(epoch);
        if t < end {
            return seq.max(t);
        }
        seq = end;
    }
    seq
}

/// How far a reader may read owner log `epoch` of this copy: to the end of its run, and no
/// further than `committed`, what the owner of the log told this node was acknowledged (model
/// rule `reads_committed`). 0: a log not on the runs.
pub(crate) fn visible_end(log: &[(u64, u64)], epoch: u64, committed: u64) -> u64 {
    let Some(i) = log.iter().position(|r| r.0 == epoch) else {
        return 0;
    };
    log.get(i + 1).map_or(u64::MAX, |r| r.1).min(committed)
}

/// Whether runs are a log: the first at sequence 0, of an owner (epoch 1 or more), and the
/// epochs and the first sequence numbers rising from run to run.
pub(crate) fn is_log(log: &[(u64, u64)]) -> bool {
    let rising = log.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 < w[1].1);
    log.first().is_some_and(|r| r.0 > 0 && r.1 == 0) && rising
}

/// Whether the copy's log names a deleted owner log (model rule `delete_refuses`).
pub(crate) fn names_deleted(log: &[(u64, u64)], floor: u64) -> bool {
    log.iter().any(|r| r.0 < floor)
}

/// The copy as it is handed over by a promise: nothing of it if it names a deleted log.
pub(crate) fn live(copy: &Replica, floor: u64) -> Replica {
    match names_deleted(&copy.log, floor) {
        true => Replica {
            fence: copy.fence,
            log: Vec::new(),
            acked: 0,
            ckpt: None,
            gone: 0,
        },
        false => copy.clone(),
    }
}

/// A promise of `epoch`: the delete floor and fence comparisons, and the copy handed over
/// (model `Promise`/`Record`/`Look`, rules `delete_refuses` and `fence`). Returns the raised
/// fence and live copy.
pub(crate) fn promise(copy: &Replica, epoch: u64, floor: u64) -> Result<Replica, Refused> {
    if epoch < floor {
        return Err(Refused::Deleted(floor));
    }
    if epoch <= copy.fence {
        return Err(Refused::Fenced(copy.fence));
    }
    let mut next = live(copy, floor);
    next.fence = epoch;
    Ok(next)
}

/// Whether a promise asked again (`epoch` the copy's fence, which this very claim raised) is of a
/// stream the node holds a writer's log of by now, and no owner's: refused as a writer's, where
/// the fence alone would say the promise stands (OwnedWriter rule `asks_twice`: a repair brought
/// the batch since, `Repaired`, which no fence refuses).
pub(crate) fn written_since(copy: &Replica, epoch: u64, floor: u64, written: bool) -> bool {
    written && epoch == copy.fence && epoch >= floor && live(copy, floor).log.is_empty()
}

/// A promise's handed copy, unless the node holds a writer's log of the stream (`written`)
/// and no owner's log: a writer's stream, refused (OwnedWriter rules `refuse_written`,
/// `by_log`: by the absence of an owner's log, not by the fence, which a refused promise
/// leaves where it was).
pub(crate) fn written(handed: Replica, written: bool) -> Result<Replica, Refused> {
    match written && handed.log.is_empty() {
        true => Err(Refused::Written),
        false => Ok(handed),
    }
}

/// The new marks an accepted log takes in place of the old copy's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Accepted {
    pub log: Vec<(u64, u64)>,
    pub acked: u64,
    pub ckpt: Option<u64>,
    pub gone: u64,
    pub fence: u64,
}

/// An owner of `epoch` offering its log (model `Adopt`): malformed, delete and fence checks;
/// `None` when the copy already holds the log; else the truncated copy with its carried marks
/// and checkpoint (rules `delete_refuses`, `fence`, `truncate_losers`, `reads_committed`,
/// `ckpt_held`, `gone_durable`). `handed`: no owner's write but a copy handed off or pulled as
/// a node settles; one of the copy's own log (for how far it is held) or a newer one is taken
/// under a newer fence, which stays (OwnedSettle rules `under_fence`, `newest_wins`).
pub(crate) fn accept(
    copy: &Replica,
    epoch: u64,
    log: &[(u64, u64)],
    floor: u64,
    handed: bool,
) -> Result<Option<Accepted>, Refused> {
    if !is_log(log) || log.last().is_none_or(|r| r.0 != epoch) {
        return Err(Refused::Malformed);
    }
    if names_deleted(log, floor) {
        return Err(Refused::Deleted(floor));
    }
    let newest = epoch > rank(&copy.log) || copy.log == log;
    if epoch < copy.fence && !(handed && newest) {
        return Err(Refused::Fenced(copy.fence));
    }
    if copy.log == log {
        return Ok(None);
    }
    let mark = carry(&copy.log, copy.ckpt.map_or(0, |k| k + 1), log, 0);
    let ckpt = mark.checked_sub(1);
    let gone = carry(&copy.log, copy.gone, log, 0);
    let acked = carry(&copy.log, copy.acked, log, 0).max(mark);
    Ok(Some(Accepted {
        log: log.to_vec(),
        acked,
        ckpt,
        gone,
        fence: epoch.max(copy.fence),
    }))
}

/// What a copy handed off or pulled, `told` its gone point, mark and checkpoint, says of this one,
/// whose log is a newer owner's: the marks below which the two logs agree (`carry`). That owner may
/// have died before it brought this node what its log goes on from (OwnedSettle rule `older_marks`:
/// crates/models/src/owned_settle.rs, `MC_owned_settle_dies_older_refused`). None: nothing.
pub(crate) fn older_marks(
    copy: &Replica,
    log: &[(u64, u64)],
    told: (u64, u64, Option<u64>),
) -> Option<(u64, u64, Option<u64>)> {
    let of = |mark| carry(log, mark, &copy.log, 0);
    let (gone, acked) = (of(told.0), of(told.1));
    let ckpt = of(told.2.map_or(0, |k| k + 1)).checked_sub(1);
    ((gone, acked) != (0, 0) || ckpt.is_some()).then_some((gone, acked, ckpt))
}

/// A catch-up's gone point for this copy (model `skip_trimmed`, `gone_durable`): refused past
/// what the owner inherited at its takeover (below its own run) or knows acknowledged, or at
/// `u64::MAX`; else whether it grew and the new gone point.
pub(crate) fn go(copy: &Replica, gone: u64) -> Result<(bool, u64), Refused> {
    let bound = copy.log.last().map_or(0, |r| r.1).max(copy.acked);
    if gone == u64::MAX || gone > bound {
        return Err(Refused::Malformed);
    }
    let grew = gone > copy.gone;
    Ok((grew, copy.gone.max(gone)))
}

/// How far a request's `gone` says retention took the log, for the checkpoints: an owner's word
/// all of it; a copy handed off or pulled says only how far it is held, which takes no checkpoint
/// from a node that has the batch (OwnedSettle rule `keeps_ckpt`: crates/models/src/owned_settle.rs,
/// `MC_owned_settle_ckpt_dropped`).
pub(crate) fn gone_of(handed: bool, gone: u64) -> u64 {
    match handed {
        true => 0,
        false => gone,
    }
}

/// Whether a checkpoint `k` is held past the gone point (model rule `ckpt_held`).
pub(crate) fn checkpoint_still(k: u64, gone: u64) -> bool {
    k >= gone
}

/// The told checkpoint `keeps` must be asked about: below the new mark and not already the
/// copy's (model rules `ckpt_acked`, `ckpt_held`; asks pin retention once, not every request).
pub(crate) fn keep_candidate(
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

/// The mark and checkpoint merge of `Copy::mark` (model rules `ckpt_acked`, `ckpt_held`,
/// `reads_committed`): the mark grows, an old checkpoint stays while held, a told one is
/// taken only below the mark and when kept. Returns (grew, acked, ckpt).
pub(crate) fn mark(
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

/// The copy left when a stream is given up: its fence alone (model rule `release_forgets`).
pub(crate) fn forgotten(copy: &Replica) -> Replica {
    Replica {
        fence: copy.fence,
        log: Vec::new(),
        acked: 0,
        ckpt: None,
        gone: 0,
    }
}

/// Whether an accept/mark/go request is stored: the log changed, the mark grew on a request
/// that writes it, the checkpoint changed, or the gone point grew.
pub(crate) fn accept_writes(
    marked: bool,
    write_mark: bool,
    changed: bool,
    ckpt_changed: bool,
    went: bool,
) -> bool {
    (marked && write_mark) || changed || ckpt_changed || went
}

/// Whether the retention pin is told about the copy's checkpoint after a write: it was asked,
/// or the checkpoint changed.
pub(crate) fn checkpoint_kept(
    asked: bool,
    before: Option<Option<u64>>,
    after: Option<u64>,
) -> bool {
    asked || before.is_some_and(|b| b != after)
}

/// The log a node replies with: the whole copy for an owner's own request, the runs held for
/// a look (model rules `rank_held` and the ranking of copies).
pub(crate) fn reply_log(copy: Replica, held: u64, own: bool) -> Vec<(u64, u64)> {
    match own {
        true => copy.log,
        false => runs_held(&copy.log, held),
    }
}

/// The newer mark from RAM if it is of the same log, else the copy's own (model rule
/// `reads_committed`).
pub(crate) fn acked_of(copy: &Replica, mark: Option<&(Vec<(u64, u64)>, u64)>) -> u64 {
    let mark = mark.filter(|m| m.0 == copy.log);
    mark.map_or(0, |m| m.1).max(copy.acked)
}

/// Carry an owner's acknowledged mark onto its log and say whether it grew (model rule
/// `reads_committed`).
pub(crate) fn carried_mark(
    old_log: &[(u64, u64)],
    old_mark: u64,
    new_log: &[(u64, u64)],
    acked: u64,
) -> (u64, bool) {
    let mark = carry(old_log, old_mark, new_log, acked);
    (mark, mark > old_mark)
}

/// A hand-off copy's epoch, start and gone point (model `HandOff`, rules `handoff_copy`,
/// `handoff_gone`). None when the copy took no log.
pub(crate) struct Handoff {
    pub epoch: u64,
    pub gone: u64,
}

/// The copy's hand-off word: its last run's epoch, and how far it is held as gone, no further
/// than an owner's word may go (`Copy::go`: what it inherited, or acknowledged).
pub(crate) fn handoff(log: &[(u64, u64)], held: u64, acked: u64) -> Option<Handoff> {
    let &(epoch, start) = log.last()?;
    Some(Handoff {
        epoch,
        gone: held.min(start.max(acked)),
    })
}

/// The owner-log ranges a node marks gone below `gone` (model `skip_trimmed`, `gone_durable`):
/// each run starting below it to its end or `gone`, whichever is first.
/// (An iterator, not a list: the node's loop allocated none before the extraction.)
pub(crate) fn gone_ranges(log: &[(u64, u64)], gone: u64) -> impl Iterator<Item = (u64, u64)> + '_ {
    (log.iter().enumerate())
        .filter(move |&(_, &(_, start))| start < gone)
        .map(move |(i, &(epoch, _))| {
            let end = log.get(i + 1).map_or(u64::MAX, |r| r.1);
            (epoch, end.min(gone))
        })
}

/// Whether a stored batch belongs to the copy's current log and run (model `Adopt`/`Own`
/// batch): the stream, owner writer, run's epoch and end all match.
pub(crate) fn batch_fits(
    copy: &Replica,
    stream: &str,
    log: &LogId,
    first_seq: u64,
    end_seq: u64,
) -> bool {
    let run_end = copy
        .log
        .iter()
        .find(|r| r.1 > first_seq)
        .map_or(u64::MAX, |r| r.1);
    log.stream == stream
        && log.writer == OWNER
        && epoch_at(&copy.log, first_seq) == Some(log.epoch)
        && end_seq <= run_end
}

/// A gone point in an `Own` request is applied only with no batch (a catch-up's word, model
/// `skip_trimmed`).
pub(crate) fn told_gone(no_batch: bool, gone: u64) -> u64 {
    match no_batch {
        true => gone,
        false => 0,
    }
}

/// A copy a peer answered a look with, as a node settles (`ControlResp::Copy`), `log` whole.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Looked {
    pub log: Vec<(u64, u64)>,
    pub held: u64,
    pub acked: u64,
    pub ckpt: Option<u64>,
}

/// The copy a settling node takes of those its peers answered, in a hand-off's words (`handoff`),
/// `held` its gone point: the best as an owner ranks it, by the last of the runs it holds and then
/// by how far it is held, those runs its log; with the mark and the checkpoint any of them was
/// told, where that copy's log agrees with it below (`carry`: the best may be of a node that was
/// down as they were told, OwnedSettle rule `keeps_ckpt`, and one told more than it holds may name
/// a run it does not hold). None: none took a log.
pub fn pulled(copies: &[Looked]) -> Option<Looked> {
    let logs = copies.iter().filter(|c| !c.log.is_empty());
    let held = logs.map(|c| Looked {
        log: runs_held(&c.log, c.held),
        ..c.clone()
    });
    let mut to = held.max_by_key(|c| (rank(&c.log), c.held))?;
    let of = |c: &Looked, mark| carry(&c.log, mark, &to.log, 0);
    let past = copies.iter().map(|c| of(c, c.ckpt.map_or(0, |k| k + 1)));
    let ckpt = past.max().unwrap_or(0);
    let acked = copies.iter().map(|c| of(c, c.acked)).max();
    (to.acked, to.ckpt) = (acked.unwrap_or(0).max(ckpt), ckpt.checked_sub(1));
    to.held = handoff(&to.log, to.held, to.acked)?.gone;
    Some(to)
}

/// The winning copy from promises: newest owner epoch among runs held, then furthest held
/// (model `Promise`, `Own`; rules `stamp_epoch`, `rank_held`).
pub(crate) fn best(copies: &[Snapshot]) -> Option<&Snapshot> {
    let rank = |c: &Snapshot| {
        c.log
            .iter()
            .rev()
            .find(|r| r.1 <= c.held)
            .map_or(0, |r| r.0)
    };
    copies.iter().max_by_key(|c| (rank(c), c.held))
}

/// The copy whose checkpoint a takeover of `live` hands its owner, whose log is `log` to
/// `len`: the latest below `len` whose copy's log agrees with `log` there, the run that holds
/// it of the same owner (model rule `ckpt_on_log`).
pub(crate) fn handed(live: &[Snapshot], log: &[(u64, u64)], len: u64) -> Option<Snapshot> {
    let writer = |log: &[(u64, u64)], k| log.iter().rev().find(|r| r.1 <= k).map(|r| r.0);
    (live.iter())
        .filter(|c| {
            c.ckpt
                .is_some_and(|k| k < len && writer(&c.log, k) == writer(log, k))
        })
        .max_by_key(|c| c.ckpt)
        .cloned()
}

/// Whether a copy's runs are a log of the owner's: none, or the first from 0 (else `run_of`
/// finds no run below it). One that is not is passed over as malformed, never taken over.
pub fn from_zero(log: &[(u64, u64)]) -> bool {
    log.first().is_none_or(|r| r.1 == 0)
}

/// The owner's log: the copy's runs cut where it holds them, then `epoch`'s.
pub(crate) fn runs(c: &Snapshot, epoch: u64) -> Vec<(u64, u64)> {
    let mut log: Vec<_> = c.log.iter().copied().filter(|r| r.1 < c.held).collect();
    log.push((epoch, c.held));
    log
}

/// The epoch of the run that holds `seq`, and where that run ends.
pub fn run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    let i = log
        .iter()
        .rposition(|r| r.1 <= seq)
        .expect("a log starts at 0");
    (log[i].0, log.get(i + 1).map_or(u64::MAX, |r| r.1))
}

/// The owner log that holds `seq`, and where a fetch of it from there ends: its run's end, and
/// no further than `len`, what the owner knows acknowledged (past it: an append that failed).
pub fn fetch_bound(log: &[(u64, u64)], len: u64, seq: u64) -> Result<(u64, u64)> {
    let start = log.first().map_or(0, |r| r.1);
    ensure!(
        seq >= start,
        "{seq} is below the log, which starts at {start}"
    );
    let (epoch, end) = run_of(log, seq);
    Ok((epoch, end.min(len)))
}

/// Copies eligible to adopt after a delete floor (model `Own` floor loop; `delete_refuses`).
pub fn adoptable(copies: &[Snapshot], floor: u64) -> Vec<Snapshot> {
    (copies.iter())
        .filter(|c| c.log.iter().all(|r| r.0 >= floor))
        .cloned()
        .collect()
}

/// The copy, log, length and handed checkpoint a takeover adopts at `floor` (model `Own`;
/// `delete_refuses`, `rank_held`, `stamp_epoch`, `ckpt_on_log`).
pub struct Adopted {
    pub source: Snapshot,
    pub log: Vec<(u64, u64)>,
    pub len: u64,
    pub ckpt: Option<u64>,
    pub ckpt_node: Option<usize>,
}

/// Choose the log a takeover adopts from the copies that survive `floor` (model `Own`).
pub fn adopt(copies: &[Snapshot], floor: u64, epoch: u64) -> Adopted {
    let live = adoptable(copies, floor);
    let empty = Snapshot {
        node: 0,
        log: vec![],
        held: 0,
        ckpt: None,
    };
    let b = best(&live).cloned().unwrap_or(empty);
    let (log, len) = (runs(&b, epoch), b.held);
    let c = handed(&live, &log, len);
    Adopted {
        source: b,
        log,
        len,
        ckpt: c.as_ref().and_then(|c| c.ckpt),
        ckpt_node: c.map(|c| c.node),
    }
}

/// Whether an owner still holds the stream at `epoch`: no node answered with a fence or
/// delete above it (model `Read`, `Own`; rules `fence`, `delete_refuses`).
pub fn current(epoch: u64, said: &[(usize, u64, u64)]) -> bool {
    said.iter()
        .all(|&(_, fence, deleted)| fence <= epoch && deleted <= epoch)
}

/// Why a node holding no owner of a request's epoch refuses it (model `Serve`; rules
/// `no_resume`, `epoch_key`, `fence`, `delete_refuses`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissingOwner {
    Deleted(u64),
    Fenced(u64),
    Reclaim,
}

/// Answer a request for an owner this node does not hold: deleted above the epoch, fenced by
/// a newer claim, else reclaim (never resume).
pub fn missing_owner(epoch: u64, newest: Option<(u64, u64)>) -> MissingOwner {
    match newest {
        Some((_, floor)) if floor > epoch => MissingOwner::Deleted(floor),
        Some((fence, _)) if fence > epoch => MissingOwner::Fenced(fence),
        _ => MissingOwner::Reclaim,
    }
}

/// Whether an append request's expected sequence number matches the owner's length (model
/// `Serve`, `Append`; rule `expect_seq`).
pub fn expect_matches(expect: Option<u64>, len: u64) -> bool {
    expect.is_none_or(|x| x == len)
}

/// Whether a batch is of this owner's log at its next sequence number (model `Serve`,
/// `Append`; rules `expect_seq`, `identity_conflict`).
pub fn owner_batch_matches(
    stream: &str,
    epoch: u64,
    len: u64,
    log: &LogId,
    first_seq: u64,
) -> bool {
    log.stream == stream && log.writer == OWNER && log.epoch == epoch && first_seq == len
}

/// Whether adding a batch (`cost` bytes, `n` events) to a read of `bytes` and `count` would
/// pass what one wire batch carries; the first batch is always taken whole.
pub fn overfull(bytes: u64, count: u64, cost: u64, n: u64) -> bool {
    use leader0_wire::proto::{MAX_BATCH_BYTES, MAX_EVENTS_PER_BATCH};
    count > 0
        && (bytes + cost > MAX_BATCH_BYTES as u64 - 4096
            || count + n > u64::from(MAX_EVENTS_PER_BATCH))
}

#[cfg(test)]
pub(crate) mod model_decide;
