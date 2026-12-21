//! Pure ballot, prefix and quorum decisions for owned streams (`spec/OWNED.md` §8).
//!
//! The replica decisions are the actions of `crates/models/src/owned.rs` (`OwnedStreams`) and
//! `owned_writer.rs` (`OwnedWriter`): `Promise`, `Adopt`, `Trim`, `CatchUp` and `Release`.
//! The coordinator decisions are `Owner`'s `Promise`, `Own`, `Append`, `Serve` and `Read`
//! (`owned.rs`, `owned_skew.rs`, `owned_writer.rs`, `owner_rpc.rs`). The functions read only
//! their arguments (and supplied observation callbacks): no I/O, no async, no locks, no clock
//! and no tasks. Callers keep persistence, transport, scheduling and retention.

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
pub(crate) fn runs_held(log: &[(u64, u64)], held: u64) -> Vec<(u64, u64)> {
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

/// A promise's handed copy, unless the node holds a writer's log of the stream (`written`)
/// and no owner's log: a writer's stream, refused (OwnedWriter rules `refuse_written`,
/// `by_log`: by the absence of an owner's log, not by the fence, which a refused promise
/// leaves where it was). With a claim's need (`claim_need`), every claim then meets a node
/// that holds any batch a plain writer had acknowledged, and that node refuses.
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
/// `ckpt_held`, `gone_durable`).
pub(crate) fn accept(
    copy: &Replica,
    epoch: u64,
    log: &[(u64, u64)],
    floor: u64,
) -> Result<Option<Accepted>, Refused> {
    if !is_log(log) || log.last().is_none_or(|r| r.0 != epoch) {
        return Err(Refused::Malformed);
    }
    if names_deleted(log, floor) {
        return Err(Refused::Deleted(floor));
    }
    if epoch < copy.fence {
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
        fence: epoch,
    }))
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

/// The node a tell's round `round` catches nodes up from (model `catch_up_idle`): the next,
/// round by round, of those `held` says hold the log through `len`; None if none does.
pub(crate) fn source(held: &[(usize, u64)], len: u64, round: usize) -> Option<usize> {
    let holders: Vec<usize> = (0..held.len()).filter(|&i| held[i].1 >= len).collect();
    holders.get(round % holders.len().max(1)).copied()
}

/// Whether a copy's runs are a log of the owner's: none, or the first from 0 (else `run_of`
/// finds no run below it). One that is not is passed over as malformed, never taken over.
pub(crate) fn from_zero(log: &[(u64, u64)]) -> bool {
    log.first().is_none_or(|r| r.1 == 0)
}

/// The owner's log: the copy's runs cut where it holds them, then `epoch`'s.
pub(crate) fn runs(c: &Snapshot, epoch: u64) -> Vec<(u64, u64)> {
    let mut log: Vec<_> = c.log.iter().copied().filter(|r| r.1 < c.held).collect();
    log.push((epoch, c.held));
    log
}

/// The epoch of the run that holds `seq`, and where that run ends.
pub(crate) fn run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    let i = log
        .iter()
        .rposition(|r| r.1 <= seq)
        .expect("a log starts at 0");
    (log[i].0, log.get(i + 1).map_or(u64::MAX, |r| r.1))
}

/// The owner log that holds `seq`, and where a fetch of it from there ends: its run's end, and
/// no further than `len`, what the owner knows acknowledged (past it: an append that failed).
pub(crate) fn fetch_bound(log: &[(u64, u64)], len: u64, seq: u64) -> Result<(u64, u64)> {
    let start = log.first().map_or(0, |r| r.1);
    ensure!(
        seq >= start,
        "{seq} is below the log, which starts at {start}"
    );
    let (epoch, end) = run_of(log, seq);
    Ok((epoch, end.min(len)))
}

/// An error that is a node's refusal at a majority, as `Refused`, worst first: deleted, then
/// fenced, then malformed.
pub(crate) fn refused(why: Vec<Refused>, got: usize, need: usize) -> anyhow::Error {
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

/// An append fewer than `need` nodes took: refused only when every node refused it or was
/// sent nothing (down: `NotSent`), and one refused (model rule `refuse_unheld`); else unknown.
pub(crate) fn not_taken(
    why: Vec<Refused>,
    unsent: usize,
    nodes: usize,
    got: usize,
    need: usize,
) -> anyhow::Error {
    match !why.is_empty() && why.len() + unsent == nodes {
        true => refused(why, got, need),
        false => anyhow::anyhow!(
            "{got} of the {need} nodes needed took the log, {} of {nodes} refused it: outcome unknown",
            why.len()
        ),
    }
}

/// Whether the nodes `took` are what an owner needs: `need` of them and a majority of each
/// list named in the answers (model `Own`, `Append`, `OldAck`; rules `majority_tail`, `joint`).
pub(crate) fn enough(ids: &[u32], took: &[usize], need: usize, lists: &[u32]) -> bool {
    let mask = (took.iter())
        .filter_map(|&i| ids.get(i))
        .fold(0u32, |m, &id| m | 1u32.checked_shl(id).unwrap_or(0));
    took.len() >= need
        && (lists.iter()).all(|&l| l == 0 || (mask & l).count_ones() * 2 > l.count_ones())
}

/// The nodes a plain writer's batch may be acknowledged on, at the fewest: a producer's
/// `copies` of 1 (`Node::append_timed`). Nothing on a stream's nodes records the count a
/// writer used, so a claim assumes the fewest.
pub(crate) const WRITER_COPIES: usize = 1;

/// The promises a claim needs of `nodes` nodes (crates/models/src/owned_writer.rs, rule
/// `fence_set`): `n - k + 1`, `k` a plain writer's fewest copies (`WRITER_COPIES`), never fewer
/// than a majority, so every claim meets every node set a writer's batch was acknowledged on.
/// With `k = 1` that is every node. `owned`: a promise handed over an owner's log, adopted
/// after a claim that every node promised and each of which refuses plain writes since
/// (rule `owned_log`; a raised fence alone is no such sign): a majority.
pub(crate) fn claim_need(nodes: usize, owned: bool) -> usize {
    let majority = nodes / 2 + 1;
    match owned {
        true => majority,
        false => majority.max((nodes + 1).saturating_sub(WRITER_COPIES)),
    }
}

/// Whether a promise handed over an owner's log of the stream's current generation: one above
/// `floor`, the highest delete floor the answers named (crates/models/src/owned_writer.rs,
/// rule `live_log`: a node that missed a delete hands over the deleted generation's log, which
/// says nothing of the new one; a claim's promises meet the delete's majority).
pub(crate) fn owned_above(copies: &[Snapshot], floor: u64) -> bool {
    adoptable(copies, floor).iter().any(|c| !c.log.is_empty())
}

/// Whether the nodes `took` hold a claim (model `Own`): `claim_need` of the stream's `nodes`,
/// and `claim_need` of each list named in the answers (rule `joint`; a writer's batch was
/// acknowledged on the nodes of the list its node went by).
pub(crate) fn claimed(
    ids: &[u32],
    took: &[usize],
    nodes: usize,
    lists: &[u32],
    owned: bool,
) -> bool {
    let mask = (took.iter())
        .filter_map(|&i| ids.get(i))
        .fold(0u32, |m, &id| m | 1u32.checked_shl(id).unwrap_or(0));
    let of = |l: u32| claim_need(l.count_ones() as usize, owned);
    took.len() >= claim_need(nodes, owned)
        && (lists.iter()).all(|&l| l == 0 || (mask & l).count_ones() as usize >= of(l))
}

/// A takeover's failure `e`, told why when the claim needed every node: no node handed over
/// an owner's log, so a plain writer's batch may be on any one node.
pub(crate) fn unclaimed(e: anyhow::Error, owned: bool, nodes: usize) -> anyhow::Error {
    match owned || claim_need(nodes, false) == nodes / 2 + 1 {
        true => e,
        false => e.context(format!(
            "no owner has held the stream: a claim needs all {nodes} of its nodes' promises, \
             as a plain writer's batch may be on one node alone"
        )),
    }
}

/// A takeover `promised` nodes promised, not what it needs: refused as `refused` says when
/// fewer than `need` promised; enough but not a majority of each list is changed-list unknown.
pub(crate) fn not_promised(
    why: Vec<Refused>,
    ids: &[u32],
    lists: &[u32],
    promised: usize,
    need: usize,
) -> anyhow::Error {
    if promised < need {
        return refused(why, promised, need);
    }
    let e = anyhow::anyhow!(
        "{promised} of the stream's nodes promised, not a majority of each list its nodes name: \
         its nodes changed under the takeover"
    );
    with_unknown(e, ids, lists)
}

/// `e`, told to take over again if a list of `lists` names a node not among `ids`.
pub(crate) fn with_unknown(e: anyhow::Error, ids: &[u32], lists: &[u32]) -> anyhow::Error {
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

/// The fields of one node's answer to a takeover's promise: its runs, held prefix, refusal
/// and checkpoint.
pub(crate) type PromiseReply = (Vec<(u64, u64)>, u64, Option<Refused>, Option<u64>);

/// What one answer to a takeover's promise is: a copy (after the malformed-runs check), a
/// refusal, or silence from a node not of the stream (model `Promise`).
pub(crate) enum PromiseAnswer {
    Copy(Snapshot),
    Refused(Refused),
    None,
}

/// Classify a node's promise answer (model `Promise`; malformed runs, `delete_refuses`, `fence`).
pub(crate) fn promise_answer(node: usize, answer: Option<PromiseReply>) -> PromiseAnswer {
    match answer {
        Some((log, _, None, _)) if !from_zero(&log) => PromiseAnswer::Refused(Refused::Malformed),
        Some((log, held, None, ckpt)) => PromiseAnswer::Copy(Snapshot {
            node,
            log,
            held,
            ckpt,
        }),
        Some((_, _, Some(r), _)) => PromiseAnswer::Refused(r),
        None => PromiseAnswer::None,
    }
}

/// Copies eligible to adopt after a delete floor (model `Own` floor loop; `delete_refuses`).
pub(crate) fn adoptable(copies: &[Snapshot], floor: u64) -> Vec<Snapshot> {
    (copies.iter())
        .filter(|c| c.log.iter().all(|r| r.0 >= floor))
        .cloned()
        .collect()
}

/// The copy, log, length and handed checkpoint a takeover adopts at `floor` (model `Own`;
/// `delete_refuses`, `rank_held`, `stamp_epoch`, `ckpt_on_log`).
pub(crate) struct Adopted {
    pub source: Snapshot,
    pub log: Vec<(u64, u64)>,
    pub len: u64,
    pub ckpt: Option<u64>,
    pub ckpt_node: Option<usize>,
}

/// Choose the log a takeover adopts from the copies that survive `floor` (model `Own`).
pub(crate) fn adopt(copies: &[Snapshot], floor: u64, epoch: u64) -> Adopted {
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
pub(crate) fn current(epoch: u64, said: &[(usize, u64, u64)]) -> bool {
    said.iter()
        .all(|&(_, fence, deleted)| fence <= epoch && deleted <= epoch)
}

/// The newest fence and delete floor of the nodes that answered, if they are more than half
/// of the cluster (model `Read`; rules `fence`, `delete_refuses`, `no_resume`).
pub(crate) fn newer_of_answers(said: &[(u64, u64)], node_count: usize) -> Option<(u64, u64)> {
    (said.len() > node_count / 2).then(|| {
        let newest = |f: fn(&(u64, u64)) -> u64| said.iter().map(f).max().unwrap_or(0);
        (newest(|s| s.0), newest(|s| s.1))
    })
}

/// Why a node holding no owner of a request's epoch refuses it (model `Serve`; rules
/// `no_resume`, `epoch_key`, `fence`, `delete_refuses`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MissingOwner {
    Deleted(u64),
    Fenced(u64),
    Reclaim,
}

/// Answer a request for an owner this node does not hold: deleted above the epoch, fenced by
/// a newer claim, else reclaim (never resume).
pub(crate) fn missing_owner(epoch: u64, newest: Option<(u64, u64)>) -> MissingOwner {
    match newest {
        Some((_, floor)) if floor > epoch => MissingOwner::Deleted(floor),
        Some((fence, _)) if fence > epoch => MissingOwner::Fenced(fence),
        _ => MissingOwner::Reclaim,
    }
}

/// Whether an append answer holds the batch through `end` (model `Append`, `Adopt`).
pub(crate) fn took(held: u64, end: u64) -> bool {
    held >= end
}

/// Whether an append must catch lagging nodes up before it can decide: not enough took it
/// (model `Append`; rule `catch_up_idle`).
pub(crate) fn append_needs_catch_up(enough: bool) -> bool {
    !enough
}

/// Whether a node's refusal fences the owner, stopping it whatever the others took (model
/// `Append`; rule `fence`).
pub(crate) fn fenced(why: &[Refused]) -> bool {
    why.iter().any(|r| matches!(r, Refused::Fenced(_)))
}

/// The first node in `held` that holds the log through `end`, for an append's catch-up.
pub(crate) fn source_index(held: &[(usize, u64)], end: u64) -> Option<usize> {
    held.iter().position(|h| h.1 >= end)
}

/// The first batch a catch-up source holds at the node's `held` position, or its run's end
/// when the source holds none from there (model `CatchUp`; rule `skip_trimmed`).
pub(crate) fn sync_first(log: &[(u64, u64)], held: u64, first_batch: Option<u64>) -> u64 {
    first_batch.map_or(run_of(log, held).1, |first| first)
}

/// The gone point a catch-up tells a node: the first missing sequence number, no further
/// than the owner's acknowledged length (model `CatchUp`; rules `skip_trimmed`, `gone_durable`).
pub(crate) fn sync_gone(first: u64, len: u64) -> u64 {
    first.min(len)
}

/// Whether a catch-up tells the node gone rather than batches (model `CatchUp`; rule
/// `skip_trimmed`).
pub(crate) fn sync_takes_gone(first: u64, held: u64) -> bool {
    first > held
}

/// Whether an append request's expected sequence number matches the owner's length (model
/// `Serve`, `Append`; rule `expect_seq`).
pub(crate) fn expect_matches(expect: Option<u64>, len: u64) -> bool {
    expect.is_none_or(|x| x == len)
}

/// Whether a batch is of this owner's log at its next sequence number (model `Serve`,
/// `Append`; rules `expect_seq`, `identity_conflict`).
pub(crate) fn owner_batch_matches(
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
pub(crate) fn overfull(bytes: u64, count: u64, cost: u64, n: u64) -> bool {
    use leader0_wire::proto::{MAX_BATCH_BYTES, MAX_EVENTS_PER_BATCH};
    count > 0
        && (bytes + cost > MAX_BATCH_BYTES as u64 - 4096
            || count + n > u64::from(MAX_EVENTS_PER_BATCH))
}

#[cfg(test)]
pub(crate) mod model_decide;
