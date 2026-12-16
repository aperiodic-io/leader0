//! What a node knows was acknowledged (the Replication model's `ackd`, rule `ack_shown`): runs of
//! sequences of a writer log, marked once an append's ack, a peer's word (`Control::Acked`) or a
//! yield to bytes shown acknowledged says so, and kept in the log's summary (format 13). A batch
//! a node marks acknowledged it never gives up to other bytes (`Node::settle_by_evidence`).
//! A mark made since the last checkpoint is in RAM, and a crash takes it (the model's `Crash`),
//! save one an ack below a majority of its stream's nodes made: that is on disk before the ack
//! (`persist_marks`, the database's `acked` table; rule `marks_durable`,
//! mesh/MC_contested_one_copy_crash), as it is all that keeps its batch. An ack at a majority
//! needs none: its first-hand copies are a majority (mesh/MC_contested_mark_dropped).

use super::*;

/// The runs a log keeps at most: past it the lowest goes, the oldest marks, as a crash before
/// the checkpoint loses marks (the model's `Crash`). Never more: a node shows its marks to its
/// peers as evidence (`Control::Held`, a Conflict's `CONFLICT_ACKED`), and a sequence marked
/// that was not acknowledged would make a peer give acknowledged bytes up for it. A log written
/// in order has one run. Limitation: a run dropped of an ack below a majority gives its batch
/// up to other bytes a majority holds (mesh/MC_contested_one_copy_mark_dropped): a log needs
/// more than this many runs of acknowledged batches apart, within its retention, for that.
pub(crate) const MARK_RUNS: usize = 64;

/// A writer log's row of the database's `acked` table: its runs, as RAM holds them.
pub(crate) type Row = (LogId, RowOf);

/// A row's `since` (its stream's, when written) and runs.
pub(crate) type RowOf = (Lsn, Box<[(u64, u64)]>);

/// `lo..hi` added to `runs` (sorted, apart: neither overlapping nor touching).
pub(crate) fn add_run(runs: &mut Vec<(u64, u64)>, lo: u64, hi: u64) {
    let (mut lo, mut hi) = (lo, hi);
    runs.retain(|&(a, b)| {
        let apart = b < lo || a > hi;
        if !apart {
            (lo, hi) = (lo.min(a), hi.max(b));
        }
        apart
    });
    let at = runs.partition_point(|r| r.0 < lo);
    runs.insert(at, (lo, hi));
    cap(runs);
}

/// `lo..hi` taken out of `runs`.
pub(crate) fn remove_run(runs: &mut Vec<(u64, u64)>, lo: u64, hi: u64) {
    if runs.iter().all(|&(a, b)| b <= lo || a >= hi) {
        return;
    }
    let mut out = Vec::with_capacity(runs.len() + 1);
    for &(a, b) in runs.iter() {
        if b <= lo || a >= hi {
            out.push((a, b));
            continue;
        }
        if a < lo {
            out.push((a, lo));
        }
        if b > hi {
            out.push((hi, b));
        }
    }
    *runs = out;
    // (a run taken out of the middle of one splits it)
    cap(runs);
}

/// The lowest runs past `MARK_RUNS` gone, and no room kept for more: every log in RAM has its
/// runs, most of them one (`tests/restart_memory.rs`).
fn cap(runs: &mut Vec<(u64, u64)>) {
    if runs.len() > MARK_RUNS {
        runs.drain(..runs.len() - MARK_RUNS);
    }
    runs.shrink_to_fit();
}

/// `f` done to a log's runs, kept as a boxed slice (`Log::acked`).
pub(crate) fn edit(runs: &mut Box<[(u64, u64)]>, f: impl FnOnce(&mut Vec<(u64, u64)>)) {
    let mut v = std::mem::take(runs).into_vec();
    f(&mut v);
    *runs = v.into_boxed_slice();
}

/// Whether `runs` hold every sequence of `lo..hi`.
pub(crate) fn covered(runs: &[(u64, u64)], lo: u64, hi: u64) -> bool {
    let i = runs.partition_point(|r| r.1 <= lo);
    runs.get(i).is_some_and(|&(a, b)| a <= lo && hi <= b)
}

impl Store {
    /// Writes the runs `log` marks to the database's `acked` table, durably, with those of every
    /// other log waiting: one write at a time, and a caller that waited while another wrote
    /// finds its log written or writes it with the rest. An ack below a majority of its
    /// stream's nodes is answered only after (`Node::append`; the Replication model's
    /// `marks_durable`: a crash before the checkpoint takes a mark in RAM, and with it the one
    /// thing that kept the batch). A log out of RAM has its marks in its summary already (a
    /// mark changes its stream, which stays until a checkpoint writes it). Blocks: an async
    /// caller runs it on a blocking thread.
    pub fn persist_marks(&self, log: &LogId) -> anyhow::Result<()> {
        self.marks_due.lock().insert(log.clone());
        let mut failed = self.marks_gate.lock();
        anyhow::ensure!(!*failed, "a write of the marks failed: the node is fenced");
        let due = std::mem::take(&mut *self.marks_due.lock());
        let rows: Vec<Row> = {
            let g = self.inner.lock();
            (due.into_iter())
                .filter_map(|l| {
                    let runs = g.log(&l)?.1.acked.clone();
                    let since = g.streams.get(&l.stream).map_or(0, |s| s.since);
                    let row = (since, runs);
                    (g.rows.get(&l) != Some(&row)).then_some((l, row))
                })
                .collect()
        };
        if rows.is_empty() {
            return Ok(());
        }
        let enc: Vec<_> = (rows.iter())
            .map(|(l, (at, r))| (encode_log_key(l), crate::summary::encode_marks(*at, r)))
            .collect();
        if let Err(e) = self.db.put_marks(&enc) {
            *failed = true;
            anyhow::bail!(e);
        }
        self.inner.lock().rows.extend(rows);
        Ok(())
    }

    /// Removes the rows of the `acked` table a checkpoint's summaries hold (`unmark`), those
    /// not written again since.
    pub(super) fn unmark(&self, unmark: Vec<Row>) -> anyhow::Result<()> {
        let failed = self.marks_gate.lock();
        if unmark.is_empty() || *failed {
            return Ok(());
        }
        let same = |g: &Inner, l: &LogId, r: &RowOf| g.rows.get(l) == Some(r);
        let gone: Vec<_> = {
            let g = self.inner.lock();
            unmark.into_iter().filter(|(l, r)| same(&g, l, r)).collect()
        };
        let keys: Vec<_> = gone.iter().map(|(l, _)| encode_log_key(l)).collect();
        self.db.drop_marks(&keys).map_err(anyhow::Error::msg)?;
        let mut g = self.inner.lock();
        for (l, _) in gone {
            g.rows.remove(&l);
        }
        drop(failed);
        Ok(())
    }

    /// Marks the batch `id` acknowledged, if this node holds it durably with identity
    /// `ident`: whether it does.
    pub fn mark_acked(&self, id: &BatchId, ident: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, false);
        let Some((ix, end)) = self.held_as(&g, id, ident) else {
            return false;
        };
        let l = &mut g.logs[ix as usize];
        if covered(&l.acked, id.first_seq, end) {
            return true;
        }
        let floor = l.trimmed;
        edit(&mut l.acked, |runs| {
            add_run(runs, id.first_seq, end);
            // (what retention took is no one's to keep)
            remove_run(runs, 0, floor.min(id.first_seq));
        });
        g.stream_mut(ix).dirty = true;
        true
    }

    /// Whether this node marks the batch `id` it holds, of identity `ident`, acknowledged.
    pub fn marked_acked(&self, id: &BatchId, ident: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, false);
        (self.held_as(&g, id, ident))
            .is_some_and(|(ix, end)| covered(&g.logs[ix as usize].acked, id.first_seq, end))
    }

    /// The log's place in RAM and the batch's end, if this node holds `id` durably with
    /// identity `ident`.
    fn held_as(&self, g: &Inner, id: &BatchId, ident: u64) -> Option<(u32, u64)> {
        let e = (self.durable_at(g, &id.log, id.first_seq)).filter(|e| e.crc == ident)?;
        Some((g.ix_of(&id.log)?, id.first_seq + e.count as u64))
    }
}
