//! What a node knows was acknowledged (the Replication model's `ackd`, rule `ack_shown`): runs of
//! sequences of a writer log, marked once an append's ack, a peer's word (`Control::Acked`) or a
//! yield to bytes shown acknowledged says so, and kept in the log's summary (format 13). A batch
//! a node marks acknowledged it never gives up to other bytes (`Node::settle_by_evidence`).
//! Limitation: marks made since the last checkpoint are lost by a crash; the model's `Crash`
//! loses them too (mesh/MC_contested_one_copy), and its configs hold with it.

use super::*;

/// The runs a log keeps at most: past it the two closest merge, which marks the sequences
/// between them too. A mark too many only keeps bytes a node would otherwise give up (a stall,
/// never a loss); a log written in order has one run.
pub(crate) const MARK_RUNS: usize = 64;

/// `lo..hi` added to `runs` (sorted, apart: neither overlapping nor touching).
pub(crate) fn add_run(runs: &mut Vec<(u64, u64)>, lo: u64, hi: u64) {
    if lo >= hi {
        return;
    }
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
    while runs.len() > MARK_RUNS {
        // (the closest two: the fewest sequences marked that were not)
        let i = (0..runs.len() - 1)
            .min_by_key(|&i| runs[i + 1].0 - runs[i].1)
            .expect("two runs at least");
        runs[i].1 = runs[i + 1].1;
        runs.remove(i + 1);
    }
}

/// `lo..hi` taken out of `runs`.
pub(crate) fn remove_run(runs: &mut Vec<(u64, u64)>, lo: u64, hi: u64) {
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
}

/// Whether `runs` hold every sequence of `lo..hi`.
pub(crate) fn covered(runs: &[(u64, u64)], lo: u64, hi: u64) -> bool {
    let i = runs.partition_point(|r| r.1 <= lo);
    runs.get(i).is_some_and(|&(a, b)| a <= lo && hi <= b)
}

impl Store {
    /// Marks the batch `id` acknowledged, if this node holds it durably with identity
    /// `ident`: whether it does.
    pub fn mark_acked(&self, id: &BatchId, ident: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, false);
        let Some(e) = self.durable_at(&g, &id.log, id.first_seq) else {
            return false;
        };
        if e.crc != ident {
            return false;
        }
        let Some((ix, _)) = g.log(&id.log) else {
            return false;
        };
        let end = id.first_seq + e.count as u64;
        let l = &mut g.logs[ix as usize];
        if covered(&l.acked, id.first_seq, end) {
            return true;
        }
        let floor = l.trimmed;
        add_run(&mut l.acked, id.first_seq, end);
        // (what retention took is no one's to keep)
        remove_run(&mut l.acked, 0, floor.min(id.first_seq));
        g.stream_mut(ix).dirty = true;
        true
    }

    /// Whether this node marks the batch `id` it holds, of identity `ident`, acknowledged.
    pub fn marked_acked(&self, id: &BatchId, ident: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, &id.log, false);
        let Some(e) = self.durable_at(&g, &id.log, id.first_seq) else {
            return false;
        };
        let end = id.first_seq + e.count as u64;
        e.crc == ident
            && g.log(&id.log)
                .is_some_and(|(ix, _)| covered(&g.logs[ix as usize].acked, id.first_seq, end))
    }
}
