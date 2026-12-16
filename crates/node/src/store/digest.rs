//! What repair compares a log's contents by (the Replication model's `repair_compares`,
//! RepairSkip's `digest`): the digests of its ranges of `DIGEST_RANGE` sequences, each the XOR
//! of its durable batches' `digest_part`s, above where retention took it; and the identities
//! of a range's batches, to find which differ.

use super::*;
use crate::proto::{DIGEST_RANGE, LogDigest, digest_part};

impl Store {
    /// `f` of the log in RAM, or of its stream's summary for one out of RAM (`asleep`: a
    /// peer's sweep over every log does not bring every stream into RAM). None: the node knows
    /// nothing of it.
    fn with_log<R>(&self, log: &LogId, f: impl FnOnce(&Inner, u32) -> R) -> Option<R> {
        let mut g = self.inner.lock();
        match self.asleep(&g, log) {
            Some(v) => v.log(log).map(|(ix, _)| f(&v, ix)),
            None => {
                self.wake_log(&mut g, log, false);
                g.log(log).map(|(ix, _)| f(&g, ix))
            }
        }
    }

    /// The log's floor (below it retention took it: `begins`) and the digest of each of
    /// `ranges`; none, if its index does not read (said in the node's log): no range of it is
    /// compared then, and the logs beside it are.
    pub fn digests(&self, log: &LogId, ranges: &[u64]) -> LogDigest {
        let got = self.digests_of(log, ranges);
        got.unwrap_or_else(|e| (tracing::warn!("{e}: not compared"), LogDigest::default()).1)
    }

    fn digests_of(&self, log: &LogId, ranges: &[u64]) -> Result<LogDigest, String> {
        let first = self.reader.first_lsn();
        let got = self.with_log(log, |g, ix| {
            let l = &g.logs[ix as usize];
            let gone = l.cold.iter().take_while(|c| c.base < first);
            let floor = gone.fold(l.trimmed, |t, c| t.max(c.hi));
            let mut out = Vec::with_capacity(ranges.len());
            for &r in ranges {
                let (lo, hi) = (
                    r.saturating_mul(DIGEST_RANGE),
                    (r + 1).saturating_mul(DIGEST_RANGE),
                );
                let mut x = 0u64;
                g.log_from(&self.reader, ix, (lo, hi), |seq, e| {
                    if seq >= hi {
                        return false;
                    }
                    if e.durable() && seq >= lo {
                        x ^= digest_part(seq, seq + e.count as u64, e.crc);
                    }
                    true
                })?;
                out.push((r, x));
            }
            Ok::<_, leader0_storage::Error>(LogDigest { floor, ranges: out })
        });
        match got {
            None => Ok(LogDigest {
                floor: 0,
                ranges: ranges.iter().map(|&r| (r, 0)).collect(),
            }),
            Some(r) => r.map_err(|e| format!("reading the index of {log:?}: {e}")),
        }
    }

    /// (first sequence, identity) of the log's durable batches that start in `from..to`, in
    /// order (`Control::Idents`).
    pub fn idents(&self, log: &LogId, from: u64, to: u64) -> Result<Vec<(u64, u64)>, String> {
        let got = self.with_log(log, |g, ix| {
            let mut out = vec![];
            g.log_from(&self.reader, ix, (from, to), |seq, e| {
                if seq >= to {
                    return false;
                }
                if e.durable() && seq >= from {
                    out.push((seq, e.crc));
                }
                true
            })?;
            Ok::<_, leader0_storage::Error>(out)
        });
        match got {
            None => Ok(vec![]),
            Some(r) => r.map_err(|e| format!("reading the index of {log:?}: {e}")),
        }
    }
}
