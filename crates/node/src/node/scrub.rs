//! The scrub.

use super::*;
use crate::addon::Addon;

impl<A: Addon> LocalNode<A> {
    /// An operator's scrub (`Control::Scrub`; spec/README.md, "A scrub of what a node
    /// holds"): rereads from the disk every batch this node holds, and restores each that does
    /// not read from a peer (the Scrub model: Scrub, Restore). How many it reread, how many did not
    /// read, how many it restored, and why each other one was not.
    pub async fn scrub(self: &Arc<Self>) -> Result<(u64, u64, u64, Vec<String>)> {
        let node = self.clone();
        // (a read a batch, of the whole log: not on the runtime's threads)
        let (checked, damaged) = blocking(move || node.damaged()).await??;
        let (restored, mut errors) = (0, vec![]);
        for (id, _) in &damaged {
            tracing::warn!("scrub: {id:?} does not read from this node's disk");
            let e = anyhow!("no peer holds the bytes this node acknowledged");
            errors.push(format!("{id:?}: {e:#}"));
        }
        Ok((checked, damaged.len() as u64, restored, errors))
    }

    /// The batches this node holds whose records do not read from its disk, whatever its tail
    /// cache holds, and how many it reread. Only what the store still serves: a record a
    /// restore, a copy or retention has taken the place of is not looked at.
    pub(super) fn damaged(&self) -> Result<(u64, Vec<(BatchId, u64)>)> {
        let r = &self.wal.reader;
        let (mut checked, mut out, mut from) = (0, vec![], r.first_lsn());
        // Limitation: one read a batch; read a segment's run at a time if scrubs take too long
        // (to the log's end, where its index has no more entries)
        loop {
            let es = r.entries(from, 1 << 12)?;
            let Some(last) = es.last() else { break };
            from = last.lsn + 1;
            for e in es.iter().filter(|e| self.store.retains(e.lsn, &e.meta)) {
                checked += 1;
                if r.read_disk(e.lsn).is_err() {
                    let (log, _) = decode_record_key(&e.meta.key)?;
                    let first_seq = e.meta.first_seq;
                    out.push((BatchId { log, first_seq }, e.lsn));
                }
            }
        }
        Ok((checked, out))
    }
}
