//! Repair: replacing and restoring batches, and the scrub.

use super::*;
use crate::addon::Addon;

impl<A: Addon> LocalNode<A> {
    /// Logs `theirs` in place of the batch this node holds under its identity (other bytes over
    /// the same range). A restore does so too, for the bytes an archived log held last
    /// (`Archive::settle`).
    pub async fn replace_with(&self, theirs: &Batch) -> Result<()> {
        let theirs = theirs.clone();
        self.to_end(|node| async move { node.replace_now(&theirs).await })
            .await
    }

    async fn replace_now(&self, theirs: &Batch) -> Result<()> {
        let _g = self.clean.lock().await;
        anyhow::ensure!(
            self.store.replaceable(theirs),
            "the majority's batch has another range"
        );
        // (the loser's bytes, for its dedup ids: read before its place is taken)
        let id = &theirs.id;
        let ours = (self
            .store
            .log_batches(&id.log, id.first_seq, 1)
            .unwrap_or_default())
        .into_iter()
        .filter_map(|b| Batch::parse(b).ok())
        .find(|b| b.id == *id);
        let lsn = self.wal.append_replacing(theirs.clone()).await?;
        self.store.replace(theirs, lsn);
        // the events this node held under the identity are the winner's now: the loser's ids
        // leave the window (a claim of one, confirmed, dropped a later copy of an event the
        // node no longer held), and the winner's are recorded as a replica's are (they drop
        // nothing: `drop_acked_only`)
        let compacted = self.compact.contains_key(&id.log.stream);
        if let Some(d) = self.dedup.as_ref().filter(|_| !compacted) {
            let mut d = d.lock();
            let ids = |b: &Batch| -> Vec<u64> { digests(b).into_iter().map(|(_, h)| h).collect() };
            if let Some(ours) = &ours {
                d.release(&id.log.stream, &ids(ours));
            }
            d.record(&id.log.stream, &ids(theirs), dedup_now_s());
        }
        if let Some(x) = self.ext() {
            x.replaced(&theirs.id.log, theirs.id.first_seq);
        }
        Ok(())
    }

    /// An operator's scrub (`Control::Scrub`; spec/README.md, "A scrub of what a node
    /// holds"): rereads from the disk every batch this node holds, and restores each that does
    /// not read from a peer (the Scrub model: Scrub, Restore). How many it reread, how many did not
    /// read, how many it restored, and why each other one was not.
    pub async fn scrub(self: &Arc<Self>) -> Result<(u64, u64, u64, Vec<String>)> {
        let node = self.clone();
        // (a read a batch, of the whole log: not on the runtime's threads)
        let (checked, damaged) = blocking(move || node.damaged()).await??;
        let (mut restored, mut errors) = (0, vec![]);
        for (id, lsn) in &damaged {
            tracing::warn!("scrub: {id:?} does not read from this node's disk");
            let restore = match self.ext() {
                Some(x) => x.restore(id.clone(), *lsn).await,
                None => Err(anyhow!("no peer holds the bytes this node acknowledged")),
            };
            match restore {
                Ok(()) => {
                    restored += 1;
                    tracing::warn!("scrub: {id:?} restored from a peer");
                }
                Err(e) => errors.push(format!("{id:?}: {e:#}")),
            }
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

impl<A: Addon> LocalNode<A> {
    /// Logs a peer's copy (`theirs`) in place of the batch's copy here (at `lsn`), which does
    /// not read, if they are the bytes this node acknowledged (the Scrub model, Restore:
    /// `same_ident`); false if they are not.
    pub async fn restore_with(&self, lsn: u64, theirs: Batch) -> Result<bool> {
        self.to_end(|node| async move { node.restore_now(lsn, theirs).await })
            .await
    }

    async fn restore_now(&self, lsn: u64, theirs: Batch) -> Result<bool> {
        if !self.store.restorable(&theirs) {
            return Ok(false);
        }
        let _g = self.clean.lock().await;
        // (retention may have forgotten it meanwhile)
        anyhow::ensure!(self.store.restorable(&theirs), "no longer held here");
        // a damaged record of the active segment, anything logged after it, stops the
        // log's recovery at the next start: sealed first (`seal_before_restore`)
        let sealed = |r: &leader0_storage::Reader| {
            (r.sealed().iter()).any(|&(base, end)| base <= lsn && lsn < end)
        };
        if !sealed(&self.wal.reader) {
            self.wal.seal().await?;
            anyhow::ensure!(
                sealed(&self.wal.reader),
                "in the active segment, which cannot be sealed now (no spare segment \
                 ready): scrub again"
            );
        }
        let lsn = self.wal.append_replacing(theirs.clone()).await?;
        self.store.replace(&theirs, lsn);
        Ok(true)
    }
}
