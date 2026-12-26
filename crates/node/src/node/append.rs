//! The local write path: a client batch's dedup and queueing, and `append`.

use super::*;
use crate::addon::Addon;

impl<A: Addon> LocalNode<A> {
    /// A write to the log, run to its end once begun, whoever stops waiting for it (`to_end`):
    /// from where a batch is reserved until the store counts it durable or failed, holding its
    /// stream's gate. Every path that logs a batch goes through it (`append`, `store_local`,
    /// `store_unexpired`, `replace_with`, `restore_with`, `copy_forward`); a batch queued by an
    /// append and never counted would stop every reader of the node at its record.
    pub(super) fn to_end<F>(&self, work: impl FnOnce(Arc<Self>) -> F) -> crate::to_end::ToEnd<F>
    where
        F: Future<Output: Send> + Send + 'static,
    {
        let me = self.me.upgrade().expect("the node its caller holds");
        crate::to_end::to_end(&self.rt, work(me))
    }

    /// A client batch: if it is new, drops its duplicate events and queues it to the log, both
    /// under the dedup lock (ids are claimed in log order), if the node dedups. Without it two
    /// batches of one writer log may be queued in another order than they were reserved, as a
    /// replica may receive them. Returns the batch to store and
    /// replicate, and its queued write; `None` leaves it to `store_local` (a retry, a conflict).
    pub fn begin_local(&self, batch: Batch) -> Result<(Batch, Option<Queued>)> {
        let mut g = self.dedup.as_ref().map(|d| d.lock());
        if !matches!(self.store.reserve_fenced(&batch), Reserve::New) {
            return Ok((batch, None)); // reserve only peeked: store_local reserves again
        }
        let mut batch = batch;
        let mut claims = vec![];
        let compacted = self.compacts(&batch.id.log.stream);
        if let Some(d) = g.as_deref_mut().filter(|_| !compacted) {
            self.release_stranded(
                d,
                &batch.id.log.stream,
                self.store.stranded_by(&batch.id.log),
            );
            let ds = digests(&batch);
            if !ds.is_empty() {
                let hs: Vec<u64> = ds.iter().map(|&(_, h)| h).collect();
                let mut dup = vec![];
                d.check(&batch.id.log.stream, &hs, dedup_now_s(), &mut dup);
                claims = (hs.iter().zip(&dup).filter(|(_, d)| !**d))
                    .map(|(&h, _)| h)
                    .collect();
                if dup.contains(&true) {
                    let n = dup.iter().filter(|&&x| x).count();
                    let mut drop = vec![false; batch.count as usize];
                    for (&(i, _), &x) in ds.iter().zip(&dup) {
                        drop[i] = x;
                    }
                    let (ident, accept) = (batch.id.clone(), batch.accept_ms);
                    batch = Batch::parse(batch.without(&drop)?)?;
                    batch.accept_ms = accept;
                    debug_assert_eq!(batch.id, ident);
                    self.dedup_dropped.fetch_add(n as u64, Ordering::Relaxed);
                    self.count(&batch.id.log.stream, |c| c.dedup_dropped += n as u64);
                }
            }
        }
        let claimed = !claims.is_empty();
        match self.wal.submit(batch.clone()) {
            Ok(rx) => Ok((
                batch,
                Some(Queued {
                    rx,
                    claimed,
                    claims,
                }),
            )),
            Err(e) => {
                self.store.mark_failed(&batch.id);
                if claimed {
                    self.wal.fatal.store(true, Ordering::Release);
                }
                Err(e)
            }
        }
    }

    /// Batch `id`, which claimed `ids` (`Queued::claims`), was acknowledged: a later copy of
    /// one within the window is a duplicate from now on (rule `drop_acked_only`). A refused batch's
    /// follower keeps its ids until it is settled (the DedupGap model's `claim_left`).
    pub fn confirm(&self, id: &BatchId, ids: &[u64]) {
        if ids.is_empty() {
            return;
        }
        if let Some(d) = &self.dedup {
            // (under the dedup lock: a newer epoch's release, in `begin_local`, is before or after)
            let mut d = d.lock();
            if !self.store.stranded(id) {
                d.confirm(&id.log.stream, ids);
            }
        }
    }

    /// Before a batch of `log` is stored that no `begin_local` queued (a replica's copy,
    /// repair's): if its epoch is newer here, what its writer's older epochs left past their
    /// gaps is released, in one step under the dedup lock (the DedupGap model's `release`).
    fn release_for(&self, log: &LogId) {
        if let Some(d) = self.dedup.as_ref().filter(|_| !self.compacts(&log.stream))
            && self.store.newer_epoch(log)
        {
            let mut d = d.lock();
            self.release_stranded(&mut d, &log.stream, self.store.stranded_by(log));
        }
    }

    /// The ids of the batches past these gaps (`Store::stranded_by`) leave the window: a resend
    /// of their events under the same ids is no duplicate of a copy no reader reads (the
    /// DedupGap model's `release`).
    pub fn release_stranded(&self, d: &mut Streams, stream: &str, gaps: Vec<(LogId, u64)>) {
        for (old, gap) in gaps {
            // (one that does not read is skipped: its ids stay till the window ends)
            for b in self
                .store
                .log_batches(&old, gap, usize::MAX)
                .unwrap_or_default()
            {
                let Ok(b) = Batch::parse(b) else { continue };
                if b.id.first_seq >= gap {
                    let ds: Vec<u64> = digests(&b).into_iter().map(|(_, h)| h).collect();
                    d.release(stream, &ds);
                }
            }
        }
    }

    /// Waits for `begin_local`'s write, or stores the batch the ordinary way. The caller holds
    /// the plain-write gate (`LocalNode::plain_write_gate`) through this await for a plain
    /// writer's batch: `store_local_gated` here takes no second gate, so a promise cannot commit
    /// between the two and a read guard is never taken twice under one task.
    pub async fn finish_local(&self, batch: &Batch, submitted: Option<Queued>) -> Result<Local> {
        let Some(Queued { rx, claimed, .. }) = submitted else {
            return self.store_local_gated(batch, true).await;
        };
        match Wal::durable(rx).await {
            Ok(lsn) => {
                self.durable(batch, lsn);
                Ok(Local::Stored)
            }
            Err(e) => {
                self.store.mark_failed(&batch.id);
                if claimed {
                    // its ids stay claimed in the index: fence, and recover the index from the log
                    self.wal.fatal.store(true, Ordering::Release);
                }
                Err(e)
            }
        }
    }

    /// Whether a client's `batch` would open one writer log too many in its stream
    /// (`max_writer_logs_per_stream`): refused before any side effect, and logged. Only the
    /// accepting node's client append asks (`append_here`, the cluster's `append_timed`), not a
    /// peer's copy or repair, which carry what a node accepted. Limitation: asked before
    /// `begin_local`, not under its lock, so appends that open logs at once may pass it
    /// together, a few over the cap (as many as are in flight); ask as it is reserved if exact.
    pub fn logs_full(&self, batch: &Batch) -> bool {
        let max = self.cfg.max_writer_logs_per_stream;
        let Some(n) = self.store.opens_past(&batch.id.log, max) else {
            return false;
        };
        let log = &batch.id.log;
        tracing::warn!(
            "append refused: {log:?} would open a writer log past max_writer_logs_per_stream \
             ({max}); stream {:?} holds {n}",
            log.stream
        );
        true
    }

    /// Whether a client's `batch` would grow its compacted stream's map past
    /// `compacted_stream_bytes_max`: refused before any side effect, and logged. Only the
    /// accepting node's client append asks, as `logs_full`; a put that does not grow the map
    /// passes, so a map past the cap still takes those. Limitation: asked before the batch is
    /// applied, so appends in flight together may pass it together, a few puts over the cap.
    pub fn compacted_full(&self, batch: &Batch) -> bool {
        let max = self.cfg.compacted_stream_bytes_max;
        let stream = &batch.id.log.stream;
        let Some(m) = self.compact.get(stream).filter(|_| stream != POSITIONS) else {
            return false;
        };
        let m = m.lock();
        let grows = batch.keyed().map_or(0, |kvs| m.growth(&kvs));
        let (now, full) = (m.bytes(), grows > 0 && m.bytes() + grows > max);
        drop(m);
        // (a retry of a put the node holds is a duplicate, whatever its key holds since)
        let full = full && !self.store.restorable(batch);
        if full {
            tracing::warn!(
                "append refused: a put to compacted stream {stream:?} of {now} bytes would grow \
                 it by {grows}, past compacted_stream_bytes_max ({max})"
            );
        }
        full
    }

    /// Whether no segment of this node's log holds `batch` (`Wal::fits`) and the node does not
    /// hold it already, from when its segments were larger: a byte-identical retry is a
    /// duplicate whatever `segment_size` is now.
    pub fn too_large(&self, batch: &Batch) -> bool {
        !self.wal.fits(batch) && !self.store.has(&batch.id, batch.ident())
    }

    /// `fenced`: a client's batch or a peer's replication of one, not repair's (`Store::
    /// reserve_fenced`).
    ///
    /// A plain writer's batch that is `fenced` (admitted: a client's or a peer's replication of
    /// one) holds its stream's plain-write gate and is refused once an owner has promised the
    /// stream. Repair (`fenced` false) is not admission: it copies a batch a peer already holds,
    /// is never refused by a promise and never counts toward an acknowledgement (OwnedWriter,
    /// `Repaired`), so an acknowledged batch a fenced node missed still reaches it. Its plain
    /// batches still wait while every gate is held (`hold_plain_writes`).
    pub async fn store_local(&self, batch: &Batch, fenced: bool) -> Result<Local> {
        let batch = batch.clone();
        self.to_end(|node| async move { node.store_local_now(&batch, fenced).await })
            .await
    }

    async fn store_local_now(&self, batch: &Batch, fenced: bool) -> Result<Local> {
        let _gate = match fenced && batch.id.log.writer != OWNER {
            true => match (self.plain_write_gate(&batch.id.log.stream, || {
                self.store.has(&batch.id, batch.ident())
            }))
            .await
            {
                Some(g) => Some(g),
                None => {
                    return Ok(Local::Closed(format!(
                        "stream {:?} has an owner's promise: a plain writer's batch is refused",
                        batch.id.log.stream
                    )));
                }
            },
            // (repair is never refused, but takes the gate all the same: a list that makes a
            // class owned holds every gate across its look at what the node holds, and a plain
            // batch stored under it would be one the look missed, rule `adopt_clean`)
            false if batch.id.log.writer != OWNER => {
                Some(self.plain_gate_for(&batch.id.log.stream).read().await)
            }
            false => None,
        };
        self.store_local_gated(batch, fenced).await
    }

    /// `store_local` for a caller that already holds the plain-write gate for a plain writer's
    /// stream (the append paths, where admission and delivery must be one covered interval):
    /// takes no gate of its own, so the same task never awaits a second read guard. The caller
    /// runs to its end (`to_end`), and so does this.
    pub async fn store_local_gated(&self, batch: &Batch, fenced: bool) -> Result<Local> {
        let stored = self.store_unexpired_now(batch, fenced).await?;
        Ok(stored.unwrap_or_else(Local::Expired))
    }

    /// `store_local`, with what it refuses told apart: `Err` is a batch below what the
    /// node has trimmed or deleted of its log (to an append and a repair `Local::Expired`;
    /// to a restore what the cluster had dropped).
    pub async fn store_unexpired(
        &self,
        batch: &Batch,
        fenced: bool,
    ) -> Result<Result<Local, String>> {
        let batch = batch.clone();
        self.to_end(|node| async move { node.store_unexpired_now(&batch, fenced).await })
            .await
    }

    async fn store_unexpired_now(
        &self,
        batch: &Batch,
        fenced: bool,
    ) -> Result<Result<Local, String>> {
        loop {
            let reserved = match fenced {
                true => self.store.reserve_fenced(batch),
                false => self.store.reserve(batch),
            };
            match reserved {
                Reserve::New => {
                    self.release_for(&batch.id.log);
                    return match self.wal.append(batch.clone()).await {
                        Ok(lsn) => {
                            self.durable(batch, lsn);
                            Ok(Ok(Local::Stored))
                        }
                        Err(e) => {
                            self.store.mark_failed(&batch.id);
                            Err(e)
                        }
                    };
                }
                Reserve::Duplicate(mut rx) => loop {
                    let s = *rx.borrow_and_update();
                    match s {
                        State::Durable => return Ok(Ok(Local::Duplicate)),
                        State::Failed => break, // the earlier attempt failed: try again
                        State::Pending => {
                            if rx.changed().await.is_err() {
                                break;
                            }
                        }
                    }
                },
                Reserve::Conflict(e) => return Ok(Ok(Local::Conflict(e))),
                Reserve::Closed(e) => return Ok(Ok(Local::Closed(e))),
                Reserve::Error(e) => bail!(e),
                Reserve::Expired => {
                    return Ok(Err(format!(
                        "{:?} seq {} is below the retention floor",
                        batch.id.log, batch.id.first_seq
                    )));
                }
            }
        }
    }
}

impl<A: Addon> LocalNode<A> {
    /// Accepts a batch, acknowledged at `copies` (`leader0_append_seconds` times it): the
    /// cluster's append, else this node's copy, which is all there is (`copies` 1). Once polled
    /// it runs to its end, waited for or not (`to_end`), as the append of a client that left.
    pub async fn append(self: &Arc<Self>, copies: u8, bytes: Bytes) -> Ack {
        // an owner log takes a batch only through its owner's fence (`Control::Own`), in
        // either edition
        if Batch::writer_of(&bytes) == Some(OWNER.as_bytes()) {
            return Ack {
                status: AckStatus::Rejected,
                copies: 0,
                nodes: vec![],
                crc: ack_crc(batch_ident(&bytes)),
            };
        }
        self.to_end(|node| async move {
            if let Some(x) = node.ext() {
                return x.append(copies, bytes).await;
            }
            let t = crate::clock::now();
            let ack = node.append_here(copies, bytes).await;
            node.appended(&ack, t);
            ack
        })
        .await
    }

    /// An append's answer, timed from `t` (`leader0_append_seconds`).
    pub fn appended(&self, ack: &Ack, t: Instant) {
        let outcome = match ack.status {
            AckStatus::Ok => 0,
            AckStatus::Duplicate => 1,
            AckStatus::Rejected | AckStatus::Conflict => 2,
            AckStatus::Unknown => 3,
        };
        self.append_seconds[outcome].observe_since(t);
    }

    /// One node's append: the batch logged here (`begin_local`, then `finish_local`), `Duplicate`
    /// if the node held it already. A cluster's append runs the same pair beside the peers'
    /// copies (`Node::append_timed`).
    async fn append_here(&self, copies: u8, bytes: Bytes) -> Ack {
        let crc = batch_ident(&bytes);
        let reject = Ack {
            status: AckStatus::Rejected,
            copies: 0,
            nodes: vec![],
            crc: ack_crc(crc),
        };
        let _permit = self.inflight.acquire().await; // (never closed)
        let Ok(batch) = Batch::parse(bytes) else {
            return reject;
        };
        let held = || self.store.has(&batch.id, batch.ident());
        let Some(_gate) = self.plain_write_gate(&batch.id.log.stream, held).await else {
            return reject;
        };
        if copies != 1
            || self.too_large(&batch)
            || self.logs_full(&batch)
            || self.compacted_full(&batch)
        {
            return reject; // cannot possibly satisfy: no side effects yet
        }
        let unknown = Ack {
            status: AckStatus::Unknown,
            ..reject.clone()
        };
        let (batch, submitted) = match self.begin_local(batch) {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                return unknown;
            }
        };
        let claims = submitted.as_ref().map_or(vec![], |q| q.claims.clone());
        match self.finish_local(&batch, submitted).await {
            Ok(l @ (Local::Stored | Local::Duplicate)) => {
                // (acknowledged at its one copy: its claims stand)
                self.confirm(&batch.id, &claims);
                if let Local::Stored = l {
                    self.count(&batch.id.log.stream, |c| {
                        c.appended_events += batch.kept();
                        c.appended_bytes += batch.bytes.len() as u64;
                    });
                }
                Ack {
                    status: match l {
                        Local::Stored => AckStatus::Ok,
                        _ => AckStatus::Duplicate,
                    },
                    copies: 1,
                    nodes: vec![self.cfg.id],
                    crc: ack_crc(crc),
                }
            }
            Ok(Local::Closed(e)) => {
                tracing::debug!("append refused: {e}");
                reject
            }
            Ok(Local::Conflict(e) | Local::Expired(e)) => {
                tracing::debug!("append refused: {e}");
                Ack {
                    status: AckStatus::Conflict,
                    ..reject
                }
            }
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                unknown
            }
        }
    }
}
