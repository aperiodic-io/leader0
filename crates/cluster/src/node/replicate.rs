//! Replication: a replica taken from a peer, the append's fan-out to its peers beside the
//! local write (`begin_local`/`finish_local`), and the batches still below target.

use super::*;

impl<T: Tenancy> NodeOf<T> {
    /// `fenced` false: a hand-off's copy, taken as repair takes one (the
    /// CursorBound model, Repair). `from`: the peer that sent it and its incarnation.
    /// `accept`: when its origin accepted it, which it is logged with (None: a peer of a
    /// version before it, accepted now, here).
    pub(super) async fn replicate(
        &self,
        bytes: Bytes,
        fenced: bool,
        from: (u32, u64),
        accept: Option<u64>,
    ) -> Ack {
        let crc = batch_ident(&bytes);
        let mut ack = Ack {
            status: AckStatus::Rejected,
            copies: 0,
            nodes: vec![],
            crc: ack_crc(crc),
        };
        let Some(mut batch) = Batch::parse(bytes)
            .ok()
            .filter(|b| !self.local.too_large(b))
        else {
            return ack;
        };
        batch.accept_ms = accept;
        // (the Placement model in crates/models/src/mesh_b.rs, Confine: the peer's list of nodes is not this node's)
        // (and rule `joint_fanout`: by a list since this node settled, `Node::takes`)
        if !self.takes(&batch.id.log.stream) {
            ack.status = AckStatus::Unknown;
            return ack;
        }
        // (nor one an owner may have fenced before this node lost its disk: `take_fences`)
        let plain = fenced && batch.id.log.writer != OWNER;
        if plain && let Some(status) = self.plain_refused(&batch).await {
            ack.status = status;
            return ack;
        }
        ack.crc = ack_crc(batch.ident()); // the origin compares identities, not the rewritten bytes' CRC
        if self.local.orphan(&batch) {
            tracing::debug!(
                "replica of {:?}: its arena's start is trimmed here",
                batch.id
            );
            ack.status = AckStatus::Conflict;
            return ack;
        }
        // the write gate (crates/models/src/gate.rs): a fresh replicate is a new write here
        // (`gate_fresh`), refused as a client's append, unless it is one this node holds (a
        // duplicate writes nothing: the model's `Written`); a hand-off's copy is taken as
        // repair's is, waiting if it would leave the floor (`repair_floor`). Either refusal is
        // no copy (`short_is_unknown`): its sender tries again
        let len = batch.bytes.len() as u64;
        let _admitted = match fenced {
            true if self.local.store.has(&batch.id, batch.ident()) => None,
            true => match self.local.gate.admit(len) {
                Ok(a) => Some(a),
                Err(_) => {
                    ack.status = AckStatus::Unknown;
                    return ack;
                }
            },
            false => match self.local.gate.repair(len) {
                Some(a) => Some(a),
                None => {
                    ack.status = AckStatus::Unknown;
                    return ack;
                }
            },
        };
        // (before it is stored: then its epoch is its writer's newest here). Limitation: taken
        // once an epoch, so a copy this node then fails to store leaves them held, the window
        // long; release on a later copy too if replicas failing a store turn out common
        let dedup = self.local.dedup.is_some();
        let gaps = match dedup {
            true => self.local.store.stranded_by(&batch.id.log),
            false => vec![],
        };
        let stored = self.local.store_local(&batch, fenced).await;
        // the origin decided; record the ids it kept, so this node dedups too after a failover,
        // once this node holds them: ids of a batch it refused would drop a later batch's events
        // as duplicates of events it never stored (the Replication model in crates/models/src/mesh_a.rs, `Refuse`)
        if let (Ok(Local::Stored | Local::Duplicate), Some(d)) = (&stored, &self.local.dedup) {
            let d = &mut *d.lock();
            // as the origin released the ids its writer's older epochs left past their gaps
            self.local.release_stranded(d, &batch.id.log.stream, gaps);
            let ds: Vec<u64> = digests(&batch).into_iter().map(|(_, h)| h).collect();
            d.record(&batch.id.log.stream, &ds, dedup_now_s());
        }
        match stored {
            Ok(Local::Stored) => {
                self.local.count(&batch.id.log.stream, |c| {
                    c.replicated_events += batch.kept();
                    c.replicated_bytes += batch.bytes.len() as u64;
                });
                ack.status = AckStatus::Ok
            }
            Ok(Local::Duplicate) => ack.status = AckStatus::Duplicate,
            Ok(l @ (Local::Conflict(_) | Local::Expired(_))) => {
                ack.status = refused_status(&l);
                if let Local::Conflict(e) | Local::Expired(e) = &l {
                    tracing::warn!("replica refused ({:?}): {e}", ack.status);
                }
                // this node holds other bytes than a peer's: settled with its peers, not
                // hidden (`replica_learns`), unless it knows its own acknowledged
                if ack.status == AckStatus::Conflict
                    && let Some(ours) = self.local.store.get(&batch.id)
                    && !self.known_acked(&ours.id, ours.ident())
                {
                    self.local.settle_due(&ours);
                }
                return ack;
            }
            // (refused, not a conflict: the origin has nothing to yield to a majority for)
            Ok(Local::Closed(e)) => {
                tracing::debug!("replica refused: {e}");
                return ack;
            }
            Err(e) => {
                tracing::warn!("replica store failed: {e}");
                ack.status = AckStatus::Unknown;
                return ack;
            }
        }
        // (a list may have come while it waited to be stored)
        if !self.still_takes(&batch.id.log.stream) {
            ack.status = AckStatus::Unknown;
            return ack;
        }
        // the peer holds what it sent, in the incarnation its link's hello said (`Node::append`
        // writes before it fans out; RepairSkip's `from_b`): its repair need not be told of it.
        // Not a hand-off's copy: its sender gives the stream up after.
        // An origin's write that fails after its fan-out fences it (`local_failed`): it
        // restarts in another incarnation, which voids this record.
        // (0: a peer before the hello said it, whose repair a record would not help)
        if fenced && from.1 != 0 {
            self.acked_by(from.0, from.1, &batch.id, batch.end_seq());
        }
        ack.copies = 1;
        ack.nodes = vec![self.local.cfg.id];
        ack
    }

    /// `finish_local`, or the outcome the append had already (`early`: stored before it fanned
    /// out).
    async fn local_or(
        &self,
        batch: &Batch,
        submitted: Option<Queued>,
        early: Option<Local>,
    ) -> Result<Local> {
        match early {
            Some(l) => Ok(l),
            None => self.local.finish_local(batch, submitted).await,
        }
    }

    /// The identity a peer's records of what this node holds are of (`Node::acked_whole`):
    /// its incarnation, and the streams it has given up since (`hand_off`: RepairSkip's
    /// `release_renews`, a stream got back is repaired from its peers' start, and what they
    /// recorded before it was given up says nothing of it).
    pub(super) fn asker(&self) -> u64 {
        (self.local.incarnation).wrapping_add(self.gave_up.load(Ordering::Acquire))
    }

    /// What the peer last said it is (`asker`, in its inventory requests): the tag of a
    /// replicate sent to it now (`ack_carries_incarnation`: never newer than what took it).
    /// 0: not yet.
    pub(super) fn asker_of(&self, peer: u32) -> u64 {
        self.askers.lock().get(&peer).copied().unwrap_or(0)
    }

    /// `append_to`, untimed. `Duplicate`, not `Ok`, if a node it counts held the batch
    /// already (a retry).
    pub(super) async fn append_timed(
        self: &Arc<Self>,
        copies: u8,
        bytes: Bytes,
        targets: Vec<Arc<Peer>>,
    ) -> Ack {
        self.append_waiting(copies, vec![], bytes, targets, vec![])
            .await
    }

    /// `append_timed`, acknowledged once each node of `all` holds it, if it names any, in place of
    /// as many by each list (`joint`). `leaving`: nodes it goes to as well, whose copies are none of
    /// `copies`.
    pub(super) async fn append_waiting(
        self: &Arc<Self>,
        copies: u8,
        all: Vec<u32>,
        bytes: Bytes,
        targets: Vec<Arc<Peer>>,
        leaving: Vec<Arc<Peer>>,
    ) -> Ack {
        let crc = batch_ident(&bytes);
        let reject = Ack {
            status: AckStatus::Rejected,
            copies: 0,
            nodes: vec![],
            crc: ack_crc(crc),
        };
        let _permit = self.local.inflight.acquire().await; // (never closed)
        let Ok(mut batch) = Batch::parse(bytes) else {
            return reject;
        };
        // (a node that started acknowledges nothing till it looked: Placement rule
        // `restart_looks`; Unknown, which the client sends again)
        if !self.look(false).await {
            let unknown = Ack {
                status: AckStatus::Unknown,
                ..reject.clone()
            };
            return unknown;
        }
        // (accepted now: the time its every copy is logged with, here and on its peers)
        batch.accept_ms = Some(leader0_node::store::now_ms());
        // (the Placement model in crates/models/src/mesh_b.rs, Confine: a client's append reaches here through `serve`,
        // which passes it to one of the stream's nodes; this is a peer whose list of nodes
        // differs, or a caller in this process)
        let under = self.members();
        if !self.holds(&batch.id.log.stream) {
            let unknown = Ack {
                status: AckStatus::Unknown,
                ..reject.clone()
            };
            return unknown;
        }
        // (nor a plain batch of a stream an owner may have fenced before this node lost its
        // disk, or the nodes before it promised one: `knows_fence`. After the look at its list,
        // which one adopted meanwhile may have just given it the stream by)
        let plain = batch.id.log.writer != OWNER;
        if plain && let Some(status) = self.plain_refused(&batch).await {
            return Ack { status, ..reject };
        }
        // (nor under another list than it was found one of the stream's nodes by: that wait may
        // be long, and the list may have moved the stream meanwhile; the client sends it again)
        if !Arc::ptr_eq(&under, &self.members()) {
            return Ack {
                status: AckStatus::Unknown,
                ..reject
            };
        }
        if copies == 0
            || copies as usize > targets.len() + 1
            || self.local.too_large(&batch)
            || self.local.logs_full(&batch)
            || self.local.compacted_full(&batch)
        {
            return reject; // cannot possibly satisfy: no side effects yet
        }
        // (a promise on this node waits for the plain write admitted before it to become
        // durable, and a plain write after the promise sees its fence: `plain_write_gate`.
        // The gate is taken once and held through `store_local_gated`, so this path cannot
        // wait on a second read guard while a promise is queued.)
        let held = || self.local.store.has(&batch.id, batch.ident());
        let mut gate = match self
            .local
            .plain_write_gate(&batch.id.log.stream, held)
            .await
        {
            Some(g) => Some(g),
            None => return reject,
        };
        // a peer records a replicate as held here (RepairSkip's `send_held`): a batch whose
        // reserve was not new (a retry, a closed epoch, an index that did not read) is stored
        // here first, and one this node did not take is answered before any peer is sent it
        let begun = match self.local.begin_local(batch) {
            Ok((b, None)) => {
                (self.local.store_local_gated(&b, true).await).map(|l| (b, None, Some(l)))
            }
            r => r.map(|(b, s)| (b, s, None)),
        };
        let (batch, submitted, early) = match begun {
            Ok((_, _, Some(Local::Closed(e)))) => {
                tracing::debug!("append refused: {e}");
                return reject;
            }
            // other bytes under the identity here, or what the log forgot: refused to the
            // client (Conflict), so sent to no peer either. A peer that lacks the identity would
            // store the refused bytes, which repair (by frontiers) never replaces, and a reader
            // there reads them in place of the acknowledged ones (model rule `conflict_stops`,
            // `RefusedNotHeld`: mesh/MC_conflict_told; found by the Jepsen suite's `dedup`)
            Ok((_, _, Some(Local::Conflict(e) | Local::Expired(e)))) => {
                tracing::debug!("append refused: {e}");
                let conflict = Ack {
                    status: AckStatus::Conflict,
                    ..reject.clone()
                };
                return conflict;
            }
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                let ack = Ack {
                    status: AckStatus::Unknown,
                    ..reject.clone()
                };
                return ack;
            }
        };
        // (the dedup ids it claimed here: confirmed once it is acknowledged, `drop_acked_only`)
        let claims = submitted.as_ref().map_or(vec![], |q| q.claims().to_vec());
        // counted below target from before it is sent, until each peer confirms it: a peer's
        // copy that repair sees first (a reply lost to a timeout) is never missed
        if submitted.is_some() {
            self.track(&batch, targets.iter().map(|p| p.cfg.id).collect());
        }
        // (one fan-out for any number of peers: polled here until the reply, its stragglers
        // spawned after it, as `Fanout` counts them)
        // the stream's nodes by each list since this node settled too (rule `joint_fanout`):
        // their copies count toward `joint`, not toward `copies` by its list (`Confine`): no
        // domain bit
        let mut also = self.fan_also(&batch.id.log.stream, &targets);
        // (a delete's, whose record is of a stream of the nodes' own: none of `fan_also`'s)
        also.extend(leaving);
        let mut domains = vec![self.members().domain.clone()];
        domains.extend(targets.iter().map(|p| p.cfg.domain.clone()));
        let mut bits = domain_bits(&domains);
        bits.extend(also.iter().map(|_| 0));
        let (id, end) = (batch.id.clone(), batch.end_seq());
        let accept = batch.accept_ms.unwrap_or(0);
        // with write caching, the start of each peer it goes to, and its domain: what a peer
        // confirms and then loses to a power loss is no copy (`Fanout::restarted`)
        let starts: Vec<(u32, u64, u64)> = match self.local.cfg.flush_delay_ms {
            0 => vec![],
            _ => (targets.iter().chain(&also).zip(&bits[1..]))
                .map(|(p, &bit)| (p.cfg.id, bit, self.asker_of(p.cfg.id)))
                .collect(),
        };
        let mut peers: FuturesUnordered<BoxFuture<'static, (u32, u64, Result<Ack>)>> = targets
            .into_iter()
            .chain(also)
            .zip(&bits[1..])
            .map(|(p, &bit)| {
                let (node, id, bytes) = (self.clone(), id.clone(), batch.bytes.clone());
                Box::pin(async move {
                    let t = crate::clock::now();
                    let inc = node.asker_of(p.cfg.id);
                    let r = node.replicate_to(&p, &bytes, accept).await;
                    if r.as_ref().is_ok_and(|a| a.is_success()) {
                        p.replicate.observe_since(t);
                    }
                    if r.as_ref().is_ok_and(|a| a.confirms(crc, p.cfg.id)) {
                        node.acked_by(p.cfg.id, inc, &id, end);
                    }
                    (p.cfg.id, bit, r)
                }) as BoxFuture<'static, _>
            })
            .collect();
        let fanned_out = !peers.is_empty();
        let mut fan = Fanout::new(self.local.cfg.id, copies, crc);
        fan.bit = bits[0];
        let by_lists = all.is_empty();
        fan.joint = match by_lists {
            true => self.joint(&batch.id.log.stream, copies),
            false => {
                let n = all.len();
                vec![(all, n)]
            }
        };
        let (mut reply, mut tail): (Option<Ack>, _) = (None, None);
        {
            let mut local_fut = std::pin::pin!(self.local_or(&batch, submitted, early));
            let mut local_done = false;
            while !local_done || !peers.is_empty() {
                let said = tokio::select! {
                    r = &mut local_fut, if !local_done => {
                        local_done = true;
                        gate.take();
                        if let Err(e) = &r {
                            self.local_failed(fanned_out, e);
                        }
                        if matches!(r, Ok(Local::Stored)) {
                            self.local.count(&batch.id.log.stream, |c| {
                                c.appended_events += batch.kept();
                                c.appended_bytes += batch.bytes.len() as u64;
                            });
                        }
                        fan.on_local(r, bits[0])
                    }
                    Some((pid, bit, r)) = peers.next(), if !peers.is_empty() => {
                        if r.as_ref().is_ok_and(|a| a.confirms(crc, pid)) {
                            self.confirmed(&batch.id, pid);
                        }
                        fan.on_remote(pid, bit, r)
                    }
                };
                let said = said.filter(|_| reply.is_none()).and_then(|a| {
                    // (Caching rule `by_start`; a refusal stands whoever started again)
                    match a.is_success() && fan.restarted(&starts, |p| self.asker_of(p)) {
                        true => fan.try_quorum(),
                        false => Some(a),
                    }
                });
                // (acknowledged by the lists it goes by now too, by the copies left: one it took
                // since the append began counts, Placement rule `list_at_ack`. A peer's later
                // answer may meet it yet)
                let said = said.filter(|a| {
                    !(a.is_success() && by_lists)
                        || self.by_lists_now(&batch.id.log.stream, copies, &a.nodes)
                });
                if let Some(a) = said {
                    reply.get_or_insert(a);
                }
                // (a peer's Conflict with no ack yet hides it from readers at once, till the
                // ack or a majority settles it: `contest`, the model's `conflict_stops`)
                if fan.peer_conflict && !reply.as_ref().is_some_and(|r| r.is_success()) {
                    self.local.contest(&batch);
                }
                // (answered before its copies end only with room for what they hold)
                if reply.is_some() && {
                    tail = tail.or_else(|| self.tail_room(batch.bytes.len()));
                    tail.is_some()
                } {
                    break;
                }
            }
        }
        let out = reply.unwrap_or_else(|| fan.finish_unknown());
        // (acknowledged: this node keeps and serves it whatever a peer holds, the model's
        // `ack_settles`; the review of an earlier change, M3)
        let acked = out.is_success();
        if acked {
            self.acked_here(&batch.id);
            self.local.confirm(&batch.id.log.stream, &claims);
        }
        // (acknowledged after a peer's Conflict hid it: served again on the spot, `ack_settles`)
        if fan.peer_conflict && acked {
            self.local.settle(&batch.id);
        }
        if peers.is_empty() && !fan.peer_conflict {
            self.sent(&batch.id, fan.mine);
        } else {
            let node = self.clone();
            tokio::spawn(async move {
                let _tail = tail;
                while let Some((pid, bit, r)) = peers.next().await {
                    if r.as_ref().is_ok_and(|a| a.confirms(crc, pid)) {
                        node.confirmed(&batch.id, pid);
                    }
                    let _ = fan.on_remote(pid, bit, r);
                }
                node.sent(&batch.id, fan.mine);
                match (fan.peer_conflict, acked) {
                    // (acknowledged after a peer's Conflict: served again, `ack_settles`)
                    (true, true) => node.local.settle(&batch.id),
                    (true, false) => node.contested(&batch).await,
                    _ => {}
                }
            });
        }
        out
    }

    /// Whether `nodes`, which hold a batch, are `copies` of the stream's nodes (or as many as there
    /// are) by the list this node goes by now and by each since it last settled (Placement rule
    /// `list_at_ack`). The list is read before those since: one taken in between is then not
    /// counted, and its settle follows these nodes' logs after it was taken, with the batch in them.
    fn by_lists_now(&self, stream: &str, copies: u8, nodes: &[u32]) -> bool {
        let now = self.nodes_of(stream);
        let need = (copies as usize).min(now.len());
        joint_met(&[(now, need)], nodes) && joint_met(&self.joint(stream, copies), nodes)
    }

    /// This node's write of a batch failed (`e`), `sent` to its peers already: each recorded
    /// this node as holding it (`acked_by`, RepairSkip's `from_b`), and its inventory would
    /// leave the log out of this node's repair. The node fences (RepairSkip's `send_held`):
    /// it takes nothing more till it restarts, in a new incarnation, which voids the records
    /// (`reset_on_restart`). An fsync's failure fenced it already.
    pub(super) fn local_failed(&self, sent: bool, e: &anyhow::Error) {
        if sent && !self.local.is_fatal() {
            tracing::error!(
                "a write failed after its batch went to peers, which take this node for one \
                 holding it: fenced, the node must restart ({e:#})"
            );
            self.local.fence().store(true, Ordering::Release);
        }
    }

    /// Room among the bytes of copies that go on after their ack (`tail`) for a batch of `len`.
    fn tail_room(&self, len: usize) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let n = u32::try_from(len).ok()?;
        self.tail.clone().try_acquire_many_owned(n).ok()
    }

    /// The peer acknowledged the batch, sent while this node knew it at `inc` (`Acked`).
    pub(super) fn acked_by(&self, peer: u32, inc: u64, id: &BatchId, end: u64) {
        let mut g = self.acked.lock();
        let peers = g.entry(id.log.clone()).or_default();
        let i = match peers.iter().position(|(p, _)| *p == peer) {
            Some(i) => i,
            None => (peers.push((peer, Acked::default())), peers.len() - 1).1,
        };
        peers[i].1.record(inc, id.first_seq, end);
    }

    /// Drops the records of the logs whose streams left RAM (RepairSkip's `prune`): they grew
    /// by one a log ever sent or taken (~0.5 GiB a node at 1M streams, and a third of its
    /// appends' throughput: an earlier change). A dropped record only names its log again (`Hidden` holds);
    /// a dormant stream is in no page meanwhile (a page judges what was logged since).
    /// Limitation: a stream written again after it is named at each write (its record starts
    /// mid-log), as with no skip; keep a covered-to mark if revived streams cost repair.
    /// At most every `PRUNE_EVERY_MS`, and nothing to do while there are no more records than
    /// streams in RAM (a count, not a walk).
    pub(super) fn prune_acked(&self) {
        let now = crate::store::now_ms();
        let last = self.pruned_ms.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < PRUNE_EVERY_MS {
            return;
        }
        self.pruned_ms.store(now, Ordering::Relaxed);
        if self.acked.lock().len() <= self.local.store.hot_stats().hot as usize {
            return;
        }
        let hot: HashSet<String> = self.local.store.streams_in_ram().into_iter().collect();
        self.acked.lock().retain(|log, _| hot.contains(&log.stream));
    }

    /// Whether `peer`, at its boot `asker`, acknowledged every sequence of the log below `end`
    /// from the first: an inventory for it leaves the log out of the page (RepairSkip.Hidden:
    /// not one it may lack). From the first, not from what retention left here: what this node
    /// holds below `end` is then all of it.
    /// Limitation: after this node restarts its record starts mid-log, so a log is named to the
    /// peer again till its new writes; record the floor it held when the record began if that
    /// costs a pass.
    pub(super) fn acked_whole(&self, peer: u32, asker: u64, log: &LogId, end: u64) -> bool {
        // (0: a peer of a release before it says, or a batch sent before this node knew the
        // peer's boot: no boot it acknowledged in)
        asker != 0
            && (self.acked.lock().get(log)).is_some_and(|ps| {
                ps.iter()
                    .any(|(p, a)| *p == peer && a.covers(asker, 0, end))
            })
    }

    /// A new batch, sent to `peers`: below target until they confirm it.
    pub(super) fn track(&self, b: &Batch, peers: Vec<u32>) {
        if !peers.is_empty() {
            let at = (b.end_seq(), b.ident(), peers, false, false);
            let mut g = self.under.lock();
            g.entry(b.id.log.clone())
                .or_default()
                .insert(b.id.first_seq, at);
        }
    }

    /// `peer` holds the batch now.
    pub(super) fn confirmed(&self, id: &BatchId, peer: u32) {
        self.under_at(id, |at| at.2.retain(|&p| p != peer));
    }

    /// The append's attempts at the batch are over: what its peers did not confirm is sent
    /// again (`resend_unconfirmed`) if this node holds it (`mine`), and counted no more if not.
    pub(super) fn sent(&self, id: &BatchId, mine: bool) {
        self.under_at(id, |at| match mine {
            true => at.3 = true,
            false => at.2.clear(),
        });
    }

    /// Changes what is counted of a batch below target, which ends with no peer left in it.
    fn under_at(&self, id: &BatchId, change: impl FnOnce(&mut (u64, u64, Vec<u32>, bool, bool))) {
        let mut g = self.under.lock();
        let Some(m) = g.get_mut(&id.log) else {
            return;
        };
        if let Some(at) = m.get_mut(&id.first_seq) {
            change(at);
            if at.2.is_empty() {
                m.remove(&id.first_seq);
            }
        }
        if m.is_empty() {
            g.remove(&id.log);
        }
    }

    /// This node's append of `id` was acknowledged (at `copies`).
    pub(super) fn acked_here(&self, id: &BatchId) {
        if let Some(at) =
            (self.under.lock().get_mut(&id.log)).and_then(|m| m.get_mut(&id.first_seq))
        {
            at.4 = true;
        }
    }

    /// This node knows its batch `id` of identity `ident` acknowledged: its append was, and a
    /// peer has yet to confirm it (the model's `ackd`; in RAM, and once every peer confirmed it
    /// they hold it too).
    pub(super) fn known_acked(&self, id: &BatchId, ident: u64) -> bool {
        let g = self.under.lock();
        (g.get(&id.log).and_then(|m| m.get(&id.first_seq))).is_some_and(|at| at.4 && at.1 == ident)
    }

    /// The peer holds every sequence below each frontier's `contiguous`.
    pub(super) fn confirm(&self, peer: u32, theirs: &[Frontier]) {
        let mut g = self.under.lock();
        for t in theirs {
            let Some(m) = g.get_mut(&t.log) else {
                continue;
            };
            m.retain(|_, (end, _, missing, ..)| {
                if *end <= t.contiguous {
                    missing.retain(|&p| p != peer);
                }
                !missing.is_empty()
            });
            if m.is_empty() {
                g.remove(&t.log);
            }
        }
    }

    /// Sends `p` again what it has not confirmed of the appends whose attempts are over (a reply
    /// lost, a send that failed): the lowest such batch of each log, once a repair pass, at most
    /// `RESEND_BATCHES` of them and about `RESEND_BYTES`. Its ack (a duplicate's, if it holds it)
    /// clears the count and records it (RepairSkip's `resend`: a peer that took and recorded a
    /// batch leaves its log out of its inventory for this node, so no frontier of its clears it).
    /// A pass begins after the last log the pass before reached, round the logs (RepairSkip's
    /// `resend` model, rule `rotate`), and a log the peer refuses is skipped (rule
    /// `skip_refused`): one refused for good stood first in every pass, and every log after it
    /// waited (MC_repairskip_resend_stops). A batch refused for good (a closed epoch) is counted
    /// no more. A send that fails (the link is down) or that the peer cannot take now (Unknown)
    /// ends the pass to it.
    pub(super) async fn resend_unconfirmed(&self, p: &Peer) {
        // (from the first log past the last the pass before reached, round to it: `under` is in
        // log order; at most a pass's worth looked at under its lock, which appends take too)
        let after = self.resend_after.lock().get(&p.cfg.id).cloned();
        let lowest: Vec<(BatchId, u64, bool)> = {
            use std::ops::Bound::{Excluded, Unbounded};
            let g = self.under.lock();
            let start = after.as_ref().map_or(Unbounded, Excluded);
            let past = g.range::<LogId, _>((start, Unbounded));
            let upto = after.iter().flat_map(|a| g.range::<LogId, _>(..=a));
            past.chain(upto)
                .filter_map(|(log, m)| {
                    let (&first_seq, &(_, crc, _, _, acked)) =
                        m.iter().find(|(_, at)| at.3 && at.2.contains(&p.cfg.id))?;
                    let log = log.clone();
                    Some((BatchId { log, first_seq }, crc, acked))
                })
                .take(RESEND_BATCHES)
                .collect()
        };
        // (at most `RESEND_BATCHES` taken above, and about `RESEND_BYTES` sent)
        let mut bytes = 0;
        for (id, crc, acked) in lowest {
            if bytes >= RESEND_BYTES {
                break;
            }
            self.resend_after.lock().insert(p.cfg.id, id.log.clone());
            let Some(b) = self.local.store.get(&id).filter(|b| b.ident() == crc) else {
                continue; // (`forget_gone`'s)
            };
            let inc = self.asker_of(p.cfg.id);
            let (kind, body) = replicate_one(self.local.cfg.id, &b);
            let Ok(f) = self.peer_raw(p, kind, body).await else {
                return;
            };
            bytes += b.bytes.len();
            self.resent.fetch_add(1, Ordering::Relaxed);
            match parse_frame_ack(&f) {
                Ok(a) if a.confirms(crc, p.cfg.id) => {
                    self.acked_by(p.cfg.id, inc, &id, b.end_seq());
                    self.confirmed(&id, p.cfg.id);
                }
                // (the fan-out's request lost to a partition: the peer's Conflict to it, model
                // rule `resend_learns`; the pass settles it after, `settle_contested`)
                Ok(a) if a.status == AckStatus::Conflict => {
                    if !acked {
                        self.local.contest(&b);
                    }
                }
                // (refused for good: a closed epoch there, a batch it cannot take: no resend
                // will be confirmed, and counting it under target for good says nothing)
                Ok(a) if a.status == AckStatus::Rejected => self.confirmed(&id, p.cfg.id),
                // (a peer that cannot take it now, a full disk, a regrown or gated peer, takes
                // none of the rest either: the next pass)
                _ => return,
            }
        }
    }

    /// Forgets batches this node no longer holds (retention or a delete took them): no peer
    /// can confirm them now. Retention takes a log's oldest first.
    pub(super) fn forget_gone(&self) {
        let logs: Vec<LogId> = self.under.lock().keys().cloned().collect();
        for log in logs {
            loop {
                let first = self.under.lock().get(&log).and_then(|m| {
                    let (&first_seq, &(_, crc, ..)) = m.first_key_value()?;
                    Some((first_seq, crc))
                });
                let Some((first_seq, crc)) = first else {
                    break;
                };
                let id = BatchId {
                    log: log.clone(),
                    first_seq,
                };
                if self.local.store.get(&id).is_some_and(|b| b.ident() == crc) {
                    break;
                }
                let mut g = self.under.lock();
                if let Some(m) = g.get_mut(&log) {
                    m.remove(&first_seq);
                    if m.is_empty() {
                        g.remove(&log);
                    }
                }
            }
        }
    }
}

/// Whether the confirmed `nodes` meet each list's count (Placement rule `joint_ack`).
fn joint_met(joint: &[(Vec<u32>, usize)], nodes: &[u32]) -> bool {
    joint
        .iter()
        .all(|(of, need)| of.iter().filter(|id| nodes.contains(id)).count() >= *need)
}

/// One batch's replicate to a peer, with its accept time (0: none, accepted there as repair
/// takes it).
pub(super) fn replicate_one(origin: u32, b: &Batch) -> (Kind, Bytes) {
    let t = b.accept_ms.unwrap_or(0);
    let body = encode_replicate_timed(origin, [(&b.bytes, t)]);
    (Kind::ReplicateTimed, body)
}

/// Whether a peer whose identity was `was` and is `now` (`Node::asker_of`) has not started again:
/// a start's is a random number, to which the streams it gives up since are added. One not heard
/// before (0) may have.
fn same_start(was: u64, now: u64) -> bool {
    was == now || (was != 0 && now.wrapping_sub(was) < 1 << 32)
}

/// Each node's failure domain as a bit, the domains numbered as `domains` first names them: at
/// most `MAX_DOMAINS`, as a stream is on no more (`Members::new`).
fn domain_bits(domains: &[String]) -> Vec<u64> {
    let mut seen: Vec<&String> = vec![];
    let mut bit = |d| {
        let n = seen.iter().position(|e| *e == d).unwrap_or_else(|| {
            seen.push(d);
            seen.len() - 1
        });
        1 << n
    };
    domains.iter().map(&mut bit).collect()
}

/// Quorum state machine of an append's fan-out (`append_timed`): its copies counted by
/// failure domain (`domain_bits`) and by node.
struct Fanout {
    my_id: u32,
    /// This node's domain (`restarted`).
    bit: u64,
    copies: u8,
    /// The stream's nodes by each list since this node last settled, and how many of each
    /// must confirm too (Placement rule `joint_ack`: `Node::joint`).
    joint: Vec<(Vec<u32>, usize)>,
    crc: u64,
    domains: u64,
    /// The nodes that hold it, as the ack names them (`Ack::nodes`): in ascending order.
    nodes: Vec<u32>,
    mine: bool,
    /// A node that confirmed held the batch before this append (a retry): the ack says
    /// `Duplicate`, by which a gateway counts what it stored once.
    held: bool,
    peer_conflict: bool,
}

impl Fanout {
    fn new(my_id: u32, copies: u8, crc: u64) -> Self {
        Self {
            my_id,
            bit: 0,
            copies,
            joint: vec![],
            crc,
            domains: 0,
            nodes: vec![],
            mine: false,
            held: false,
            peer_conflict: false,
        }
    }

    /// Node `id`, of the domain of `dom_bit`, holds the batch.
    fn holds(&mut self, id: u32, dom_bit: u64) {
        self.domains |= dom_bit;
        if let Err(at) = self.nodes.binary_search(&id) {
            self.nodes.insert(at, id);
        }
    }

    fn on_local(&mut self, res: Result<Local>, dom_bit: u64) -> Option<Ack> {
        match res {
            Ok(l @ (Local::Stored | Local::Duplicate)) => {
                self.mine = true;
                self.held |= matches!(l, Local::Duplicate);
                self.holds(self.my_id, dom_bit);
                self.try_quorum()
            }
            Ok(l @ (Local::Conflict(_) | Local::Expired(_) | Local::Closed(_))) => {
                let status = match &l {
                    Local::Closed(_) => AckStatus::Rejected,
                    _ => AckStatus::Conflict,
                };
                if let Local::Conflict(e) | Local::Expired(e) | Local::Closed(e) = l {
                    tracing::debug!("append refused: {e}");
                }
                Some(Ack {
                    status,
                    copies: 0,
                    nodes: vec![],
                    crc: ack_crc(self.crc),
                })
            }
            Err(e) => {
                tracing::warn!("local store failed: {e}");
                None
            }
        }
    }

    fn on_remote(&mut self, pid: u32, dom_bit: u64, res: Result<Ack>) -> Option<Ack> {
        match res {
            Ok(a) if a.confirms(self.crc, pid) => {
                self.held |= a.status == AckStatus::Duplicate;
                self.holds(pid, dom_bit);
                self.try_quorum()
            }
            Ok(a) => {
                self.peer_conflict |= a.status == AckStatus::Conflict;
                tracing::debug!("peer {pid} did not confirm: {a:?}");
                None
            }
            Err(e) => {
                tracing::debug!("peer {pid} replicate failed: {e}");
                None
            }
        }
    }

    /// Counts no more what a peer confirmed that has started again since the append began, by
    /// `starts` (each peer, its domain and its start then) and its start `now`: whether any had.
    /// (Caching rule `by_start`, crates/models/src/caching_restart.rs)
    fn restarted(&mut self, starts: &[(u32, u64, u64)], now: impl Fn(u32) -> u64) -> bool {
        let again =
            |&&(p, _, was): &&(u32, u64, u64)| self.nodes.contains(&p) && !same_start(was, now(p));
        let gone: Vec<u32> = starts.iter().filter(again).map(|s| s.0).collect();
        if gone.is_empty() {
            return false;
        }
        self.nodes.retain(|id| !gone.contains(id));
        let left = starts.iter().filter(|s| self.nodes.contains(&s.0));
        self.domains = left.fold(if self.mine { self.bit } else { 0 }, |d, s| d | s.1);
        true
    }

    fn try_quorum(&self) -> Option<Ack> {
        let copies = self.domains.count_ones() as u8;
        if copies >= self.copies && self.mine && joint_met(&self.joint, &self.nodes) {
            Some(Ack {
                status: match self.held {
                    true => AckStatus::Duplicate,
                    false => AckStatus::Ok,
                },
                copies,
                nodes: self.nodes.clone(),
                crc: ack_crc(self.crc),
            })
        } else {
            None
        }
    }

    fn finish_unknown(&self) -> Ack {
        Ack {
            status: AckStatus::Unknown,
            copies: self.domains.count_ones() as u8,
            nodes: self.nodes.clone(),
            crc: ack_crc(self.crc),
        }
    }
}

/// How a replica answers a replicate its store took nothing of (`replicate`): other bytes under
/// the identity are a `Conflict`, which its sender and it settle with their peers; a batch below
/// its retention's floor (`Local::Expired`) is no copy here and nothing it holds against the
/// sender's: `Unknown`. Answered `Conflict`, the sender hid its own copy and yielded to a
/// majority the expired peers do not make (crates/models/src/mesh_a.rs, rule
/// `expired_unknown`, `MC_contested_expired_conflict`).
fn refused_status(l: &Local) -> AckStatus {
    match l {
        Local::Expired(_) => AckStatus::Unknown,
        _ => AckStatus::Conflict,
    }
}

#[cfg(test)]
mod model_fanout {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        LocalStored,
        LocalDuplicate,
        LocalConflict,
        LocalExpired,
        LocalClosed,
        LocalErr,
        Peer(usize, u8), // (its index, 0=confirm, 1=conflict, 2=other_ack, 3=err, 4..=6=bad confirm, 7=expired, 8=confirm of one it held)
    }

    /// The local write's step and one per peer (`peers` of them), in an arrival order.
    fn steps(peers: usize) -> impl Strategy<Value = Vec<Step>> {
        let local = prop_oneof![
            Just(Step::LocalStored),
            Just(Step::LocalDuplicate),
            Just(Step::LocalConflict),
            Just(Step::LocalExpired),
            Just(Step::LocalClosed),
            Just(Step::LocalErr),
        ];
        (local, prop::collection::vec(0u8..9, peers))
            .prop_map(|(l, ps)| {
                let peers = ps.into_iter().enumerate().map(|(i, k)| Step::Peer(i, k));
                std::iter::once(l).chain(peers).collect::<Vec<_>>()
            })
            .prop_shuffle()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// Why: one fan-out (`Fanout` + `domain_bits` + `joint_met`) serves every append, of
        /// any number of peers, whatever their ids. It must produce the exact same
        /// reply, early-return trigger, `mine`, and `peer_conflict` flags as a
        /// reference model that counts failure domains by name and nodes by id in sets, for
        /// every arrival order, domain layout (duplicates included), peer count (0–100), copy
        /// count and joint placement (Placement rule `joint_ack`). A peer's Ok that is not
        /// exactly its own confirm of these bytes (another crc, another node's id, more than
        /// its own) earns no copy.
        #[test]
        fn the_fanout_agrees_with_reference_model(
            (seq, doms, lists) in prop_oneof![4 => 0usize..=6, 1 => 7usize..=100].prop_flat_map(|n| (
                steps(n),
                prop::collection::vec(0u8..6, n + 1),
                prop::collection::vec((prop::collection::vec(any::<bool>(), n + 1), 0usize..=3), 0..3),
            )),
            copies in 1u8..=8,
            my_id in 0u32..100, apart in 1u32..40,
        ) {
            let names = ["d0", "d1", "d2", "d3", "d4", "d5"];
            let domains: Vec<String> = doms.iter().map(|&d| names[d as usize].to_string()).collect();
            let me_d = domains[0].as_str();
            // (this node's id first, then its peers', all distinct, above and below its own)
            let n = domains.len() as u32;
            let all: Vec<u32> = (0..n).map(|i| (my_id + i) % n.max(100) * apart).collect();
            let my_id = all[0];
            let ids = &all[1..];
            // each list since this node settled: some of the fan-out's nodes and how many of
            // them must confirm (`Node::joint`)
            let ref_lists: Vec<(HashSet<u32>, usize)> = lists
                .iter()
                .map(|(on, need)| {
                    let on: HashSet<u32> = all.iter().zip(on).filter(|p| *p.1).map(|p| *p.0).collect();
                    let need = (*need).min(on.len());
                    (on, need)
                })
                .collect();
            let ident = 0x1234_5678_9abc_def0u64;
            let crc = ack_crc(ident);

            // Reference model (sets of the domains' names and of the nodes' ids)
            let mut ref_domains: HashSet<&str> = HashSet::new();
            let mut ref_nodes: HashSet<u32> = HashSet::new();
            let mut ref_mine = false;
            let mut ref_held = false;
            let mut ref_peer_conflict = false;
            let mut ref_reply: Option<Ack> = None;
            let sorted = |s: &HashSet<u32>| s.iter().copied().collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();

            // System under test
            let bits = domain_bits(&domains);
            let b_me = bits[0];
            let mut sut = Fanout::new(my_id, copies, ident);
            sut.joint = ref_lists
                .iter()
                .map(|(on, need)| (sorted(on), *need))
                .collect();
            let mut sut_reply: Option<Ack> = None;

            for step in seq {
                match step {
                    Step::LocalStored => {
                        ref_mine = true;
                        ref_domains.insert(me_d);
                        ref_nodes.insert(my_id);
                        if let Some(r) = sut.on_local(Ok(Local::Stored), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalDuplicate => {
                        ref_mine = true;
                        ref_held = true;
                        ref_domains.insert(me_d);
                        ref_nodes.insert(my_id);
                        if let Some(r) = sut.on_local(Ok(Local::Duplicate), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalConflict => {
                        if ref_reply.is_none() {
                            ref_reply = Some(Ack { status: AckStatus::Conflict, copies: 0, nodes: vec![], crc });
                        }
                        if let Some(r) = sut.on_local(Ok(Local::Conflict("c".into())), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalExpired => {
                        if ref_reply.is_none() {
                            ref_reply = Some(Ack { status: AckStatus::Conflict, copies: 0, nodes: vec![], crc });
                        }
                        if let Some(r) = sut.on_local(Ok(Local::Expired("e".into())), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalClosed => {
                        if ref_reply.is_none() {
                            ref_reply = Some(Ack { status: AckStatus::Rejected, copies: 0, nodes: vec![], crc });
                        }
                        if let Some(r) = sut.on_local(Ok(Local::Closed("x".into())), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::LocalErr => {
                        if let Some(r) = sut.on_local(Err(anyhow!("io")), b_me) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                    Step::Peer(idx, kind) => {
                        let (pid, pdom, pbit) = (ids[idx], domains[idx + 1].as_str(), bits[idx + 1]);
                        let other = pid + 1;
                        let ok = |crc, nodes| Ok(Ack { status: AckStatus::Ok, copies: 1, nodes, crc });
                        let res = match kind {
                            0 => ok(crc, vec![pid]),
                            1 => Ok(Ack { status: AckStatus::Conflict, copies: 0, nodes: vec![], crc }),
                            2 => Ok(Ack { status: AckStatus::Unknown, copies: 0, nodes: vec![], crc }),
                            3 => Err(anyhow!("timeout")),
                            4 => ok(crc ^ 1, vec![pid]),                // another batch's crc
                            5 => ok(crc, vec![other]),                  // another node's confirm
                            6 => ok(crc, vec![pid, other]),   // more than its own
                            8 => Ok(Ack { status: AckStatus::Duplicate, copies: 1, nodes: vec![pid], crc }),
                            // its retention took the batch: it holds none, so no conflict
                            // (mesh/MC_contested_expired, rule `expired_unknown`)
                            _ => Ok(Ack { status: refused_status(&Local::Expired("e".into())), copies: 0, nodes: vec![], crc }),
                        };
                        // (only its own confirm of these bytes counts; a conflict is flagged)
                        match kind {
                            0 | 8 => {
                                ref_domains.insert(pdom);
                                ref_nodes.insert(pid);
                                ref_held |= kind == 8;
                            }
                            1 => ref_peer_conflict = true,
                            _ => {}
                        }
                        if let Some(r) = sut.on_remote(pid, pbit, res) && sut_reply.is_none() {
                            sut_reply = Some(r);
                        }
                    }
                }
                let joint_ok = ref_lists
                    .iter()
                    .all(|(on, need)| on.intersection(&ref_nodes).count() >= *need);
                if ref_domains.len() >= copies as usize
                    && ref_nodes.contains(&my_id)
                    && joint_ok
                    && ref_reply.is_none()
                {
                    ref_reply = Some(Ack {
                            // (held before by any node that confirmed by now: whoever counts
                            // what is stored counts the batch once)
                            status: if ref_held { AckStatus::Duplicate } else { AckStatus::Ok },
                            copies: ref_domains.len() as u8,
                            nodes: sorted(&ref_nodes),
                            crc,
                    });
                }
                prop_assert_eq!(&sut_reply, &ref_reply);
            }
            let ref_final = ref_reply.unwrap_or(Ack {
                    status: AckStatus::Unknown,
                    copies: ref_domains.len() as u8,
                    nodes: sorted(&ref_nodes),
                    crc,
            });
            let sut_final = sut_reply.unwrap_or_else(|| sut.finish_unknown());
            prop_assert_eq!(sut_final, ref_final);
            prop_assert_eq!(sut.mine, ref_mine);
            prop_assert_eq!(sut.peer_conflict, ref_peer_conflict);
        }
    }

    /// Why: a domain's bit is its first node's, so two nodes of one domain count as one copy,
    /// and as many domains as a stream is in fit.
    #[test]
    fn a_domain_is_one_bit_however_many_nodes_it_has() {
        let d = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(domain_bits(&d(&["a", "b", "a", "c", "b"])), [1, 2, 1, 4, 2]);
        // (as many as a stream is in, past more nodes than there are bits)
        let many: Vec<String> = (0..128).map(|i| (i / 2).to_string()).collect();
        let bits = domain_bits(&many);
        assert_eq!(
            (bits[0], bits[1], bits[126], bits[127]),
            (1, 1, 1 << 63, 1 << 63)
        );
    }

    #[test]
    fn a_node_that_confirms_twice_is_one_holder() {
        let crc = 0xdead_beef;
        let mut f = Fanout::new(1, 2, crc as u64);
        assert!(f.on_local(Ok(Local::Stored), 1).is_none());
        assert!(f.on_local(Ok(Local::Stored), 1).is_none());
        assert_eq!(f.nodes, [1]);
        assert_eq!(f.domains, 1);
        let ok = Ack {
            status: AckStatus::Ok,
            copies: 1,
            nodes: vec![2],
            crc,
        };
        let ack1 = f.on_remote(2, 2, Ok(ok.clone())).unwrap();
        let ack2 = f.on_remote(2, 2, Ok(ok)).unwrap();
        assert_eq!(ack1.nodes, [1, 2]);
        assert_eq!(ack2.nodes, [1, 2]);
        assert_eq!(f.domains, 3);
    }
}

#[cfg(test)]
#[cfg(feature = "enterprise")]
mod props {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use leader0_node::test_util::Buf;
    use tokio::io::AsyncWriteExt;

    /// Why: ack means durable, and the accepting node's own copy is one of an
    /// append's copies. The fan-out runs beside the local write (`begin_local`, then
    /// `finish_local` polled alongside the peers' replies), so peers can confirm enough copies
    /// while the local write is pending. With this node's group commit held, its peers hold
    /// the batch and confirm it, and the append still waits; once the write is durable it is
    /// acknowledged with this node among its nodes, with one peer or two (`Fanout`). This pins the append schedule step F of
    /// the design notes keeps across the split into `leader0-node` and `leader0-cluster`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(clippy::await_holding_lock)] // (the held commit is the test: the WAL thread waits)
    async fn an_append_waits_for_its_local_write_though_its_peers_confirm_first() {
        for (n, copies) in [(2u32, 1u8), (3, 2)] {
            let dir = tempfile::tempdir().unwrap();
            let mut held = vec![];
            let mut addrs = vec![];
            for _ in 0..n {
                let s = tokio::net::TcpSocket::new_v4().unwrap();
                s.set_reuseaddr(true).unwrap();
                s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                addrs.push(s.local_addr().unwrap());
                held.push(s);
            }
            let domains = ["a", "b", "c"];
            let mut nodes = vec![];
            for i in 0..n {
                let dir = dir.path().join(format!("n{i}"));
                let mut c =
                    leader0_node::test_util::single(i, domains[i as usize], dir, "tok".into());
                c.listen_tcp = Some(addrs[i as usize]);
                c.peers = (0..n)
                    .filter(|&j| j != i)
                    .map(|j| PeerConfig {
                        id: j,
                        domain: domains[j as usize].into(),
                        addr: format!("tcp://{}", addrs[j as usize]).parse().unwrap(),
                        group: None,
                    })
                    .collect();
                c.rpc_timeout_ms = 5000;
                let node = Node::open(c).await.unwrap();
                node.spawn_listeners().await.unwrap();
                nodes.push(node);
            }
            drop(held);
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 1, &[(1, &b"x"[..])]).unwrap();
            let ident = Batch::parse(bytes.clone()).unwrap().ident();
            let id = BatchId { log, first_seq: 1 };
            let targets = nodes[0].targets("s");
            assert_eq!(targets.len(), n as usize - 1);
            let commit = nodes[0].local.wal.stats.commit.lock();
            let node = nodes[0].clone();
            let ack = tokio::spawn(async move { node.append_timed(copies, bytes, targets).await });
            let confirmed = || {
                nodes[1..].iter().all(|p| p.local.store.has(&id, ident))
                    && nodes[0].under.lock().is_empty()
            };
            for _ in 0..500 {
                if confirmed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(confirmed(), "{n} nodes: the peers did not confirm");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!nodes[0].local.store.has(&id, ident));
            assert!(
                !ack.is_finished(),
                "{n} nodes: acked before the local write"
            );
            drop(commit);
            let ack = ack.await.unwrap();
            assert_eq!(ack.status, AckStatus::Ok, "{n} nodes");
            assert_eq!(ack.nodes, (0..n).collect::<Vec<_>>(), "{n} nodes");
            assert!(nodes[0].local.store.has(&id, ident));
        }
    }

    /// Why: an append acknowledged at its copies leaves its other copies to finish after the
    /// ack, each holding the batch's bytes until its peer answers or its deadline passes
    /// (`rpc::deadline`: time, and a batch's time grows with its size). Those bytes are held
    /// within `inflight_bytes` (`Node::tail`): with no room, the append waits for its copies
    /// before it is acknowledged, as it would without the early ack. Two silent peers,
    /// and one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn copies_after_the_ack_hold_their_bytes_within_inflight_bytes() {
        // peers that take the hello and never answer a replicate
        let silent = || async {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = l.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                            // (a list, as a peer answers a node that looks before its first
                            // acknowledgement)
                            if f.kind == Kind::Control
                                && let Some(r) = crate::node::tests::empty_peer_answer(&f.body)
                            {
                                let mut out = BytesMut::new();
                                Frame::new(Kind::ControlResp, f.req_id, r).encode_into(&mut out);
                                s.write_all(&out).await.unwrap();
                                continue;
                            }
                            if f.kind == Kind::Hello {
                                let body = PEER_PROTOCOL.to_le_bytes().to_vec().into();
                                let mut out = BytesMut::new();
                                Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                                s.write_all(&out).await.unwrap();
                            }
                        }
                    });
                }
            });
            at
        };
        for peers in [2u32, 1] {
            for room in [64 << 20, 16] {
                let dir = tempfile::tempdir().unwrap();
                let mut c = NodeConfig::single(0, "a", dir.path().join("n0"), "tok".into());
                c.peers = Vec::new();
                for j in 1..=peers {
                    c.peers.push(PeerConfig {
                        id: j,
                        domain: ["b", "c"][j as usize - 1].into(),
                        addr: format!("tcp://{}", silent().await).parse().unwrap(),
                        group: None,
                    });
                }
                (c.rpc_timeout_ms, c.inflight_bytes) = (1000, room);
                let node = Node::open(c).await.unwrap();
                let log = LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch: 1,
                };
                let bytes = Batch::encode(&log, 1, &[(1, &b"x"[..])]).unwrap();
                let targets = node.targets("s");
                assert_eq!(targets.len(), peers as usize);
                // (what a node on an empty disk asks and stores before its first batch is not timed)
                assert!(node.knows_fence("s").await);
                let t = crate::clock::now();
                let ack = node.append_timed(1, bytes, targets).await;
                let (took, case) = (
                    crate::clock::now() - t,
                    format!("{peers} peers, room {room}"),
                );
                assert_eq!(
                    (ack.status, &ack.nodes[..]),
                    (AckStatus::Ok, &[0][..]),
                    "{case}"
                );
                match room > 16 {
                    true => assert!(took < Duration::from_millis(500), "{case}: {took:?}"),
                    false => assert!(took >= Duration::from_millis(900), "{case}: {took:?}"),
                }
            }
        }
    }

    /// Why: a cluster node refuses a client's put that would grow a compacted stream's map
    /// past `compacted_stream_bytes_max` (finding 10) before any side effect, as the local
    /// node does: one that fits is taken, the next refused and not stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_past_a_compacted_stream_s_cap_is_refused_unstored() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", dir.path().join("n0"), "tok".into());
        c.compacted_stream_bytes_max = 7; // (a 4-byte put fits; a second, not)
        let compacted = leader0_node::node::StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), compacted);
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let put = |seq: u64, k: &[u8]| {
            Batch::encode_keyed(&log, seq, &[(seq + 1, k, &b"vvv"[..])]).unwrap()
        };
        let ack = node.append_timed(1, put(0, b"a"), vec![]).await;
        assert_eq!(ack.status, AckStatus::Ok);
        let past = put(1, b"b");
        let ident = Batch::parse(past.clone()).unwrap().ident();
        let ack = node.append_timed(1, past, vec![]).await;
        assert_eq!(ack.status, AckStatus::Rejected);
        let id = BatchId {
            log: log.clone(),
            first_seq: 1,
        };
        assert!(!node.local.store.has(&id, ident));
    }

    /// Why: an append whose peer holds other bytes under the batch's identity (its ack a
    /// Conflict) is not acknowledged as durable, and this node asks the stream's nodes which
    /// bytes a majority holds, to log theirs in place of its own (`yield_to_majority`). When
    /// none does, the conflict stays, and the node says so. A body too short to carry a CRC
    /// is refused, its ack's crc 0.
    #[test]
    fn a_peer_s_conflict_is_not_acked_and_is_yielded_to_a_majority_or_logged_unresolved() {
        let buf = Buf::default();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(buf.clone())
            .finish();
        let _sub = tracing::subscriber::set_default(sub);
        // (one thread: what the node logs is this thread's to capture)
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // a peer that answers every replicate with a Conflict, and holds nothing
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = l.local_addr().unwrap();
            let asked = Arc::new(parking_lot::Mutex::new(Vec::<Control>::new()));
            let seen = asked.clone();
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    let seen = seen.clone();
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                            let (kind, body) = match f.kind {
                                Kind::Hello => {
                                    (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec().into())
                                }
                                Kind::ReplicateTimed => {
                                    let a = Ack {
                                        status: AckStatus::Conflict,
                                        copies: 0,
                                        nodes: vec![],
                                        crc: 0,
                                    };
                                    let n = decode_replicate_timed(f.body).unwrap().1.len();
                                    (Kind::Ack, encode_acks(&vec![a; n]))
                                }
                                Kind::Control => match serde_json::from_slice(&f.body).unwrap() {
                                    // (a list, as a peer answers a node that looks before
                                    // its first acknowledgement)
                                    Control::Placement { .. } => {
                                        (Kind::ControlResp, crate::node::tests::list_answer())
                                    }
                                    Control::Fences { .. } => (
                                        Kind::ControlResp,
                                        crate::node::tests::empty_peer_answer(&f.body).unwrap(),
                                    ),
                                    c => {
                                        seen.lock().push(c);
                                        (Kind::ControlResp, Bytes::new())
                                    }
                                },
                                _ => (Kind::ControlResp, Bytes::new()),
                            };
                            let mut out = BytesMut::new();
                            Frame::new(kind, f.req_id, body).encode_into(&mut out);
                            s.write_all(&out).await.unwrap();
                        }
                    });
                }
            });
            let d = tempfile::tempdir().unwrap();
            let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![PeerConfig {
                id: 1,
                domain: "b".into(),
                addr: format!("tcp://{at}").parse().unwrap(),
                group: None,
            }];
            (c.target_copies, c.segment_size) = (2, 1 << 20);
            let node = Node::open(c).await.unwrap();
            let targets = node.members().peers.clone();
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 0, &[(0, &b"ours"[..])]).unwrap();
            let id = Batch::parse(bytes.clone()).unwrap().id;
            let ack = node.append_timed(2, bytes, targets.clone()).await;
            assert_eq!((ack.status, ack.copies), (AckStatus::Unknown, 1));
            let unresolved = || {
                buf.text()
                    .contains("unresolved: no batch is held by a majority")
            };
            for _ in 0..500 {
                if unresolved() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(unresolved(), "{}", buf.text());
            let asked = asked.lock().clone();
            assert!(
                matches!(&asked[..], [Control::Fetch { ids }] if ids == &[id]),
                "{asked:?}"
            );
            let short = node
                .append_timed(2, Bytes::from_static(b"abc"), targets)
                .await;
            let want = Ack {
                status: AckStatus::Rejected,
                copies: 0,
                nodes: vec![],
                crc: 0,
            };
            assert_eq!(short, want);
        });
    }

    /// Why: a batch an earlier attempt left hidden (a peer's Conflict and no majority to yield
    /// to: `contested`) that a retry then has acknowledged, one peer confirming and the other
    /// still holding other bytes, is served again at its ack (the model's `ack_settles`): a
    /// reader reads an acknowledged batch, and the batches after it, at once, not at the next
    /// contested pass.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hidden_batch_acked_beside_a_peer_s_conflict_is_served_again() {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![peer(1, Some(true), 0).await, peer(2, Some(false), 0).await];
        // (on all three: the peer that confirms is one of the stream's nodes)
        (c.target_copies, c.segment_size) = (3, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let bytes = Batch::encode(&log, 0, &[(0, &b"ours"[..])]).unwrap();
        // (the attempt before: its peer's Conflict hid it, and no majority answered)
        node.local.contest(&Batch::parse(bytes.clone()).unwrap());
        assert_eq!(node.local.hidden_end(&log), 0);
        let targets = node.members().peers.clone();
        assert_eq!(targets.len(), 2);
        let ack = node.append_timed(2, bytes, targets).await;
        assert_eq!(ack.status, AckStatus::Ok);
        // (the conflicting peer's answer may come after the ack: settled once it has)
        for _ in 0..500 {
            if node.local.hidden_end(&log) == u64::MAX {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            node.local.hidden_end(&log),
            u64::MAX,
            "acknowledged, still hidden"
        );
    }

    /// Why (the model's `conflict_stops`, then `ack_settles`): a peer's Conflict before the ack
    /// hides the batch from readers at once; the ack that comes after (another peer confirms)
    /// serves it again as it is answered, while a third copy is still out: a reader reads what
    /// its writer was told is stored, not once the slowest peer answers or times out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_a_conflict_hid_is_served_at_its_ack_while_a_copy_is_still_out() {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![
            peer(1, Some(false), 0).await,
            peer(2, Some(true), 300).await,
            peer(3, None, 0).await,
        ];
        (c.target_copies, c.segment_size, c.rpc_timeout_ms) = (2, 1 << 20, 20_000);
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let bytes = Batch::encode(&log, 0, &[(0, &b"ours"[..])]).unwrap();
        let targets = node.members().peers.clone();
        assert_eq!(targets.len(), 3);
        let (n, b) = (node.clone(), bytes.clone());
        let append = tokio::spawn(async move { n.append_timed(2, b, targets).await });
        for _ in 0..200 {
            if node.local.hidden_end(&log) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(node.local.hidden_end(&log), 0, "hidden at the Conflict");
        let ack = append.await.unwrap();
        assert_eq!(ack.status, AckStatus::Ok);
        assert_eq!(
            node.local.hidden_end(&log),
            u64::MAX,
            "acknowledged, still hidden while peer 3 is out"
        );
    }

    /// Why (Caching rule `by_start`, `caching_restart/MC_caching_restart_any_start`): with write
    /// caching a peer may confirm a batch, lose it to a power loss and be back, all before this
    /// node's own write is done. What it confirmed before its start is no copy: the append is
    /// acknowledged only with another peer's. A peer whose identity moved on because it gave
    /// streams up (`Node::asker`) did not start again. Without write caching nothing is lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(clippy::await_holding_lock)] // (the held commit is the test: the WAL thread waits)
    async fn what_a_peer_confirmed_before_it_started_again_is_no_copy_with_write_caching() {
        let start = 7 << 40;
        for (caching, heard, now, other, ok) in [
            (true, None, None, false, true),
            (true, Some(start), Some(start), false, true),
            (true, Some(start), Some(start + 3), false, true),
            (true, Some(start), Some(9 << 40), false, false),
            (true, None, Some(start), false, false),
            (true, Some(start), Some(9 << 40), true, true),
            (false, Some(start), Some(9 << 40), false, true),
        ] {
            let d = tempfile::tempdir().unwrap();
            let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![
                peer(1, Some(true), 0).await,
                peer(2, other.then_some(true), 0).await,
            ];
            (c.target_copies, c.segment_size, c.rpc_timeout_ms) = (3, 1 << 20, 20_000);
            c.flush_delay_ms = if caching { 60_000 } else { 0 };
            let node = Node::open(c).await.unwrap();
            node.askers.lock().extend(heard.map(|h| (1, h)));
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
            // (its own write waits: written by the callers with write caching, else by the WAL
            // thread)
            let own = (caching.then(|| node.local.wal.hold()), {
                let stats = &node.local.wal.stats;
                (!caching).then(|| stats.commit.lock())
            });
            let n = node.clone();
            let append = tokio::spawn(async move { n.append(2, bytes).await });
            let want = 1 + other as usize;
            let confirmed = || node.acked.lock().get(&log).map_or(0, |peers| peers.len()) == want;
            for _ in 0..20_000 {
                if confirmed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(confirmed(), "the peers did not confirm");
            node.askers.lock().extend(now.map(|h| (1, h)));
            drop(own);
            let ack = append.await.unwrap();
            let status = match ok {
                true => AckStatus::Ok,
                false => AckStatus::Unknown,
            };
            let case = (caching, heard, now, other);
            assert_eq!(ack.status, status, "{case:?}: {ack:?}");
            let lost = caching && now.is_some_and(|n| heard.is_none_or(|h| n - h > 3));
            assert_eq!(ack.nodes.contains(&1), !lost, "{case:?}: {ack:?}");
        }
    }

    /// Why (Caching rule `by_start` and Placement rule `list_at_ack` in one append): the lists its
    /// node goes by at the ack count the copies left once a peer that started again counts no
    /// more. By the copies before, the peer that lost the batch would stand for the new list.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(clippy::await_holding_lock)] // (the held write is the test)
    async fn the_lists_at_the_ack_count_no_copy_of_a_peer_that_started_again() {
        for (again, ok) in [(false, true), (true, false)] {
            let d = tempfile::tempdir().unwrap();
            let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![peer(1, Some(true), 0).await, peer(2, Some(true), 0).await];
            (c.target_copies, c.segment_size, c.rpc_timeout_ms) = (3, 1 << 20, 2000);
            c.flush_delay_ms = 60_000;
            let node = Node::open(c).await.unwrap();
            node.askers.lock().insert(1, 7 << 40);
            let third = peer(3, None, 0).await;
            let mut list = node.members().nodes.clone();
            list.retain(|m| m.id != 2);
            list.push(Member {
                id: 3,
                domain: third.domain,
                addr: third.addr.to_string(),
                group: None,
            });
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
            let own = node.local.wal.hold();
            let n = node.clone();
            let append = tokio::spawn(async move { n.append(2, bytes).await });
            let confirmed = || node.acked.lock().get(&log).map_or(0, |peers| peers.len()) == 2;
            for _ in 0..2000 {
                if confirmed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(confirmed(), "the peers did not confirm");
            // (peers 1 and 2 hold it: {0, 1, 3} has two copies while peer 1 has its own)
            assert!(node.adopt(1, list).await.unwrap());
            if again {
                node.askers.lock().insert(1, 9 << 40);
            }
            drop(own);
            let ack = append.await.unwrap();
            let want = match ok {
                true => AckStatus::Ok,
                false => AckStatus::Unknown,
            };
            assert_eq!(ack.status, want, "peer 1 started again: {again}: {ack:?}");
        }
    }

    /// Why (Caching rule `by_start`): a peer's identity moves on by one for each stream it gives
    /// up, and is another number altogether once it starts again.
    #[test]
    fn a_peer_s_start_is_told_from_the_streams_it_gave_up() {
        let start = 7 << 40;
        for (was, now, same) in [
            (start, start, true),
            (start, start + 1, true),
            (start, start + (1 << 32) - 1, true),
            (start, start + (1 << 32), false),
            (start, start - 1, false),
            (u64::MAX, 0, true),
            (0, 0, true),
            (0, 1, false),
        ] {
            assert_eq!(same_start(was, now), same, "{was} {now}");
        }
    }

    /// Why (Caching rule `by_start`): once a peer that started again counts no more, the domains
    /// are of those left, two in one domain counted once.
    #[test]
    fn the_domains_left_are_those_of_the_nodes_that_did_not_start_again() {
        let starts = [(1, 0b10, 5), (2, 0b10, 5), (3, 0b100, 5)];
        for (gone, nodes, domains) in [
            (0, vec![0, 1, 2, 3], 0b111u64),
            (1, vec![0, 2, 3], 0b111),
            (2, vec![0, 1, 3], 0b111),
            (3, vec![0, 1, 2], 0b11),
        ] {
            let mut f = Fanout::new(0, 2, 0);
            (f.bit, f.mine) = (1, true);
            f.holds(0, 1);
            starts.iter().for_each(|s| f.holds(s.0, s.1));
            let any = f.restarted(&starts, |p| if p == gone { 9 << 40 } else { 5 });
            assert_eq!(any, gone != 0);
            assert_eq!((&f.nodes, f.domains), (&nodes, domains), "{gone}");
        }
    }

    /// Why (Placement rule `list_at_ack`, `mesh/MC_move_in_flight`): a reader goes by any list of
    /// nodes in force once the append is acknowledged. An append in flight as its node takes lists
    /// is acknowledged only once `copies` of the stream's nodes by each of them hold it too, as by
    /// the one it began with. Against a reference that counts the nodes that confirmed by each
    /// list: whichever peers confirm, no list taken meanwhile, one, or two (the second of which it
    /// meets, not the first).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_append_in_flight_as_its_node_takes_a_list_counts_by_that_list_too() {
        let cases: [(_, &[[u32; 3]]); 5] = [
            (None, &[[1, 2, 3]]),
            (Some(true), &[[1, 2, 3]]),
            (None, &[]),
            (None, &[[0, 1, 3]]),
            (None, &[[1, 2, 3], [0, 1, 3]]),
        ];
        for (second, taken) in cases {
            let peers = vec![peer(1, Some(true), 0).await, peer(2, second, 0).await];
            let mut holds = BTreeSet::from([0, 1]);
            holds.extend(second.map(|_| 2));
            let to: Vec<&[u32]> = taken.iter().map(|l| &l[..]).collect();
            let ack = append_as_lists_are_taken("s", 3, peers, holds.len() - 1, &to).await;
            let on = |l: &[u32; 3]| l.iter().filter(|id| holds.contains(id)).count() >= 2;
            let want = match on(&[0, 1, 2]) && taken.iter().all(on) {
                true => AckStatus::Ok,
                false => AckStatus::Unknown,
            };
            assert_eq!(
                ack.status, want,
                "held on {holds:?}, taken {taken:?}: {ack:?}"
            );
        }
    }

    /// Why: a stream of the nodes' own (a consumer's positions) is on every node, and a record of
    /// it goes to one peer a domain, not to nodes its name places. Any `copies` nodes of a list
    /// are enough by it, whatever the name: one in flight as its node takes a list is
    /// acknowledged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_record_of_the_nodes_own_in_flight_as_a_list_is_taken_is_acknowledged() {
        for i in 0..6 {
            let mut peers = vec![];
            for id in 1..4 {
                peers.push(peer(id, Some(true), 0).await);
            }
            let stream = format!("__own{i}");
            let ack = append_as_lists_are_taken(&stream, 2, peers, 1, &[&[0, 1, 2]]).await;
            assert_eq!(ack.status, AckStatus::Ok, "{stream}: {ack:?}");
        }
    }

    /// Node 0's append of a batch of `stream` at two copies, on a list of it and `peers` at
    /// `target`; once `confirm` of them confirmed it, and before its own write is durable, the
    /// node takes each list of `taken` (node 3, if no peer yet, answers nothing).
    #[allow(clippy::await_holding_lock)] // (the held commit is the test: the WAL thread waits)
    async fn append_as_lists_are_taken(
        stream: &str,
        target: u8,
        peers: Vec<PeerConfig>,
        confirm: usize,
        taken: &[&[u32]],
    ) -> Ack {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = peers;
        (c.target_copies, c.segment_size, c.rpc_timeout_ms) = (target, 1 << 20, 2000);
        let node = Node::open(c).await.unwrap();
        let mut all = node.members().nodes.clone();
        if all.len() < 4 {
            let third = peer(3, None, 0).await;
            all.push(Member {
                id: 3,
                domain: third.domain,
                addr: third.addr.to_string(),
                group: None,
            });
        }
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let bytes = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        let commit = node.local.wal.stats.commit.lock();
        let n = node.clone();
        let append = tokio::spawn(async move { n.append(2, bytes).await });
        let confirmed = || node.acked.lock().get(&log).map_or(0, |peers| peers.len()) == confirm;
        for _ in 0..200 {
            if confirmed() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(confirmed(), "the peers did not confirm");
        for (v, ids) in (1..).zip(taken) {
            let on = all.iter().filter(|m| ids.contains(&m.id)).cloned();
            assert!(node.adopt(v, on.collect()).await.unwrap());
        }
        drop(commit);
        append.await.unwrap()
    }

    /// A peer that answers every replicate `ok` (Ok, or Conflict), after `delay_ms`; `None`:
    /// never (it takes the hello alone).
    async fn peer(id: u32, ok: Option<bool>, delay_ms: u64) -> PeerConfig {
        {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = l.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                            // (a list, as a peer answers a node that looks before its first
                            // acknowledgement)
                            if f.kind == Kind::Control
                                && let Some(r) = crate::node::tests::empty_peer_answer(&f.body)
                            {
                                let mut out = BytesMut::new();
                                Frame::new(Kind::ControlResp, f.req_id, r).encode_into(&mut out);
                                s.write_all(&out).await.unwrap();
                                continue;
                            }
                            let body = match (f.kind, ok) {
                                (Kind::Hello, _) => PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                                (Kind::ReplicateTimed, None) => continue,
                                (Kind::ReplicateTimed, Some(ok)) => {
                                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                    let (_, bs) = decode_replicate_timed(f.body).unwrap();
                                    let acks: Vec<Ack> = bs
                                        .into_iter()
                                        .map(|(_, b)| Ack {
                                            status: match ok {
                                                true => AckStatus::Ok,
                                                false => AckStatus::Conflict,
                                            },
                                            copies: ok as u8,
                                            nodes: if ok { vec![id] } else { vec![] },
                                            crc: ack_crc(Batch::parse(b).unwrap().ident()),
                                        })
                                        .collect();
                                    encode_acks(&acks)
                                }
                                _ => Bytes::new(),
                            };
                            let mut out = BytesMut::new();
                            Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                            s.write_all(&out).await.unwrap();
                        }
                    });
                }
            });
            PeerConfig {
                id,
                domain: ["", "b", "c", "d"][id as usize].into(),
                addr: format!("tcp://{at}").parse().unwrap(),
                group: None,
            }
        }
    }
}
