//! A contest settled by evidence (the Replication model's `ack_shown` and `firsthand_votes`,
//! crates/models/src/mesh_a.rs): what a node knows acknowledged it keeps and tells the peers
//! holding it, a peer's bytes shown acknowledged win, and a majority counts only copies that
//! vote. A node whose disk was lost takes nothing till it caught up with its peers, and its
//! copies of batches accepted before then never vote.

use super::*;

/// The marks a peer is told at most in one `Control::Acked` (`Node::flush_tells`): the rest
/// wait for the next pass.
const TELL_BATCHES: usize = 4096;

/// The marks a peer waits to be told at most: past it a mark is not queued (the peer, down
/// for long, is told none of them; its copies settle by a majority of copies that vote).
const TELL_QUEUE: usize = 1 << 16;

impl<T: Tenancy> NodeOf<T> {
    /// This node's disk was lost and it has not caught up with its peers since (the model's
    /// `regrown`): it takes no client append and no replicate (Unknown), so no
    /// acknowledgement is built of its copies.
    pub(crate) fn regrown(&self) -> bool {
        self.votes_since.load(Ordering::Acquire) == u64::MAX
    }

    /// Whether a copy here of a batch accepted at `accept_ms` votes toward a majority and may
    /// confirm a replicate (rule `firsthand_votes`): not one of a batch accepted before this
    /// node, its disk lost, caught up.
    pub(crate) fn votes_ms(&self, accept_ms: Option<u64>) -> bool {
        match self.votes_since.load(Ordering::Acquire) {
            0 => true,
            u64::MAX => false,
            since => accept_ms.unwrap_or(0) >= since,
        }
    }

    /// `votes_ms` of the batch `id` this node holds.
    pub(crate) fn votes(&self, id: &BatchId) -> bool {
        match self.votes_since.load(Ordering::Acquire) {
            0 => true,
            u64::MAX => false,
            _ => self.votes_ms(self.local.store.time_of_batch(id)),
        }
    }

    fn set_votes_since(&self, ms: u64) {
        match self.local.store.db().set_votes_since(ms) {
            Ok(()) => self.votes_since.store(ms, Ordering::Release),
            // (not recorded: as it was, which a later pass tries again)
            Err(e) => tracing::error!("recording since when this node's copies vote: {e}"),
        }
    }

    /// Asks peer `p`, if this node opened an empty disk and has not asked it yet, how far it
    /// followed this node's log (`Control::Followed`): further than the log goes now, the disk
    /// was lost, and the node is regrown till it catches up (`caught_up`).
    /// Limitation: a peer whose repair followed this node's new log before it was asked
    /// answers that; spec/README.md, Not verified.
    pub(super) async fn decide_regrown(&self, p: &Peer) {
        if !self.undecided.lock().contains(&p.cfg.id) {
            return;
        }
        let Ok(f) = self.peer_control(p, &Control::Followed).await else {
            return; // (asked again at the next pass)
        };
        // (answered: a peer of a release before it answers an error, and says nothing)
        self.undecided.lock().retain(|&x| x != p.cfg.id);
        if let Ok(ControlResp::Followed { next }) = ControlResp::decode(&f.body)
            && next > self.local.store.durable_len()
            && !self.regrown()
        {
            tracing::warn!(
                "node {} followed this node's log to {next}, past its end: this node's disk was \
                 lost; it takes no write till it caught up with its peers, and its copies of \
                 what was written before never count toward a majority",
                p.cfg.id
            );
            self.set_votes_since(u64::MAX);
        }
    }

    /// A repair pass followed a majority of the nodes, itself counted, to their ends: a node
    /// whose disk was lost has caught up (the model's `CaughtUp`). Its copies of batches
    /// accepted from now on vote.
    pub(super) fn caught_up(&self) {
        if self.regrown() {
            tracing::warn!("this node caught up with its peers: it takes writes again");
            self.set_votes_since(crate::store::now_ms().max(1));
        }
    }

    /// The batch `id` of identity `ident` was acknowledged here: marked (`Store::mark_acked`)
    /// and queued to tell `peers` (the model's `Tell`, `flush_tells`).
    pub(super) fn tell_acked(&self, id: &BatchId, ident: u64, peers: &[u32]) {
        self.local.store.mark_acked(id, ident);
        let mut g = self.tell.lock();
        for &p in peers {
            let q = g.entry(p).or_default();
            if q.1 >= TELL_QUEUE {
                continue;
            }
            q.0.entry(id.log.clone())
                .or_default()
                .push((id.first_seq, ident));
            q.1 += 1;
        }
    }

    /// Tells `p` what it waits to be told was acknowledged (`Control::Acked`), at most
    /// `TELL_BATCHES` of it. What a send that failed took is queued again; a peer that refuses
    /// the request (a version before it) is told none of it.
    pub(super) async fn flush_tells(&self, p: &Peer) {
        let marks = {
            let mut g = self.tell.lock();
            let Some(q) = g.get_mut(&p.cfg.id) else {
                return;
            };
            let mut out = vec![];
            let mut n = 0;
            while n < TELL_BATCHES {
                let Some(log) = q.0.keys().next().cloned() else {
                    break;
                };
                let v = q.0.get_mut(&log).expect("a key it holds");
                let take = v.len().min(TELL_BATCHES - n);
                let rest = v.split_off(take);
                let taken = std::mem::replace(v, rest);
                if v.is_empty() {
                    q.0.remove(&log);
                }
                n += taken.len();
                out.push((log, taken));
            }
            q.1 -= n;
            if q.0.is_empty() {
                g.remove(&p.cfg.id);
            }
            out
        };
        if marks.is_empty() {
            return;
        }
        let ask = Control::Acked { marks };
        match self.peer_control(p, &ask).await {
            Ok(_) => {}
            Err(e) => {
                tracing::debug!("telling peer {} what was acknowledged: {e:#}", p.cfg.id);
                let Control::Acked { marks } = ask else {
                    unreachable!()
                };
                for (log, batches) in marks {
                    for (first_seq, ident) in batches {
                        let id = BatchId {
                            log: log.clone(),
                            first_seq,
                        };
                        self.tell_acked(&id, ident, &[p.cfg.id]);
                    }
                }
            }
        }
    }

    /// A peer's `Control::Acked`: each batch this node holds with that identity is marked, and
    /// a contest of it here is over (a replica knows it acknowledged now).
    pub(super) fn on_acked(&self, marks: Vec<(LogId, Vec<(u64, u64)>)>) -> u64 {
        let mut marked = 0;
        for (log, batches) in marks {
            for (first_seq, ident) in batches {
                let id = BatchId {
                    log: log.clone(),
                    first_seq,
                };
                if self.local.store.mark_acked(&id, ident) {
                    marked += 1;
                    self.local.settle_marked(&id);
                }
            }
        }
        marked
    }

    /// What this node holds under `id`: its identity, whether it marks it acknowledged, and
    /// whether its copy votes (`Control::Held`).
    pub(super) fn held(&self, id: &BatchId) -> Option<(u64, bool, bool)> {
        let b = self.local.store.get(id)?;
        let i = b.ident();
        Some((i, self.local.store.marked_acked(id, i), self.votes(id)))
    }

    /// A peer holds other bytes than `ours` under its identity (this node was down while they
    /// were acknowledged, then a writer reused the identity here). Settled by evidence (the
    /// Replication model's `winner`): bytes this node marks acknowledged it keeps; else bytes a
    /// peer shows acknowledged win; else those a strict majority of the stream's nodes hold in
    /// copies that vote (`votes`), its own counted. Two contents shown acknowledged are both
    /// kept and counted (`leader0_contested_acked`); with no majority the batch stays
    /// contested, hidden from readers, and is tried again each pass.
    pub(super) async fn settle_by_evidence(&self, ours: &Batch) -> Result<()> {
        let (id, ident) = (&ours.id, ours.ident());
        let peers = self.holders(&id.log.stream);
        // (a node off the stream's list, its batches not handed off yet, is none of its
        // nodes: it counted itself, and two of three were no majority of four, the review of
        // an earlier change, L3)
        let mine = self.holds(&id.log.stream);
        let ask = Control::Held { id: id.clone() };
        let mut said: Vec<(&Arc<Peer>, u64, bool, bool)> = vec![];
        for p in &peers {
            if let Ok(f) = self.peer_control(p, &ask).await
                && let Ok(ControlResp::Held {
                    held: Some((i, acked, votes)),
                }) = ControlResp::decode(&f.body)
            {
                said.push((p, i, acked, votes));
            }
        }
        // (a peer that marks these bytes acknowledged says they were: this node keeps them)
        let mut marked = self.local.store.marked_acked(id, ident);
        if !marked && said.iter().any(|x| x.1 == ident && x.2) {
            marked = self.local.store.mark_acked(id, ident);
        }
        let mut shown: Vec<u64> = (said.iter())
            .filter(|x| x.2 && x.1 != ident)
            .map(|x| x.1)
            .collect();
        shown.sort_unstable();
        shown.dedup();
        if marked {
            let mut twice = self.acked_twice.lock();
            match shown.is_empty() {
                true => twice.remove(id),
                false => twice.insert(id.clone()),
            };
            return Ok(());
        }
        let n = peers.len() + usize::from(mine);
        let (winner, was_shown) = match shown.as_slice() {
            [w] => (*w, true),
            [] => {
                let mut votes: Vec<u64> = said.iter().filter(|x| x.3).map(|x| x.1).collect();
                // its own copy counts: the majority's bytes may be this node's, which settles
                // it (the model's `own_majority`)
                if mine && self.votes(id) {
                    votes.push(ident);
                }
                let count = |v: u64| votes.iter().filter(|&&x| x == v).count();
                let Some(&w) = votes.iter().find(|&&v| 2 * count(v) > n) else {
                    bail!("no batch is held by a majority of {n} nodes in copies that vote");
                };
                (w, false)
            }
            more => bail!("peers show {} contents acknowledged under it", more.len()),
        };
        if winner == ident {
            return Ok(());
        }
        let fetch = Control::Fetch {
            ids: vec![id.clone()],
        };
        for (p, ..) in said.iter().filter(|x| x.1 == winner) {
            let Ok(f) = self.peer_control(p, &fetch).await else {
                continue;
            };
            if f.kind != Kind::Batches || f.body.len() <= 4 {
                continue;
            }
            let theirs = Batch::parse(f.body.slice(4..))?;
            if theirs.ident() != winner {
                continue;
            }
            self.local.replace_with(&theirs).await?;
            // (bytes shown acknowledged: this node knows it now, `ack_shown`)
            if was_shown {
                self.local.store.mark_acked(id, winner);
            }
            tracing::warn!(
                "{id:?}: replaced bytes not acknowledged with those {}",
                match was_shown {
                    true => "a peer shows acknowledged",
                    false => "a majority holds",
                }
            );
            return Ok(());
        }
        bail!("no peer holding the bytes that win gave them")
    }
}

/// Whether repair compares the digests of range `r` of a log (RepairSkip's `digest`, rule
/// `above_floors`): wholly above both nodes' floors (retention takes a log at different
/// moments on each node: below, honest copies differ), and held whole by both: below both
/// contiguous ends, or the log held whole to the same end on both.
pub(super) fn compared_range(
    r: u64,
    floors: (u64, u64),
    mine: &Frontier,
    theirs: &Frontier,
) -> bool {
    let (lo, hi) = (
        r.saturating_mul(DIGEST_RANGE),
        (r + 1).saturating_mul(DIGEST_RANGE),
    );
    let whole = |f: &Frontier| f.contiguous == f.high;
    lo >= floors.0.max(floors.1)
        && (hi <= mine.contiguous.min(theirs.contiguous)
            || (whole(mine) && whole(theirs) && mine.high == theirs.high))
}

/// A peer's refusal of an inventory of format 2 (a release before the digests).
pub(super) fn is_old_inventory(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains(&format!("answers in format {INVENTORY_FORMAT_FRONTIERS}"))
}

impl<T: Tenancy> NodeOf<T> {
    /// A peer holds the batch `id` with identity `theirs` (a repair fetch's Conflict, a range's
    /// identities): if this node holds other bytes there and does not know them acknowledged,
    /// they are contested (hidden; `settle_contested` settles them by evidence), as a
    /// fan-out's Conflict makes them (the model's `learn`).
    pub(super) fn learn_other(&self, id: &BatchId, theirs: u64) {
        if let Some(ours) = self.local.store.get(id)
            && ours.ident() != theirs
            && !self.known_acked(id, ours.ident())
        {
            self.local.contest(&ours);
        }
    }

    /// Repair compares contents (the model's `repair_compares`): for each log of the peer's
    /// inventory, each range whose digests it can compare (`compared_range`) and that differ
    /// here, the peer is asked the range's identities (`Control::Idents`), and each batch held
    /// here under another identity is learned (`learn_other`).
    pub(super) async fn compare_digests(
        &self,
        p: &Peer,
        digests: impl Iterator<Item = (Frontier, LogDigest)>,
    ) -> Result<()> {
        for (theirs, d) in digests {
            if !self.holds(&theirs.log.stream) || d.ranges.is_empty() {
                continue;
            }
            let mine = self.local.store.frontier(&theirs.log);
            let ranges: Vec<u64> = d.ranges.iter().map(|x| x.0).collect();
            let ours =
                (self.local.store.digests(&theirs.log, &ranges)).map_err(anyhow::Error::msg)?;
            let floors = (ours.floor, d.floor);
            for (&(r, x), &(_, y)) in std::iter::zip(&d.ranges, &ours.ranges) {
                if x == y || !compared_range(r, floors, &mine, &theirs) {
                    continue;
                }
                let lo = r * DIGEST_RANGE;
                let ask = Control::Idents {
                    log: theirs.log.clone(),
                    from: lo,
                    to: lo + DIGEST_RANGE,
                };
                let f = self.peer_control(p, &ask).await?;
                let Ok(ControlResp::Idents { batches }) = ControlResp::decode(&f.body) else {
                    bail!("peer {} answered no identities", p.cfg.id);
                };
                let log = &theirs.log;
                for (first_seq, ident) in batches {
                    let id = BatchId {
                        log: log.clone(),
                        first_seq,
                    };
                    self.learn_other(&id, ident);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod props_digest {
    use super::*;
    use proptest::prelude::*;

    fn frontier(contiguous: u64, high: u64) -> Frontier {
        Frontier {
            log: LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            },
            contiguous,
            high: high.max(contiguous),
        }
    }

    proptest! {
        /// Why (RepairSkip's MC_repairskip_digest_below_floor): retention takes a log at
        /// different moments on each node, so a range not wholly above both floors differs
        /// between honest copies and is never compared; one both hold whole is.
        #[test]
        fn a_range_is_compared_only_above_both_floors_and_held_whole_by_both(
            r in 0u64..8, fa in 0u64..9000, fb in 0u64..9000,
            (ca, ha) in (0u64..9000, 0u64..9000), (cb, hb) in (0u64..9000, 0u64..9000),
        ) {
            let (a, b) = (frontier(ca, ha), frontier(cb, hb));
            let lo = r * DIGEST_RANGE;
            let hi = lo + DIGEST_RANGE;
            let yes = compared_range(r, (fa, fb), &a, &b);
            if yes {
                prop_assert!(lo >= fa.max(fb), "below a floor");
                prop_assert!(hi <= a.contiguous.min(b.contiguous) || a == b && a.contiguous == a.high);
            }
            if lo >= fa.max(fb) && hi <= ca.min(cb) {
                prop_assert!(yes);
            }
            let whole = frontier(ha, ha);
            prop_assert_eq!(compared_range(r, (fa, fb), &whole, &whole), lo >= fa.max(fb));
        }
    }

    /// Why: a node of the release before the digests refuses an inventory of format 2 with
    /// these words, and is then asked for format 1; any other error is the pass's.
    #[test]
    fn an_old_peer_s_refusal_of_format_2_is_told_from_other_errors() {
        let old = anyhow!("an inventory asked for in format 2: this node answers in format 1");
        assert!(is_old_inventory(&old.context("peer 1")));
        assert!(!is_old_inventory(&anyhow!("peer 1 marked down")));
    }
}
