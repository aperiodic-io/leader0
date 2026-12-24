//! The fences of a node that started with nothing: a node that promised a stream's owner to take
//! no more of its plain writers' batches (`Copy::fence`), lost its disk and came back forgot the
//! promise, and acknowledged such a batch beside the owner (crates/models/src/owned_writer.rs,
//! `MC_owned_writer_wiped_promised_unasked`). It asks its peers for theirs first (rule
//! `empty_asks`): a claim was promised by every one of the stream's nodes. And those of a stream a
//! list of nodes gave the node, which knows nothing of the claims the nodes before it promised
//! (crates/models/src/owned_config.rs, `MC_owned_config_plain_gained_takes`).

use super::*;

/// Records a node looks at for a page of `Control::Fences`.
const FENCES_PAGE: u32 = 4096;

/// How long a plain writer's batch waits for the earlier nodes of a stream new to this one
/// (`hears_unclaimed`): one that hangs holds up each batch of the stream till it settled, and the
/// room of the node's other appends with it (`inflight`).
const ASK_WAIT: Duration = Duration::from_secs(1);

/// Fences the node stores at once: they share the copies' group commits.
const FENCES_AT_ONCE: usize = 256;

/// The fence a node that lost its own takes of a stream, from what the stream's other nodes
/// that answered hold (`heard`, a node with none as 0; `all`: each of them answered). The owner's
/// whose log one took, past which nobody was shown to own the stream. With no such log, a claim
/// owns the stream only once every node promised it: the lowest fence is the newest that may,
/// and none is if a node holds none. While one has not answered, what the others say is no word
/// of it, and any fence heard is taken.
fn fence_of(heard: &[Fence], all: bool) -> u64 {
    let owner = heard.iter().map(|f| f.owner).max().unwrap_or(0);
    let fences = heard.iter().map(|f| f.fence);
    match (owner, all) {
        (0, true) => fences.min().unwrap_or(0),
        (0, false) => fences.filter(|&f| f > 0).min().unwrap_or(0),
        (owner, _) => owner,
    }
}

/// Whether a node that goes by `list` (its `Members::key`) goes by the list `by` or a newer one.
/// Two lists of one version are the configs' of two nodes, or two operators'.
fn goes_by(list: (u64, u64), by: (u64, u64)) -> bool {
    list == by || list.0 > by.0
}

/// The newest claim that may own a stream no owner's log is held of, by a list of its nodes `on`,
/// from the fences of those that answered (`heard`, a node with none as 0): each of them promised
/// it, and one that did not answer may have (OwnedConfig `could_own`). None if none may, or none
/// of them answered.
fn newest_claim(on: &[u32], heard: &BTreeMap<u32, u64>) -> Option<u64> {
    let fence = on.iter().filter_map(|id| heard.get(id).copied()).min();
    fence.filter(|&f| f > 0)
}

/// What an epoch promised or owned says of the stream there is now, which was deleted below
/// `floor`: one of a deleted generation is none (0).
pub(super) fn since_delete(epoch: u64, floor: u64) -> u64 {
    if epoch < floor { 0 } else { epoch }
}

/// What a fence says of the stream there is now (`since_delete`): a fence of none is left out.
fn live(mut f: Fence, floor: u64) -> Option<Fence> {
    f.owner = since_delete(f.owner, floor);
    f.fence = since_delete(f.fence, floor);
    (f.fence > 0).then_some(f)
}

/// The streams a node heard are unclaimed (`hears_unclaimed`), and the list it asked by: another
/// list's answers are its own.
pub(super) type Unclaimed<M> = (Weak<M>, HashSet<String>);

fn heard_by<M>(of: &Unclaimed<M>, list: &Arc<M>, stream: &str) -> bool {
    std::ptr::eq(of.0.as_ptr(), Arc::as_ptr(list)) && of.1.contains(stream)
}

fn hear_by<M>(of: &mut Unclaimed<M>, list: &Arc<M>, stream: &str) {
    if !std::ptr::eq(of.0.as_ptr(), Arc::as_ptr(list)) {
        *of = (Arc::downgrade(list), HashSet::new());
    }
    of.1.insert(stream.into());
}

/// The peers whose fences a node took, each with the nodes its lists since it settled name.
pub(super) type Heard = BTreeMap<u32, Vec<u32>>;

impl<T: Tenancy> NodeOf<T> {
    /// A page of this node's fences (`Control::Fences`), those of a deleted stream left out.
    pub(super) fn fences(&self, after: &str, max: u32) -> Result<ControlResp> {
        let max = max.clamp(1, FENCES_PAGE) as usize;
        // (in this order, the other way round of `adopt_list` and of settling: a list that came
        // since is said by its key or by the nodes of the one before, and what a node took
        // as it settled is in the page)
        let list = self.members().key;
        let since = self.since_nodes();
        let (fences, next) = self.local.owned.fences_page(after, max)?;
        let fences = (fences.into_iter())
            .filter_map(|f| {
                let floor = self.local.store.floor(&f.stream);
                live(f, floor)
            })
            .collect();
        Ok(ControlResp::Fences {
            fences,
            since,
            list,
            next,
        })
    }

    /// The nodes of the lists it went by since it last settled.
    fn since_nodes(&self) -> Vec<u32> {
        let since = self.since.lock();
        let ids = since.iter().flat_map(|l| l.nodes.iter().map(|n| n.id));
        ids.collect::<BTreeSet<u32>>().into_iter().collect()
    }

    /// Whether the node knows if an owner fenced `stream`: it never lost its disk, holds a fence
    /// of it, or took those of one of the stream's other nodes since (or the stream has none, by
    /// this list or one since the node settled): one that settled, or every node that may hold
    /// one (`all_heard`).
    fn fence_known(&self, stream: &str) -> bool {
        if !self.unfenced.load(Ordering::Acquire) || self.local.plain_write_refused(stream) {
            return true;
        }
        let others = self.holders(stream);
        let from = self.fences_from();
        let settled = |p: &Arc<Peer>| from.get(&p.cfg.id).is_some_and(|since| since.is_empty());
        let me = self.local.cfg.id;
        let before =
            |l: &Listed| (placed_by(stream, &l.nodes, &l.rules).iter()).any(|&id| id != me);
        let alone = others.is_empty() && !self.since.lock().iter().any(before);
        alone || others.iter().any(settled) || self.all_heard(&from)
    }

    /// Every other node of the list, of those since this node settled, and of those since each
    /// peer heard did, is among those heard (`from`): so of a node that runs alone.
    fn all_heard(&self, from: &Heard) -> bool {
        let m = self.members();
        let listed = (m.peers.iter().map(|p| p.cfg.id)).chain(self.since_nodes());
        let mut named = listed.chain(from.values().flatten().copied());
        named.all(|id| id == self.local.cfg.id || from.contains_key(&id))
    }

    /// The peers whose fences it took under the list it goes by. (Those of a stream another list
    /// places elsewhere were not taken: the next list has it ask all again.)
    fn fences_from(&self) -> Heard {
        let from = self.fences_from.lock();
        let now = std::ptr::eq(from.0.as_ptr(), Arc::as_ptr(&self.members()));
        if now { from.1.clone() } else { BTreeMap::new() }
    }

    /// The fence a node that settles takes of `stream`, of which none that answered (`heard`, by
    /// node) holds an owner's log: of the newest claim that may own it by a list by which this
    /// node was not one of its nodes (`new_by`).
    pub(super) fn fence_pulled(&self, stream: &str, heard: &BTreeMap<u32, u64>) -> Option<u64> {
        let by = self.new_by(stream).into_iter();
        let by = by.filter_map(|(_, on)| newest_claim(&on, heard));
        by.max()
    }

    /// What a plain writer's batch, a client's or a peer's, is answered before anything is stored,
    /// or None to go on: refused if an owner fenced the stream here and the node does not hold
    /// the batch, else "unknown" while the node does not know if one did elsewhere.
    pub(super) async fn plain_refused(&self, batch: &Batch) -> Option<AckStatus> {
        let stream = &batch.id.log.stream;
        // (looked at first: an answer that it holds the batch waits for what the others know)
        let held = self.local.store.has(&batch.id, batch.ident());
        if !held && self.local.plain_write_refused(stream) {
            return Some(AckStatus::Rejected);
        }
        let knows = self.knows_fence(stream).await;
        (!knows).then_some(AckStatus::Unknown)
    }

    /// Whether the node knows if an owner fenced `stream`, once it asked its peers if it did not:
    /// a plain writer's batch of a stream is taken only then, or answered for as one it holds.
    /// And once it asked for their lists (`Node::look`, rule `restart_looks`): which nodes to
    /// hear is by the newest, and a peer's batch may come first.
    pub(super) async fn knows_fence(&self, stream: &str) -> bool {
        if self.unfenced.load(Ordering::Acquire) && !self.look(false).await {
            return false;
        }
        if !self.fence_known(stream) {
            if let Err(e) = self.take_fences(Some(stream)).await {
                tracing::warn!("a plain batch of {stream:?} waits for the peers' fences: {e:#}");
            }
            if !self.fence_known(stream) {
                return false;
            }
        }
        self.hears_unclaimed(stream).await
    }

    /// Whether no claim of `stream` that this node knows nothing of may own it (OwnedConfig rule
    /// `gained_waits`): by each list by which it was not one of the stream's nodes (`new_by`),
    /// one of that list's nodes, not new to the stream itself, says it promised none, and went by this node's list or a newer one
    /// before it looked (`ControlResp::Copy`'s `under`; rule `ask_by_list`), so any claim it
    /// promises from then on needs this node's promise. Else the
    /// node waits till it settled, and took the stream's fence (`pull_copies`). Asked once a
    /// stream and list.
    async fn hears_unclaimed(&self, stream: &str) -> bool {
        // (the list first: a newer one adopted meanwhile has its own answers)
        let m = self.members();
        let mut by = self.new_by(stream);
        if by.is_empty() {
            return true;
        }
        if heard_by(&self.unclaimed.lock(), &m, stream) {
            return true;
        }
        let mut peers = BTreeMap::new();
        for (l, on) in &by {
            let on = on.iter().filter_map(|&id| self.listed_peer(&m, l, id));
            peers.extend(on.map(|p| (p.cfg.id, p)));
        }
        let look = Control::Owned {
            stream: stream.into(),
        };
        let mut asked: FuturesUnordered<_> = (peers.values())
            .map(|p| async { (p.cfg.id, self.peer_control(p, &look).await) })
            .collect();
        let here = self.local.store.floor(stream);
        let end = crate::clock::tokio_now() + ASK_WAIT;
        while let Ok(Some((id, answer))) = tokio::time::timeout_at(end, asked.next()).await {
            let answer = answer.and_then(|f| Ok(serde_json::from_slice(&f.body)?));
            if let Ok(ControlResp::Copy {
                fence,
                floor,
                under: Some(under),
                ..
            }) = answer
                && since_delete(fence, floor.max(here)) == 0
                && goes_by(under, m.key)
            {
                by.retain(|(_, on)| !on.contains(&id));
            }
            if by.is_empty() {
                hear_by(&mut self.unclaimed.lock(), &m, stream);
                return Arc::ptr_eq(&m, &self.members());
            }
        }
        tracing::warn!(
            "a plain batch of {stream:?} waits for the stream's nodes by the list before"
        );
        false
    }

    /// Takes the peers' fences, if the node started with nothing and has not: each stored as a
    /// promise of its own before the node counts the peer as heard. `stream`: only until that
    /// stream's is known. An error: a peer that did not answer, or a fence not stored.
    ///
    /// Limitation: one of a stream's nodes heard is enough. So two of them wiped at once while
    /// every other is down forget the fence, as they do the stream's acknowledged batches; and one
    /// that missed the stream's delete and its next owner's log names the deleted owner's epoch.
    pub(super) async fn take_fences(&self, stream: Option<&str>) -> Result<()> {
        let done = || match stream {
            Some(s) => self.fence_known(s),
            None => !self.unfenced.load(Ordering::Acquire),
        };
        if done() {
            return Ok(());
        }
        // (one at a time: an append that comes while another asks goes by what it heard, or a
        // peer that hangs would hold each of them up in turn)
        let round = self.fence_rounds.load(Ordering::Acquire);
        let _g = self.fencing.lock().await;
        if done() || self.fence_rounds.load(Ordering::Acquire) != round {
            return Ok(());
        }
        let m = self.members();
        let by = m.key;
        // (one that had settled is not asked again: while a node is down each pass comes here)
        let mut from = self.fences_from();
        from.retain(|_, since| since.is_empty());
        let since = self.since.lock().clone();
        let mut asked: BTreeMap<u32, Arc<Peer>> =
            (m.peers.iter()).map(|p| (p.cfg.id, p.clone())).collect();
        // (and the nodes the list has just left out, which may alone hold a stream's fences yet)
        for (l, n) in since
            .iter()
            .flat_map(|l| l.nodes.iter().map(move |n| (l, n)))
        {
            // (the same peer if the list has it, and none if it is this node)
            asked.extend(self.listed_peer(&m, l, n.id).map(|p| (n.id, p)));
        }
        asked.retain(|id, _| !from.contains_key(id));
        let asks =
            (asked.into_iter()).map(|(id, p)| async move { (id, self.peer_fences(&p, by).await) });
        let answers = futures::future::join_all(asks).await;
        let mut heard: HashMap<u32, HashMap<String, Fence>> = HashMap::new();
        let mut errors = vec![];
        for (id, a) in answers {
            match a {
                Ok((f, since, goes)) => {
                    heard.insert(id, f);
                    // (one that settled under another list may be new to a stream by this one,
                    // and does not say so: the settle's rule `sources_go_by`)
                    if goes {
                        from.insert(id, since);
                    } else {
                        errors.push(format!("peer {id} goes by another list of nodes"));
                    }
                }
                Err(e) => errors.push(format!("peer {id}: {e:#}")),
            }
        }
        let names: HashSet<&String> = heard.values().flat_map(|f| f.keys()).collect();
        let fence = |s: &str| {
            let others = self.holders(s);
            let mut said: Vec<Fence> = heard.values().filter_map(|f| f.get(s).cloned()).collect();
            // (one that names no fence has none only if it settled. One heard before this round
            // had none that this node did not take then: as none, it raises nothing here)
            let mut all = true;
            for id in others.iter().map(|p| p.cfg.id) {
                let names = heard.get(&id).is_some_and(|f| f.contains_key(s));
                match from.get(&id).is_some_and(|since| since.is_empty()) {
                    _ if names => {}
                    true => said.push(Fence {
                        stream: s.into(),
                        fence: 0,
                        owner: 0,
                    }),
                    false => all = false,
                }
            }
            fence_of(&said, all)
        };
        let taken: Vec<Control> = (names.into_iter())
            // (of each stream it takes a batch of, an earlier list's too: `Node::takes`. One of a
            // class no owner may write is claimed by none, and refuses a promise)
            .filter(|s| self.takes(s) && !self.local.no_owner(s))
            .map(|s| (s, fence(s)))
            .filter(|(_, f)| *f > 0)
            .map(|(s, epoch)| Control::Promise {
                stream: s.clone(),
                epoch,
            })
            .collect();
        let count = taken.len();
        // (a promise of its own, refused where the node holds a newer one, or a writer's stream)
        let mut stored = futures::stream::iter(taken)
            .map(|c| self.local.owned_control(c))
            .buffer_unordered(FENCES_AT_ONCE);
        while let Some(answer) = stored.next().await {
            answer?;
        }
        let every = self.all_heard(&from);
        let alone = from.is_empty();
        *self.fences_from.lock() = (Arc::downgrade(&m), from);
        self.fence_rounds.fetch_add(1, Ordering::Release);
        if count > 0 {
            tracing::info!(count, "took the peers' fences of owned streams");
        }
        if every && Arc::ptr_eq(&m, &self.members()) {
            // (none heard, none to hear: known while it runs, not once it starts with peers)
            if !alone {
                self.local.store.db().clear_unfenced()?;
            }
            self.unfenced.store(false, Ordering::Release);
        }
        anyhow::ensure!(errors.is_empty(), "{}", errors.join("; "));
        Ok(())
    }

    /// Every fence of the peer's, by stream, and the nodes of its lists since it settled, and
    /// whether it went by the list `by` (its `Members::key`) or a newer one with every page.
    pub(super) async fn peer_fences(
        &self,
        p: &Peer,
        by: (u64, u64),
    ) -> Result<(HashMap<String, Fence>, Vec<u32>, bool)> {
        let (mut out, mut after, mut on) = (HashMap::new(), String::new(), BTreeSet::new());
        let mut goes = true;
        loop {
            let ask = Control::Fences {
                after,
                max: FENCES_PAGE,
            };
            let f = self.peer_control(p, &ask).await?;
            let ControlResp::Fences {
                fences,
                since,
                list,
                next,
            } = serde_json::from_slice(&f.body)?
            else {
                bail!("not an answer to its fences");
            };
            goes &= goes_by(list, by);
            on.extend(since);
            out.extend(fences.into_iter().map(|f| (f.stream.clone(), f)));
            match next {
                Some(n) => after = n,
                None => return Ok((out, on.into_iter().collect(), goes)),
            }
        }
    }
}

#[cfg(test)]
mod props_fences {
    use super::*;
    use proptest::prelude::*;

    /// Why: a delete closes every epoch below its floor and none from it on. A fence of the
    /// stream before told on as live shut its plain writers out of a node that lost its
    /// disk, and one at the floor left out let them in beside the stream's owner.
    #[test]
    fn a_fence_is_told_from_the_delete_s_floor_on() {
        for (i, floor) in (0..25u64).flat_map(|i| (0..5u64).map(move |floor| (i, floor))) {
            let (owner, fence) = (i % 5, (i / 5).max(i % 5));
            let f = Fence {
                stream: "s".into(),
                fence,
                owner,
            };
            let live_from = |e: u64| e >= floor.max(1);
            let told = live(f, floor).map(|t| (t.fence, t.owner));
            let owner = if live_from(owner) { owner } else { 0 };
            assert_eq!(told, live_from(fence).then_some((fence, owner)));
        }
    }

    /// Why: a node that a list gave many streams asks of each once, not at each plain batch; and
    /// what it heard by one list says nothing by the next, which may add a list to ask of.
    #[test]
    fn a_stream_heard_unclaimed_is_known_so_by_that_list_alone() {
        let (one, two) = (Arc::new(1), Arc::new(2));
        let mut of = Unclaimed::default();
        assert!(!heard_by(&of, &one, "a"));
        hear_by(&mut of, &one, "a");
        hear_by(&mut of, &one, "b");
        let heard = |of: &Unclaimed<i32>, list| ["a", "b", "c"].map(|s| heard_by(of, list, s));
        assert_eq!(heard(&of, &one), [true, true, false]);
        assert_eq!(heard(&of, &two), [false; 3]);
        hear_by(&mut of, &two, "c");
        assert_eq!(heard(&of, &two), [false, false, true]);
        assert_eq!(heard(&of, &one), [false; 3]);
    }

    proptest! {
        /// Why (OwnedWriter `AskAll`, `Ask`): the fence taken is what stands between a plain
        /// writer's batch and an owner's log. The owner's whose log a node took always is, never
        /// a later claim's that failed, which would shut the owner out; with every node heard, a
        /// claim not all of them promised took nothing and none is taken; with one silent, any
        /// fence heard may be of a claim it promised too.
        #[test]
        fn the_fence_taken_is_the_one_that_may_own_the_stream(
            said in prop::collection::vec((0u64..5, 0u64..5), 0..5),
            all in any::<bool>(),
        ) {
            let heard: Vec<Fence> = (said.iter())
                .map(|&(fence, owner)| Fence {
                    stream: "s".into(),
                    fence: fence.max(owner),
                    owner,
                })
                .collect();
            let got = fence_of(&heard, all);
            if let Some(owner) = heard.iter().map(|f| f.owner).filter(|&o| o > 0).max() {
                prop_assert_eq!(got, owner);
            } else if all {
                // (a claim of epoch `e` every one of them promised)
                let owned = |e: u64| !heard.is_empty() && heard.iter().all(|f| f.fence >= e);
                prop_assert_eq!(got > 0, owned(1));
                prop_assert!((1..6).all(|e| owned(e) == (e <= got)));
            } else {
                prop_assert_eq!(got > 0, heard.iter().any(|f| f.fence > 0));
                prop_assert!(heard.iter().all(|f| f.fence == 0 || got <= f.fence));
            }
        }

        /// Why (OwnedConfig `could_own`, rule `fence_judged`): with no owner's log a claim has the
        /// stream only if every node of a list promised it. The fence a node takes for the claims it
        /// knows nothing of is the newest of those, one that did not answer taken to have
        /// promised: an older one lets a plain write in beside the owner, a
        /// newer one shuts the plain writers out for an owner there is not.
        #[test]
        fn the_fence_a_settle_takes_is_the_newest_claim_every_node_may_have_promised(
            said in prop::collection::btree_map(0u32..6, 0u64..5, 0..6),
            on in prop::collection::btree_set(0u32..6, 1..5),
        ) {
            let on: Vec<u32> = on.into_iter().collect();
            let may = |e: u64| on.iter().all(|id| said.get(id).is_none_or(|&f| f >= e));
            let heard = |e: u64| on.iter().any(|id| said.get(id).is_some_and(|&f| f >= e));
            let newest = (1..6).rev().find(|&e| may(e) && heard(e));
            prop_assert_eq!(newest_claim(&on, &said), newest);
        }
    }
}
