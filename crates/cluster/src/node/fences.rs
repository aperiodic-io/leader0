//! The fences of a node that started with nothing: a node that promised a stream's owner to take
//! no more of its plain writers' batches (`Copy::fence`), lost its disk and came back forgot the
//! promise, and acknowledged such a batch beside the owner (crates/models/src/owned_writer.rs,
//! `MC_owned_writer_wiped_promised_unasked`). It asks its peers for theirs first (rule
//! `empty_asks`): a claim was promised by every one of the stream's nodes. A node that settles asks
//! the same of its peers, for the streams it has no word of (`Node::pull_copies`).

use super::*;

/// Records a node looks at for a page of `Control::Fences`.
const FENCES_PAGE: u32 = 4096;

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

/// What a fence says of the stream there is now, which was deleted below `floor`: a log or a
/// promise of a deleted generation is none, and a fence of none is left out.
fn live(mut f: Fence, floor: u64) -> Option<Fence> {
    f.owner = if f.owner < floor { 0 } else { f.owner };
    (f.fence > 0 && f.fence >= floor).then_some(f)
}

/// The peers whose fences a node took, each with the nodes its lists since it settled name.
pub(super) type Heard = BTreeMap<u32, Vec<u32>>;

/// A peer's answer to `Control::Fences`, whole (`Node::peer_fences`).
pub(super) struct PeerFences {
    pub fences: HashMap<String, Fence>,
    /// The nodes of its lists since it settled.
    pub since: Vec<u32>,
    /// It went by the list asked by, or a newer one, with every page.
    pub goes: bool,
    /// `Came::until`.
    pub came: u64,
    /// `Forgot::lists`.
    pub forgot: Vec<Without>,
}

impl<T: Tenancy> NodeOf<T> {
    /// A page of this node's fences (`Control::Fences`), those of a deleted stream left out.
    pub(super) fn fences(&self, after: &str, max: u32) -> Result<ControlResp> {
        let max = max.clamp(1, FENCES_PAGE) as usize;
        // (in this order, the other way round of `adopt_list` and of settling: a list that came
        // since is said by its key or by the nodes of the one before, and what a node took
        // as it settled is in the page)
        let list = self.members().key;
        let since = self.since_nodes();
        let came = self.came_until();
        let forgot = match after {
            "" => self.forgot.lock().lists.clone(),
            _ => vec![],
        };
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
            came,
            forgot,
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

    /// `fence_known`, once the node asked its peers if it did not: a plain writer's batch of a
    /// stream is taken only then. And once it asked for their lists (`Node::look`, rule
    /// `restart_looks`): which nodes to hear is by the newest, and a peer's batch may come first.
    pub(super) async fn knows_fence(&self, stream: &str) -> bool {
        if self.unfenced.load(Ordering::Acquire) && !self.look(false).await {
            return false;
        }
        if self.fence_known(stream) {
            return true;
        }
        if let Err(e) = self.take_fences(Some(stream)).await {
            tracing::warn!("a plain batch of {stream:?} waits for the peers' fences: {e:#}");
        }
        self.fence_known(stream)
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
                Ok(PeerFences {
                    fences,
                    since,
                    goes,
                    ..
                }) => {
                    heard.insert(id, fences);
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

    /// The peer's fences, every page of them, and whether it goes by the list `by` (its
    /// `Members::key`).
    pub(super) async fn peer_fences(&self, p: &Peer, by: (u64, u64)) -> Result<PeerFences> {
        let (mut out, mut after, mut on) = (HashMap::new(), String::new(), BTreeSet::new());
        let (mut goes, mut came, mut forgot) = (true, 0, vec![]);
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
                came: until,
                forgot: without,
                next,
            } = serde_json::from_slice(&f.body)?
            else {
                bail!("not an answer to its fences");
            };
            // (two lists of one version are the configs' of two nodes, or two operators')
            goes &= list == by || list.0 > by.0;
            on.extend(since);
            came = came.max(until);
            forgot.extend(without);
            out.extend(fences.into_iter().map(|f| (f.stream.clone(), f)));
            match next {
                Some(n) => after = n,
                None => {
                    return Ok(PeerFences {
                        fences: out,
                        since: on.into_iter().collect(),
                        goes,
                        came,
                        forgot,
                    });
                }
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
    }
}
