//! What a node back from a run with write caching follows before it says that it has all of a
//! stream (the Caching model, crates/models/src/caching_restart.rs, rules `follows`, `every` and
//! `tells_first`).

use super::*;

/// The peers told of this start (each answered an ask for its log, which names it:
/// `Node::asker`), and those whose log was followed to its end since, each with who had been told
/// as its follow began.
#[derive(Default)]
struct Follows {
    told: Ids,
    after: BTreeMap<u32, Ids>,
}

pub(super) struct CatchUp {
    /// The run before this start may have lost batches it confirmed, and not every peer is
    /// followed since.
    behind: std::sync::atomic::AtomicBool,
    follows: parking_lot::Mutex<Follows>,
}

impl CatchUp {
    pub(super) fn new(behind: bool) -> Self {
        Self {
            behind: std::sync::atomic::AtomicBool::new(behind),
            follows: Default::default(),
        }
    }

    pub(super) fn behind(&self) -> bool {
        self.behind.load(Ordering::Acquire)
    }

    /// A follow of a peer begins: who has been told by now (`followed`'s `told`).
    pub(super) fn told(&self) -> Ids {
        match self.behind() {
            true => self.follows.lock().told.clone(),
            false => Ids::new(),
        }
    }

    /// The log of `peer` was followed to its end, begun as `told` had been told.
    pub(super) fn followed(&self, peer: u32, told: Ids) {
        if self.behind() {
            let mut f = self.follows.lock();
            f.told.insert(peer);
            f.after.insert(peer, told);
        }
    }

    /// Whether this node may lack what it confirmed of a stream whose other nodes are `others`:
    /// one of them it has not followed since each of them was told of its start.
    pub(super) fn lacks(&self, others: &Ids) -> bool {
        self.behind() && {
            let f = self.follows.lock();
            let since = |p| f.after.get(p).is_some_and(|told| others.is_subset(told));
            !others.iter().all(since)
        }
    }

    /// Done, if it lacks nothing of a stream on every one of `peers`: whether it is by this call.
    pub(super) fn end(&self, peers: &Ids) -> bool {
        !self.lacks(peers) && self.behind.swap(false, Ordering::AcqRel)
    }
}

#[cfg(test)]
mod model_catch_up {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why (rules `every` and `tells_first`): a stream is whole here only by follows of every
        /// other node of it, each begun once all of them had heard of this start. Against a
        /// reference that keeps every follow in order.
        #[test]
        fn a_stream_is_whole_once_each_other_node_is_followed_after_all_were_told(
            passes in prop::collection::vec(prop::sample::subsequence(vec![1u32, 2, 3, 200], 0..=4), 0..5),
            others in prop::sample::subsequence(vec![1u32, 2, 3, 200], 0..=4),
        ) {
            let c = CatchUp::new(true);
            let others = Ids::from_iter(others);
            let mut before: Vec<Ids> = vec![];
            for pass in &passes {
                // (follows of one pass begin together)
                let told = c.told();
                pass.iter().for_each(|&p| c.followed(p, told.clone()));
                before.push(pass.iter().copied().collect());
            }
            let told_by = |i: usize| before[..i].iter().flatten().copied().collect::<Ids>();
            let whole = others.iter().all(|p| {
                (0..before.len()).any(|i| before[i].contains(p) && others.is_subset(&told_by(i)))
            });
            prop_assert_eq!(c.lacks(&others), !whole);
            c.end(&others);
            prop_assert_eq!(c.behind(), !whole);
            prop_assert!(whole || c.lacks(&others));
            prop_assert!(!CatchUp::new(false).lacks(&others));
        }
    }
}
