//! What a pass over the node's logs looks at: the logs appended to since (`Dirty`), and when to
//! look again at the streams that did not read (`Unread`).

use crate::now_ms;
use crate::proto::{Frontier, LogId};
use leader0_storage::Error;
use std::collections::BTreeMap;

/// The logs appended to since a pass put them (or the streams deleted since, `K`): since when
/// (ms since the epoch), and how many times.
pub struct Dirty<K = LogId>(parking_lot::Mutex<BTreeMap<K, (u64, u64)>>);

impl<K> Default for Dirty<K> {
    fn default() -> Self {
        Dirty(Default::default())
    }
}

impl<K: Ord + Clone> Dirty<K> {
    /// A batch of `log` is durable here: the next pass looks at the log.
    pub fn note(&self, log: &K) {
        self.note_at(log, now_ms());
    }

    /// `k` waits since `at` (ms), or since before if it waited already.
    pub fn note_at(&self, k: &K, at: u64) {
        let mut dirty = self.0.lock();
        let w = dirty.entry(k.clone()).or_insert((at, 0));
        (w.0, w.1) = (w.0.min(at), w.1 + 1);
    }

    /// What waits, as a pass begins.
    pub fn noted(&self) -> (u64, BTreeMap<K, (u64, u64)>) {
        (now_ms(), self.0.lock().clone())
    }

    /// The logs a pass that began at `noted` is done with: they wait no more, unless
    /// noted since.
    pub fn settle<'a>(
        &self,
        done: impl IntoIterator<Item = &'a K>,
        (began, noted): &(u64, BTreeMap<K, (u64, u64)>),
    ) where
        K: 'a,
    {
        let mut dirty = self.0.lock();
        for log in done {
            match (dirty.get_mut(log), noted.get(log)) {
                (Some(now), Some(then)) if now.1 == then.1 => drop(dirty.remove(log)),
                // (noted again since the pass began: what it read may end before it, and
                // waits, as old as the pass at most)
                (Some(now), _) => now.0 = now.0.max(*began),
                (None, _) => {}
            }
        }
    }

    /// The logs waiting, each with since when.
    pub fn all(&self) -> Vec<(K, u64)> {
        (self.0.lock().iter())
            .map(|(l, (at, _))| (l.clone(), *at))
            .collect()
    }
}

/// A look at every stream the node holds that did not read whole: when it is taken again. A
/// summary that does not decode never will, and the walk of them all holds the store's lock
/// (~1.3 s at 1M streams): the next is once 50 times as long as the last took has passed.
#[derive(Default)]
pub struct Unread(Option<std::time::Instant>);

impl Unread {
    /// The last look did not read whole, and another is due.
    pub fn due(&self) -> bool {
        self.0.is_some_and(|at| crate::clock::now() >= at)
    }

    /// The last look did not read whole, and it is too soon for another.
    pub fn waits(&self) -> bool {
        self.0.is_some() && !self.due()
    }

    /// A look: `read`, the store's `frontiers_read` of every stream.
    pub fn look(
        &mut self,
        read: impl FnOnce() -> (Vec<Frontier>, Option<Error>),
    ) -> (Vec<Frontier>, Option<Error>) {
        let from = crate::clock::now();
        let (read, unread) = read();
        let to = crate::clock::now();
        self.0 = (unread.is_some()).then(|| Self::next(from, to));
        (read, unread)
    }

    test_pub! {
    /// When the look after one that took from `from` to `to` is due.
    fn next(from: std::time::Instant, to: std::time::Instant) -> std::time::Instant {
        to + to.duration_since(from) * 50
    }
    }

    /// One whose next look is due at `at`.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn until(at: std::time::Instant) -> Unread {
        Unread(Some(at))
    }
}
