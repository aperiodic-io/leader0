//! The bytes of the batches queued for peers' sockets, of all of them (the PeerAnswers model,
//! crates/models/src/peer_answers.rs).

use super::*;

/// One budget for every peer (`NodeConfig::peer_answer_bytes`), of which each holds no more than a
/// connection may queue, over however many connections it has: one that takes nothing leaves the
/// rest to the others.
/// Limitation: peers that take nothing and fill their shares can take all of it (two do of the least
/// budget), and the others' batches wait then until a connection is dropped (`write_timeout_ms`). A
/// request whose connection is gone keeps its place in the line, and is answered to no one.
pub struct PeerAnswers {
    all: Meter,
    /// By the peer's id. (Kept for good: a few words for each id a cluster has had.)
    each: parking_lot::Mutex<HashMap<u32, Meter>>,
}

/// What an answer holds: of its peer's share, and of the budget.
pub(super) struct Held([Option<OwnedSemaphorePermit>; 2]);

impl PeerAnswers {
    pub(super) fn new(bytes: usize) -> PeerAnswers {
        PeerAnswers {
            all: Meter::new(bytes),
            each: Default::default(),
        }
    }

    /// Room for an answer of at most `bytes` to the peer, once there is: the peer's share first
    /// (rule `share`), then the budget, and only then may its connection's room be waited for
    /// (rule `room_last`). Each is waited for in turn, first come first served, and kept.
    pub(super) async fn admit(&self, peer: u32, bytes: usize) -> Held {
        let share = (self.each.lock().entry(peer))
            .or_insert_with(|| Meter::new(CONN_OUT_BYTES))
            .clone();
        let share = share.admit(bytes).await;
        Held([share, self.all.admit(bytes).await])
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        self.all.held()
    }
}

/// An answer's bytes, and what they hold until their last copy is dropped, which is once they are
/// written (or their connection is gone).
struct Roomy(Bytes, #[allow(dead_code)] Held);

impl AsRef<[u8]> for Roomy {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// `body`, holding of `held` what it takes; the rest is given back.
pub(super) fn roomy(body: Bytes, held: Option<Held>) -> Bytes {
    let Some(Held(held)) = held else { return body };
    let part = |p: Option<OwnedSemaphorePermit>| p.map(|mut p| p.split(body.len()).unwrap_or(p));
    let held = Held(held.map(part));
    Bytes::from_owner(Roomy(body, held))
}

#[cfg(test)]
mod model {
    use super::*;
    use proptest::prelude::*;

    fn small(all: usize, peers: u32, share: usize) -> PeerAnswers {
        let p = PeerAnswers::new(all);
        let each = (0..peers).map(|i| (i, Meter::new(share))).collect();
        *p.each.lock() = each;
        p
    }

    /// Why (`Stuck`): with more requests waiting than fit, ones that took a room, tried the next
    /// and gave the first back handed them to each other for ever, on a node that was asked for
    /// more than it could queue. On one thread, where each runs until it waits: all are answered.
    #[tokio::test]
    async fn more_requests_than_fit_are_all_answered() {
        let rooms = Arc::new(small(2, 4, 1));
        let links: Vec<Meter> = (0..4).map(|_| Meter::new(1)).collect();
        let mut asks = tokio::task::JoinSet::new();
        for i in 0..64u32 {
            let (rooms, link) = (rooms.clone(), links[i as usize % 4].clone());
            asks.spawn(async move {
                let held = rooms.admit(i % 4, 1).await;
                let link = link.admit(1).await;
                let body = roomy(Bytes::from_static(b"x"), Some(held));
                tokio::task::yield_now().await;
                drop((link, body));
            });
        }
        let all = async { while asks.join_next().await.is_some() {} };
        let t = Duration::from_secs(20);
        tokio::time::timeout(t, all).await.expect("stuck");
        assert_eq!(rooms.held(), 0);
    }

    proptest! {
        /// Why (`Bound`, `OneTakesAll`): peers that take nothing, however much they ask for and
        /// over however many connections, hold no more than the budget between them and than its
        /// share each, and one whose share is free is served as long as the budget has room.
        #[test]
        fn peers_that_take_nothing_hold_their_shares_at_most(
            asks in proptest::collection::vec((0u32..3, 1usize..9), 1..24), all in 8usize..24,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            rt.block_on(async {
                let rooms = small(all, 3, 8);
                let mut held = vec![];
                // (what is held by each, as it should be, and whether one waits: it is let go, as
                // a request is whose connection is gone)
                let mut of = [0; 3];
                for (peer, bytes) in asks {
                    let fits = of[peer as usize] + bytes <= 8 && of.iter().sum::<usize>() + bytes <= all;
                    let got = futures::FutureExt::now_or_never(rooms.admit(peer, bytes));
                    prop_assert_eq!(got.is_some(), fits);
                    if let Some(h) = got {
                        of[peer as usize] += bytes;
                        held.push(h);
                    }
                    prop_assert_eq!(rooms.held(), of.iter().sum::<usize>());
                }
                Ok(())
            })?;
        }
    }
}
